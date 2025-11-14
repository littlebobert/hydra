import Fastify from 'fastify';
import { randomUUID } from 'crypto';
import { WebSocketServer, WebSocket } from 'ws';
import { URL } from 'url';
import { z } from 'zod';

const fastify = Fastify({ logger: true });
const port = Number(process.env.PORT ?? 4321);
const host = process.env.HOST ?? '0.0.0.0';
const publicWsBase = process.env.PUBLIC_WS_URL ?? `ws://localhost:${port}/agents/ws`;
const defaultLockTtlMs = Number(process.env.LOCK_TTL_MS ?? 120_000);

interface Position {
  line: number;
  character: number;
}

interface Range {
  start: Position;
  end: Position;
}

interface Lock {
  lockId: string;
  repoId: string;
  filePath: string;
  range: Range;
  agentId: string;
  updatedAt: number;
  expiresAt: number;
  diff?: string;
}

interface PendingRequest {
  requestId: string;
  holderAgentId: string;
  requestingAgentId: string;
  repoId: string;
  filePath: string;
  range: Range;
  lockId: string;
  status: 'waiting' | 'resolved';
  createdAt: number;
  requesterDiff?: string;
  holderDiff?: string;
}

interface AgentSession {
  agentId: string;
  repoId: string;
  displayName?: string;
  ws?: WebSocket;
  lastSeenAt: number;
}

type WsMessage =
  | {
      type: 'conflict_request';
      requestId: string;
      requester: { agentId: string; diff?: string };
      holderDiff?: string;
      filePath: string;
      range: Range;
    }
  | { type: 'lock_granted'; requestId: string; lock: Lock }
  | { type: 'lock_denied'; requestId: string; reason: string }
  | { type: 'resolution_notice'; resolution: 'notify'; message: string }
  | { type: 'info'; message: string };

const agentSessions = new Map<string, AgentSession>();
const locksByFile = new Map<string, Lock[]>();
const pendingRequests = new Map<string, PendingRequest>();

type DiffResolutionMode = 'silent' | 'notify' | 'needs_human';

interface DiffResolutionOutcome {
  mode: DiffResolutionMode;
  reason?: string;
}

const RangeSchema = z.object({
  start: z.object({ line: z.number().int().nonnegative(), character: z.number().int().nonnegative() }),
  end: z.object({ line: z.number().int().nonnegative(), character: z.number().int().nonnegative() })
});

const RegisterSchema = z.object({
  agentId: z.string().min(1),
  repoId: z.string().min(1),
  displayName: z.string().optional()
});

const DiffContextSchema = z.object({
  diff: z.string().max(200_000).optional()
});

const AcquireSchema = z.object({
  agentId: z.string().min(1),
  repoId: z.string().min(1),
  filePath: z.string().min(1),
  range: RangeSchema,
  lockHoldMs: z.number().int().positive().max(10 * 60 * 1000).optional(),
  context: DiffContextSchema.optional()
});

const ReleaseSchema = z.object({
  agentId: z.string().min(1),
  lockId: z.string().min(1)
});

const ResolveSchema = z.object({
  agentId: z.string().min(1),
  requestId: z.string().min(1),
  decision: z.enum(['allow', 'deny'])
});

fastify.post('/agents/register', async (request, reply) => {
  const payload = RegisterSchema.parse(request.body);
  const session: AgentSession = {
    agentId: payload.agentId,
    repoId: payload.repoId,
    displayName: payload.displayName,
    lastSeenAt: Date.now()
  };
  agentSessions.set(payload.agentId, session);
  reply.send({ agentId: payload.agentId, wsUrl: `${publicWsBase}?agentId=${encodeURIComponent(payload.agentId)}` });
});

fastify.post('/locks/acquire', async (request, reply) => {
  const payload = AcquireSchema.parse(request.body);
  touchAgent(payload.agentId);
  cleanExpiredLocks();
  const fileKey = makeFileKey(payload.repoId, payload.filePath);
  const relevantLocks = locksByFile.get(fileKey) ?? [];
  const conflict = relevantLocks.find((lock) => lock.agentId !== payload.agentId && rangesOverlap(lock.range, payload.range));
  const requesterDiff = payload.context?.diff;

  if (conflict) {
    const diffOutcome = evaluateDiffResolution(conflict.diff, requesterDiff);
    if (diffOutcome.mode === 'silent' || diffOutcome.mode === 'notify') {
      const autoLock = autoTransferLock(conflict, payload, requesterDiff);
      if (autoLock) {
        if (diffOutcome.mode === 'notify') {
          notifyAgent(payload.agentId, {
            type: 'resolution_notice',
            resolution: 'notify',
            message: diffOutcome.reason ?? 'Diff reconciled automatically.'
          });
          notifyAgent(conflict.agentId, {
            type: 'resolution_notice',
            resolution: 'notify',
            message: diffOutcome.reason ?? `Lock auto-transferred to ${payload.agentId}.`
          });
        } else {
          notifyAgent(conflict.agentId, {
            type: 'info',
            message: `Lock auto-transferred to ${payload.agentId}`
          });
        }
        reply.send({ status: 'auto_granted', resolution: diffOutcome.mode, note: diffOutcome.reason, lock: autoLock });
        return;
      }
    }

    const requestId = randomUUID();
    const pending: PendingRequest = {
      requestId,
      holderAgentId: conflict.agentId,
      requestingAgentId: payload.agentId,
      repoId: payload.repoId,
      filePath: payload.filePath,
      range: payload.range,
      lockId: conflict.lockId,
      status: 'waiting',
      createdAt: Date.now(),
      requesterDiff,
      holderDiff: conflict.diff
    };
    pendingRequests.set(requestId, pending);
    notifyAgent(conflict.agentId, {
      type: 'conflict_request',
      requestId,
      requester: { agentId: payload.agentId, diff: requesterDiff },
      holderDiff: conflict.diff,
      filePath: payload.filePath,
      range: payload.range
    });
    reply.code(409).send({
      status: 'conflict',
      requestId,
      holderAgentId: conflict.agentId,
      context: { holderDiff: conflict.diff }
    });
    return;
  }

  const lock = createOrUpdateLock(payload, relevantLocks);
  locksByFile.set(fileKey, lock.updatedLocks);
  reply.send({ status: 'acquired', lock: lock.activeLock });
});

fastify.post('/locks/release', async (request, reply) => {
  const payload = ReleaseSchema.parse(request.body);
  touchAgent(payload.agentId);
  const removed = releaseLock(payload.lockId, payload.agentId);
  if (!removed) {
    reply.code(404).send({ status: 'not_found' });
    return;
  }
  reply.send({ status: 'released', lockId: payload.lockId });
});

fastify.post('/locks/resolve', async (request, reply) => {
  const payload = ResolveSchema.parse(request.body);
  const pending = pendingRequests.get(payload.requestId);
  if (!pending) {
    reply.code(404).send({ status: 'not_found' });
    return;
  }
  if (pending.holderAgentId !== payload.agentId) {
    reply.code(403).send({ status: 'forbidden' });
    return;
  }

  pending.status = 'resolved';
  pendingRequests.delete(payload.requestId);

  if (payload.decision === 'allow') {
    const transferredLock = transferLock(pending);
    if (transferredLock) {
      notifyAgent(pending.requestingAgentId, {
        type: 'lock_granted',
        requestId: payload.requestId,
        lock: transferredLock
      });
      notifyAgent(pending.holderAgentId, {
        type: 'info',
        message: `Released lock on ${pending.filePath}`
      });
      reply.send({ status: 'granted', lock: transferredLock });
      return;
    }
    reply.code(410).send({ status: 'expired' });
    return;
  }

  notifyAgent(pending.requestingAgentId, {
    type: 'lock_denied',
    requestId: payload.requestId,
    reason: 'Holder denied the request'
  });
  reply.send({ status: 'denied' });
});

fastify.get('/status', async (_request, reply) => {
  cleanExpiredLocks();
  reply.send({
    agents: Array.from(agentSessions.values()).map((agent) => ({ agentId: agent.agentId, repoId: agent.repoId, connected: Boolean(agent.ws) })),
    locks: Array.from(locksByFile.values()).flat(),
    pending: Array.from(pendingRequests.values())
  });
});

const server = fastify.server;
const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (request, socket, head) => {
  const { url, headers } = request;
  if (!url) {
    socket.destroy();
    return;
  }
  const parsed = new URL(url, `http://${headers.host ?? `localhost:${port}`}`);
  if (parsed.pathname !== '/agents/ws') {
    socket.destroy();
    return;
  }
  const agentId = parsed.searchParams.get('agentId');
  if (!agentId) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(request, socket, head, (ws) => handleAgentSocket(ws, agentId));
});

function handleAgentSocket(ws: WebSocket, agentId: string) {
  const session = agentSessions.get(agentId);
  if (!session) {
    ws.close(4001, 'agent not registered');
    return;
  }
  session.ws?.close();
  session.ws = ws;
  session.lastSeenAt = Date.now();
  agentSessions.set(agentId, session);

  ws.on('message', (raw) => {
    try {
      const payload = JSON.parse(raw.toString());
      if (payload.type === 'heartbeat') {
        session.lastSeenAt = Date.now();
      }
    } catch (err) {
      fastify.log.warn({ err }, 'failed to parse agent message');
    }
  });

  ws.on('close', () => {
    if (session.ws === ws) {
      session.ws = undefined;
      session.lastSeenAt = Date.now();
      agentSessions.set(agentId, session);
    }
  });
}

function createOrUpdateLock(payload: z.infer<typeof AcquireSchema>, currentLocks: Lock[]) {
  const lockId = randomUUID();
  const now = Date.now();
  const ttl = payload.lockHoldMs ?? defaultLockTtlMs;
  const activeLock: Lock = {
    lockId,
    repoId: payload.repoId,
    filePath: payload.filePath,
    range: payload.range,
    agentId: payload.agentId,
    updatedAt: now,
    expiresAt: now + ttl,
    diff: payload.context?.diff
  };

  const remaining = currentLocks.filter((lock) => lock.lockId !== lockId && lock.agentId !== payload.agentId);
  remaining.push(activeLock);
  return { updatedLocks: remaining, activeLock };
}

function releaseLock(lockId: string, agentId: string): boolean {
  let removed = false;
  for (const [fileKey, locks] of locksByFile.entries()) {
    const filtered = locks.filter((lock) => {
      const match = lock.lockId === lockId && lock.agentId === agentId;
      if (match) {
        removed = true;
      }
      return !match;
    });
    if (filtered.length !== locks.length) {
      if (filtered.length) {
        locksByFile.set(fileKey, filtered);
      } else {
        locksByFile.delete(fileKey);
      }
    }
  }
  return removed;
}

function transferLock(pending: PendingRequest): Lock | null {
  const removed = releaseLock(pending.lockId, pending.holderAgentId);
  if (!removed) {
    return null;
  }
  const fileKey = makeFileKey(pending.repoId, pending.filePath);
  const list = locksByFile.get(fileKey) ?? [];
  const now = Date.now();
  const newLock: Lock = {
    lockId: randomUUID(),
    repoId: pending.repoId,
    filePath: pending.filePath,
    range: pending.range,
    agentId: pending.requestingAgentId,
    updatedAt: now,
    expiresAt: now + defaultLockTtlMs,
    diff: pending.requesterDiff
  };
  list.push(newLock);
  locksByFile.set(fileKey, list);
  return newLock;
}

function touchAgent(agentId: string) {
  const session = agentSessions.get(agentId);
  if (session) {
    session.lastSeenAt = Date.now();
    agentSessions.set(agentId, session);
  }
}

function cleanExpiredLocks() {
  const now = Date.now();
  for (const [fileKey, locks] of locksByFile.entries()) {
    const filtered = locks.filter((lock) => lock.expiresAt > now);
    if (filtered.length) {
      locksByFile.set(fileKey, filtered);
    } else {
      locksByFile.delete(fileKey);
    }
  }
}

function autoTransferLock(conflict: Lock, payload: z.infer<typeof AcquireSchema>, requesterDiff?: string): Lock | null {
  const removed = releaseLock(conflict.lockId, conflict.agentId);
  if (!removed) {
    return null;
  }
  const fileKey = makeFileKey(payload.repoId, payload.filePath);
  const list = locksByFile.get(fileKey) ?? [];
  const now = Date.now();
  const ttl = payload.lockHoldMs ?? defaultLockTtlMs;
  const newLock: Lock = {
    lockId: randomUUID(),
    repoId: payload.repoId,
    filePath: payload.filePath,
    range: payload.range,
    agentId: payload.agentId,
    updatedAt: now,
    expiresAt: now + ttl,
    diff: requesterDiff
  };
  list.push(newLock);
  locksByFile.set(fileKey, list);
  return newLock;
}

function evaluateDiffResolution(holderDiff?: string, requesterDiff?: string): DiffResolutionOutcome {
  if (!holderDiff || !requesterDiff) {
    return { mode: 'needs_human', reason: 'Missing diff context' };
  }
  const holderRanges = extractDiffRanges(holderDiff);
  const requesterRanges = extractDiffRanges(requesterDiff);
  if (!holderRanges.length || !requesterRanges.length) {
    return { mode: 'notify', reason: 'Unable to fully parse diff hunks; notifying collaborators.' };
  }
  const overlaps = rangesIntersectList(holderRanges, requesterRanges);
  if (!overlaps) {
    return { mode: 'silent', reason: 'Diff hunks do not overlap.' };
  }
  const overlapScore = calculateOverlapScore(holderRanges, requesterRanges);
  if (overlapScore <= 5) {
    return { mode: 'notify', reason: 'Small overlapping region reconciled automatically.' };
  }
  return { mode: 'needs_human', reason: 'Large overlapping hunks require human review.' };
}

interface DiffRange {
  start: number;
  end: number;
}

function extractDiffRanges(diff: string): DiffRange[] {
  const ranges: DiffRange[] = [];
  const regex = /@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/g;
  let match: RegExpExecArray | null;
  while ((match = regex.exec(diff)) !== null) {
    const start = Number(match[1]);
    const length = match[2] ? Number(match[2]) : 1;
    const normalizedLength = Number.isFinite(length) && length > 0 ? length : 1;
    ranges.push({ start, end: start + normalizedLength - 1 });
  }
  return ranges;
}

function rangesIntersectList(a: DiffRange[], b: DiffRange[]): boolean {
  for (const left of a) {
    for (const right of b) {
      if (rangesIntersect(left, right)) {
        return true;
      }
    }
  }
  return false;
}

function calculateOverlapScore(a: DiffRange[], b: DiffRange[]): number {
  let score = 0;
  for (const left of a) {
    for (const right of b) {
      const overlapStart = Math.max(left.start, right.start);
      const overlapEnd = Math.min(left.end, right.end);
      if (overlapStart <= overlapEnd) {
        score += overlapEnd - overlapStart + 1;
      }
    }
  }
  return score;
}

function rangesIntersect(a: DiffRange, b: DiffRange): boolean {
  return a.start <= b.end && b.start <= a.end;
}

function rangesOverlap(a: Range, b: Range): boolean {
  if (positionGt(a.start, b.end) || positionGt(b.start, a.end)) {
    return false;
  }
  return true;
}

function positionGt(a: Position, b: Position): boolean {
  if (a.line > b.line) return true;
  if (a.line < b.line) return false;
  return a.character > b.character;
}

function makeFileKey(repoId: string, filePath: string) {
  return `${repoId}::${filePath}`;
}

function notifyAgent(agentId: string, payload: WsMessage) {
  const session = agentSessions.get(agentId);
  if (!session?.ws || session.ws.readyState !== WebSocket.OPEN) {
    fastify.log.warn({ agentId }, 'cannot notify agent; socket not open');
    return;
  }
  session.ws.send(JSON.stringify(payload));
}

async function main() {
  try {
    await fastify.listen({ port, host });
    fastify.log.info(`Orchestrator listening on http://${host}:${port}`);
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
}

main();
