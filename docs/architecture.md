# Collaborative Cursor Agents

## Goals
- Prevent overlapping AI/agent edits in the same repository by establishing optimistic region-level locks.
- Surface real-time context whenever two agents intend to change the same code, enabling humans to coordinate.
- Remain IDE-agnostic at the protocol layer so that additional clients (CLI bots, CI agents) can reuse the orchestrator.

## High-Level Solution
1. **Cursor Collab Locks Extension** – a VS Code-compatible extension that runs inside Cursor. It watches file edits initiated by an agent session, requests locks from a coordinator, and surfaces UI prompts when conflicts arise.
2. **Hydra Orchestrator** – a lightweight Fastify + WebSocket service that tracks active locks across repositories and brokers negotiations between agents.
3. **Lock Protocol** – JSON messages exchanged over HTTPS + WebSockets covering lock acquisition, conflict escalation, human resolutions, and release operations.

Developers run the extension in each Cursor workspace. The orchestrator can run locally (default `http://localhost:4321`) or be deployed centrally (e.g., Fly.io, Render, AWS). Agent identifiers plus repo identifiers uniquely scope locks.

## Components
### Cursor Collab Locks Extension
- Captures edit ranges via `workspace.onDidChangeTextDocument`.
- Requests/reinforces locks for the affected file segments and optionally attaches a Git diff for the touched file.
- Listens for orchestrator push events:
  - `conflict_request`: show modal to the human owning the lock with Approve/Reject options.
    - Holders now have an optional **Commit & Push** action that stages all changes, prompts for a commit message, pushes upstream, and only then releases the lock.
    - Holders (and requesters) can open diff previews supplied by the opposing agent before deciding.
  - `lock_granted`, `lock_denied`: notify waiting agents.
- `resolution_notice`: informs both sides when the orchestrator reconciles overlapping diffs automatically.
- Releases locks via timers, on save, and when the document closes.
- User-configurable settings:
  - `cursorCollab.agentId` (defaults to hostname + random suffix).
  - `cursorCollab.orchestratorUrl` (default `http://localhost:4321`).
  - `cursorCollab.repoId` (auto-detected via `git rev-parse`).
  - `cursorCollab.lockHoldMs` (default 120s).
  - `cursorCollab.enableCommitPushOption` (default `true`) to surface the Commit & Push handoff action.
  - `cursorCollab.enableDiffSharing` (default `true`) to control whether diffs are uploaded for arbitration.

### Hydra Orchestrator
- Stores locks in-memory keyed by `repoId:filePath`.
- Detects overlapping ranges and either:
  - Runs diff-based arbitration to determine if the conflict can be auto-resolved (silent or notify modes).
  - Queues a pending request that requires human resolution.
- Uses WebSockets to notify lock owners and waiting agents.
- Exposes REST endpoints for register/acquire/release/resolve plus a `/status` endpoint for inspection.
- Designed to be stateless aside from lock tables, so a Redis-backed adapter can replace the in-memory store later.

### Lock & Conflict Data Model
```json
{
  "lockId": "uuid",
  "repoId": "acme-repo",
  "filePath": "src/app.ts",
  "range": {
    "start": { "line": 10, "character": 2 },
    "end":   { "line": 20, "character": 5 }
  },
  "agentId": "agent-a",
  "updatedAt": 1731600000000,
  "diff": "diff --git ..."
}
```

Pending conflict requests connect the current holder (`holderAgentId`) with the requester. Resolver decisions (`allow`/`deny`) transition the lock and trigger push notifications.

### Diff-Based Arbitration Outcomes
1. **Silent reconciliation** – holder/requester diffs touch disjoint ranges; orchestrator hands the lock to the requester without additional prompts.
2. **Notified reconciliation** – diffs overlap only slightly; orchestrator grants the lock but emits a `resolution_notice` to both agents summarizing the adjustment.
3. **Human review** – large overlapping hunks or missing diff context; orchestrator falls back to the classic conflict flow so the holder can inspect diffs and optionally run Commit & Push before allowing the transfer.

## Sequence Overview
1. **Edit detected** → Extension bundles the modified range and calls `POST /locks/acquire`.
2. **No conflict** → Orchestrator issues/refreshes the lock and responds immediately.
3. **Conflict** → Orchestrator either auto-reconciles based on the shared diffs (silent/notify) or creates a pending request, informs the holder via WS, and returns `status=conflict` to the requester. The requester UI shows "Waiting for Agent A" and can inspect the holder's diff.
4. **Human decision** → Holder clicks Allow/Deny in Cursor. Extension calls `POST /locks/resolve`.
5. **Resolution broadcast** → Orchestrator notifies both parties over WS, prompting UI updates and either applying the lock transfer or aborting the pending edit.

## Operational Notes
- Default tolerance keeps locks alive for 2 minutes of inactivity; the extension periodically "heartbeats" by re-acquiring.
- If an agent disconnects, the orchestrator automatically expires its locks after a grace window (configurable, default 90 seconds).
- Authentication is pluggable: start with shared token headers; extend later with OAuth or API keys.
- Commit-and-push enforcement is optional; when enabled, the lock holder must leave the repo clean (git add/commit/push) before releasing the region, ensuring downstream agents pull from a consistent baseline.

## Open Questions / Future Enhancements
- Persist locks to Redis/Postgres for HA deployments.
- Rich context in conflict modals (diff previews, links to PR/issue).
- Auto-merging changes when textual ranges do not overlap but Git merge would.
- Non-IDE clients (e.g., automation bots) using the same API for guardrails in CI.
