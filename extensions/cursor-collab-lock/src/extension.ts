import * as vscode from 'vscode';
import { execSync, execFile, ExecFileException } from 'child_process';
import * as path from 'path';
import * as os from 'os';
import { EventEmitter } from 'events';
import { fetch } from 'undici';
import WebSocket from 'ws';
import { promisify } from 'util';

const execFileAsync = promisify(execFile);

interface PositionDTO {
  line: number;
  character: number;
}

interface RangeDTO {
  start: PositionDTO;
  end: PositionDTO;
}

interface LockDTO {
  lockId: string;
  repoId: string;
  filePath: string;
  range: RangeDTO;
  agentId: string;
  updatedAt: number;
  expiresAt: number;
  diff?: string;
}

interface ConflictContext {
  holderDiff?: string;
}

type AcquireResult =
  | { status: 'acquired'; lock: LockDTO }
  | { status: 'auto_granted'; lock: LockDTO; resolution: 'silent' | 'notify'; note?: string }
  | { status: 'conflict'; requestId: string; holderAgentId: string; context?: ConflictContext };

type AcquireSuccessResponse =
  | { status: 'acquired'; lock: LockDTO }
  | { status: 'auto_granted'; lock: LockDTO; resolution?: 'silent' | 'notify'; note?: string };

type AcquireConflictResponse = {
  status: 'conflict';
  requestId: string;
  holderAgentId: string;
  context?: ConflictContext;
};

interface ConflictRequestEvent {
  requestId: string;
  requester: { agentId: string; diff?: string };
  holderDiff?: string;
  filePath: string;
  range: RangeDTO;
}

interface LockGrantedEvent {
  requestId: string;
  lock: LockDTO;
}

interface LockDeniedEvent {
  requestId: string;
  reason: string;
}

interface ResolutionNoticeEvent {
  resolution: 'notify';
  message: string;
}

interface CollabClientOptions {
  agentId: string;
  orchestratorUrl: string;
  repoId: string;
  lockHoldMs: number;
}

interface AcquirePayload {
  filePath: string;
  range: RangeDTO;
  diff?: string;
}

class CollabClient extends EventEmitter {
  private ws?: WebSocket;
  private registered = false;
  private wsUrl: string;
  private reconnectDelay = 2000;

  constructor(private readonly options: CollabClientOptions) {
    super();
    this.wsUrl = buildWsUrl(options.orchestratorUrl, options.agentId);
  }

  async init() {
    await this.registerAgent();
    this.connectSocket();
  }

  get isReady() {
    return this.registered;
  }

  async acquireLock(payload: AcquirePayload): Promise<AcquireResult> {
    await this.ensureReady();
    const bodyPayload: Record<string, unknown> = {
      agentId: this.options.agentId,
      repoId: this.options.repoId,
      filePath: payload.filePath,
      range: payload.range,
      lockHoldMs: this.options.lockHoldMs
    };
    if (payload.diff) {
      bodyPayload.context = { diff: payload.diff };
    }

    const response = await fetch(`${this.options.orchestratorUrl}/locks/acquire`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(bodyPayload)
    });

    if (response.status === 409) {
      const body = (await response.json()) as AcquireConflictResponse;
      return {
        status: 'conflict',
        requestId: body.requestId,
        holderAgentId: body.holderAgentId,
        context: body.context
      };
    }

    if (!response.ok) {
      throw new Error(`Acquire failed with status ${response.status}`);
    }

    const body = (await response.json()) as AcquireSuccessResponse;
    if (body.status === 'auto_granted') {
      return { status: 'auto_granted', lock: body.lock, resolution: body.resolution ?? 'silent', note: body.note };
    }
    return { status: 'acquired', lock: body.lock };
  }

  async releaseLock(lockId: string) {
    await this.ensureReady();
    await fetch(`${this.options.orchestratorUrl}/locks/release`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ agentId: this.options.agentId, lockId })
    });
  }

  async resolveConflict(requestId: string, decision: 'allow' | 'deny') {
    await this.ensureReady();
    await fetch(`${this.options.orchestratorUrl}/locks/resolve`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ agentId: this.options.agentId, requestId, decision })
    });
  }

  dispose() {
    this.ws?.close();
  }

  private async registerAgent() {
    const response = await fetch(`${this.options.orchestratorUrl}/agents/register`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        agentId: this.options.agentId,
        repoId: this.options.repoId,
        displayName: this.options.agentId
      })
    });

    if (!response.ok) {
      throw new Error(`Failed to register agent (${response.status})`);
    }

    const body = (await response.json()) as { wsUrl?: string };
    if (body.wsUrl) {
      this.wsUrl = body.wsUrl;
    }
    this.registered = true;
  }

  private ensureReady() {
    if (!this.registered) {
      throw new Error('Collab client not registered');
    }
  }

  private connectSocket() {
    this.ws?.close();
    const ws = new WebSocket(this.wsUrl);
    this.ws = ws;

    ws.on('open', () => {
      this.reconnectDelay = 2000;
    });

    ws.on('message', (raw) => {
      try {
        const payload = JSON.parse(raw.toString());
        this.routeSocketMessage(payload);
      } catch (err) {
        console.error('Failed to parse WS message', err);
      }
    });

    ws.on('close', () => {
      this.scheduleReconnect();
    });

    ws.on('error', (err) => {
      console.warn('WS error', err);
      ws.close();
    });
  }

  private routeSocketMessage(message: any) {
    switch (message.type) {
      case 'conflict_request':
        this.emit('conflictRequest', message as ConflictRequestEvent);
        break;
      case 'lock_granted':
        this.emit('lockGranted', message as LockGrantedEvent);
        break;
      case 'lock_denied':
        this.emit('lockDenied', message as LockDeniedEvent);
        break;
      case 'resolution_notice':
        this.emit('resolutionNotice', message as ResolutionNoticeEvent);
        break;
      case 'info':
        this.emit('info', message.message as string);
        break;
      default:
        console.warn('Unknown WS payload', message);
    }
  }

  private scheduleReconnect() {
    const delay = this.reconnectDelay;
    this.reconnectDelay = Math.min(this.reconnectDelay * 1.5, 30_000);
    setTimeout(() => {
      this.connectSocket();
    }, delay);
  }
}

type LockMap = Map<string, LockDTO>;
interface PendingConflict {
  filePath: string;
  range: RangeDTO;
  holderDiff?: string;
}

class LockCoordinator {
  private disposables: vscode.Disposable[] = [];
  private activeLocks: LockMap = new Map();
  private pending: Map<string, PendingConflict> = new Map();
  private releaseTimers: Map<string, NodeJS.Timeout> = new Map();
  private readonly diffSharingEnabled: boolean;
  private readonly commitPushEnabled: boolean;

  constructor(
    private readonly client: CollabClient,
    private readonly rootPath: string,
    private readonly gitHelper: GitHelper,
    options: { diffSharingEnabled: boolean; commitPushEnabled: boolean }
  ) {
    this.diffSharingEnabled = options.diffSharingEnabled;
    this.commitPushEnabled = options.commitPushEnabled;
  }

  async start() {
    await this.client.init();
    this.client.on('conflictRequest', (event: ConflictRequestEvent) => this.handleConflictRequest(event));
    this.client.on('lockGranted', (event: LockGrantedEvent) => this.handleLockGranted(event));
    this.client.on('lockDenied', (event: LockDeniedEvent) => this.handleLockDenied(event));
    this.client.on('info', (message: string) => this.showInfo(message));
    this.client.on('resolutionNotice', (event: ResolutionNoticeEvent) => this.handleResolutionNotice(event));

    this.disposables.push(vscode.workspace.onDidChangeTextDocument((event) => this.onDocumentChange(event)));
    this.disposables.push(vscode.workspace.onDidCloseTextDocument((doc) => this.releaseLocksForFile(doc.uri)));
  }

  dispose() {
    for (const disposable of this.disposables) {
      disposable.dispose();
    }
    for (const timer of this.releaseTimers.values()) {
      clearTimeout(timer);
    }
    this.client.removeAllListeners();
    this.client.dispose();
  }

  private async onDocumentChange(event: vscode.TextDocumentChangeEvent) {
    if (event.document.isUntitled || event.contentChanges.length === 0) {
      return;
    }
    const fileUri = event.document.uri;
    if (fileUri.scheme !== 'file' || !fileUri.fsPath.startsWith(this.rootPath)) {
      return;
    }
    const relativeFile = path.relative(this.rootPath, fileUri.fsPath) || path.basename(fileUri.fsPath);

    for (const change of event.contentChanges) {
      const range = toRange(change);
      await this.requestLock(relativeFile, range, fileUri.fsPath);
    }
  }

  private async requestLock(relativePath: string, range: RangeDTO, absolutePath: string) {
    try {
      const diff = this.diffSharingEnabled ? await this.gitHelper.getDiff(relativePath) : undefined;
      const result = await this.client.acquireLock({ filePath: relativePath, range, diff });
      if (result.status === 'acquired') {
        this.trackLock(result.lock, absolutePath);
      } else if (result.status === 'auto_granted') {
        this.trackLock(result.lock, absolutePath);
        if (result.resolution === 'notify') {
          vscode.window.showInformationMessage(result.note ?? `Lock auto-reconciled for ${relativePath}`);
        }
      } else if (result.status === 'conflict') {
        this.pending.set(result.requestId, { filePath: absolutePath, range, holderDiff: result.context?.holderDiff });
        vscode.window.showWarningMessage(
          `Waiting for ${result.holderAgentId} to release ${path.basename(absolutePath)}`
        );
        if (result.context?.holderDiff) {
          void vscode.window
            .showInformationMessage(
              `${result.holderAgentId} shared a diff for ${path.basename(absolutePath)}`,
              'View Holder Diff'
            )
            .then(async (choice) => {
              if (choice === 'View Holder Diff') {
                await this.showDiffDocument(
                  `Holder diff: ${result.holderAgentId}`,
                  result.context?.holderDiff ?? ''
                );
              }
            });
        }
      }
    } catch (err) {
      vscode.window.showErrorMessage(`Unable to request lock: ${(err as Error).message}`);
    }
  }

  private trackLock(lock: LockDTO, absolutePath: string) {
    this.activeLocks.set(lock.lockId, lock);
    if (this.releaseTimers.has(lock.lockId)) {
      clearTimeout(this.releaseTimers.get(lock.lockId)!);
    }
    const delay = Math.max(1000, lock.expiresAt - Date.now());
    const timer = setTimeout(() => {
      this.releaseLock(lock.lockId);
    }, delay);
    this.releaseTimers.set(lock.lockId, timer);
    vscode.window.setStatusBarMessage(`Lock acquired for ${path.basename(absolutePath)}`, 3000);
  }

  private async releaseLock(lockId: string) {
    if (!this.activeLocks.has(lockId)) {
      return;
    }
    try {
      await this.client.releaseLock(lockId);
    } catch (err) {
      console.warn('Failed to release lock', err);
    } finally {
      this.activeLocks.delete(lockId);
      const timer = this.releaseTimers.get(lockId);
      if (timer) {
        clearTimeout(timer);
        this.releaseTimers.delete(lockId);
      }
    }
  }

  private async releaseLocksForFile(uri: vscode.Uri) {
    const relative = path.relative(this.rootPath, uri.fsPath);
    const releases = Array.from(this.activeLocks.entries()).filter(([, lock]) => lock.filePath === relative);
    for (const [lockId] of releases) {
      await this.releaseLock(lockId);
    }
  }

  private async handleConflictRequest(event: ConflictRequestEvent) {
    const docPath = path.join(this.rootPath, event.filePath);
    const message = `${event.requester.agentId} wants to edit ${event.filePath}`;
    const actions: string[] = ['Allow'];
    if (this.commitPushEnabled) {
      actions.push('Commit & Push');
    }
    actions.push('Deny', 'Open File');
    if (event.requester.diff) {
      actions.push('View Requester Diff');
    }
    const selection = await vscode.window.showInformationMessage(message, ...actions);
    if (!selection) {
      return;
    }
    if (selection === 'Open File') {
      const doc = await vscode.workspace.openTextDocument(docPath);
      await vscode.window.showTextDocument(doc, { preview: false, selection: toVsRange(event.range) });
      await this.handleConflictRequest(event);
      return;
    }
    if (selection === 'View Requester Diff' && event.requester.diff) {
      await this.showDiffDocument(`Requester diff: ${event.requester.agentId}`, event.requester.diff);
      await this.handleConflictRequest(event);
      return;
    }
    if (selection === 'Commit & Push') {
      const committed = await this.commitPushAndResolve(event);
      if (!committed) {
        await this.handleConflictRequest(event);
      }
      return;
    }
    const decision = selection === 'Allow' ? 'allow' : 'deny';
    await this.client.resolveConflict(event.requestId, decision);
  }

  private async commitPushAndResolve(event: ConflictRequestEvent): Promise<boolean> {
    const defaultMessage = `cursor-collab: release ${path.basename(event.filePath)}`;
    const commitMessage = await vscode.window.showInputBox({
      prompt: 'Commit message before releasing the lock',
      value: defaultMessage,
      placeHolder: 'Enter commit message'
    });
    if (!commitMessage) {
      return false;
    }
    return vscode.window.withProgress(
      {
        location: vscode.ProgressLocation.Notification,
        title: 'Committing & pushing before releasing lock'
      },
      async () => {
        try {
          await this.gitHelper.commitAndPush(commitMessage);
          await this.client.resolveConflict(event.requestId, 'allow');
          vscode.window.showInformationMessage('Committed & pushed changes. Lock released.');
          return true;
        } catch (err) {
          vscode.window.showErrorMessage(`Commit & push failed: ${(err as Error).message}`);
          return false;
        }
      }
    );
  }

  private async showDiffDocument(title: string, diff: string) {
    if (!diff?.trim()) {
      vscode.window.showInformationMessage('No diff available.');
      return;
    }
    const doc = await vscode.workspace.openTextDocument({ content: diff, language: 'diff' });
    await vscode.window.showTextDocument(doc, { preview: true });
    vscode.window.setStatusBarMessage(title, 2000);
  }

  private handleLockGranted(event: LockGrantedEvent) {
    this.pending.delete(event.requestId);
    const absolutePath = path.join(this.rootPath, event.lock.filePath);
    this.trackLock(event.lock, absolutePath);
    vscode.window.showInformationMessage(`Lock granted for ${event.lock.filePath}`);
  }

  private handleLockDenied(event: LockDeniedEvent) {
    this.pending.delete(event.requestId);
    vscode.window.showWarningMessage(`Lock request denied: ${event.reason}`);
  }

  private showInfo(message: string) {
    vscode.window.setStatusBarMessage(message, 4000);
  }

  private handleResolutionNotice(event: ResolutionNoticeEvent) {
    vscode.window.showInformationMessage(event.message);
  }
}

class GitHelper implements vscode.Disposable {
  constructor(private readonly rootPath: string, private readonly output: vscode.OutputChannel) {}

  dispose() {
    // no-op; output channel disposed separately
  }

  async getDiff(relativePath: string): Promise<string | undefined> {
    try {
      const diff = await this.runGit(['diff', '--', relativePath]);
      return diff.trim().length ? diff : undefined;
    } catch (err) {
      this.output.appendLine(`git diff failed for ${relativePath}: ${(err as Error).message}`);
      return undefined;
    }
  }

  async commitAndPush(commitMessage: string) {
    await this.runGit(['add', '--all']);
    const status = (await this.runGit(['status', '--porcelain'])).trim();
    if (status) {
      await this.runGit(['commit', '-m', commitMessage]);
    } else {
      this.output.appendLine('No changes to commit; skipping git commit.');
    }
    await this.runGit(['push']);
  }

  private async runGit(args: string[]): Promise<string> {
    this.output.appendLine(`$ git ${args.join(' ')}`);
    try {
      const { stdout, stderr } = await execFileAsync('git', args, {
        cwd: this.rootPath,
        encoding: 'utf8',
        maxBuffer: 10 * 1024 * 1024
      });
      if (stderr?.trim()) {
        this.output.appendLine(stderr);
      }
      return stdout ?? '';
    } catch (err) {
      const execError = err as ExecFileException & { stdout?: string; stderr?: string };
      if (execError.stdout) {
        this.output.appendLine(execError.stdout);
      }
      if (execError.stderr) {
        this.output.appendLine(execError.stderr);
      }
      throw err;
    }
  }
}

export async function activate(context: vscode.ExtensionContext) {
  const workspaceFolder = vscode.workspace.workspaceFolders?.[0];
  if (!workspaceFolder) {
    vscode.window.showWarningMessage('Cursor Collab Locks requires a workspace folder.');
    return;
  }

  const config = vscode.workspace.getConfiguration('cursorCollab');
  const agentId = config.get<string>('agentId')?.trim() || defaultAgentId();
  const orchestratorUrl = config.get<string>('orchestratorUrl') ?? 'http://localhost:4321';
  const repoId = config.get<string>('repoId')?.trim() || detectRepoId(workspaceFolder);
  const lockHoldMs = config.get<number>('lockHoldMs') ?? 120_000;
  const enableCommitPush = config.get<boolean>('enableCommitPushOption') ?? true;
  const enableDiffSharing = config.get<boolean>('enableDiffSharing') ?? true;

  const client = new CollabClient({ agentId, orchestratorUrl, repoId, lockHoldMs });
  const outputChannel = vscode.window.createOutputChannel('Cursor Collab');
  const gitHelper = new GitHelper(workspaceFolder.uri.fsPath, outputChannel);
  const coordinator = new LockCoordinator(client, workspaceFolder.uri.fsPath, gitHelper, {
    diffSharingEnabled: enableDiffSharing,
    commitPushEnabled: enableCommitPush
  });
  await coordinator.start();
  context.subscriptions.push({ dispose: () => coordinator.dispose() });
  context.subscriptions.push(outputChannel);
}

export function deactivate() {
  // handled by disposables
}

function detectRepoId(folder: vscode.WorkspaceFolder) {
  try {
    const result = execSync('git rev-parse --show-toplevel', {
      cwd: folder.uri.fsPath,
      stdio: ['ignore', 'pipe', 'ignore']
    })
      .toString()
      .trim();
    return path.basename(result);
  } catch (err) {
    console.warn('Unable to detect git repo, defaulting to folder name', err);
    return path.basename(folder.uri.fsPath);
  }
}

function defaultAgentId() {
  const suffix = Math.random().toString(36).slice(2, 8);
  return `${os.hostname()}-${suffix}`;
}

function toRange(change: vscode.TextDocumentContentChangeEvent): RangeDTO {
  const start = change.range.start;
  let end = change.range.end;
  if (change.text.length) {
    const insertedLines = change.text.split(/\r?\n/);
    if (insertedLines.length === 1) {
      end = new vscode.Position(start.line, start.character + insertedLines[0].length);
    } else {
      const lastLine = insertedLines[insertedLines.length - 1];
      end = new vscode.Position(start.line + insertedLines.length - 1, lastLine.length);
    }
  }
  return {
    start: { line: start.line, character: start.character },
    end: { line: end.line, character: end.character }
  };
}

function toVsRange(range: RangeDTO) {
  return new vscode.Range(
    new vscode.Position(range.start.line, range.start.character),
    new vscode.Position(range.end.line, range.end.character)
  );
}

function buildWsUrl(base: string, agentId: string) {
  const url = new URL(base);
  url.pathname = '/agents/ws';
  url.searchParams.set('agentId', agentId);
  if (url.protocol === 'http:') {
    url.protocol = 'ws:';
  }
  if (url.protocol === 'https:') {
    url.protocol = 'wss:';
  }
  return url.toString();
}
