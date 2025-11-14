# Hydra Collaborative Cursor Agents

This repo contains an experimental Cursor extension paired with a lightweight orchestrator for coordinating locks between multiple Cursor agents working inside the same Git repository.

## Project Structure
- `extensions/cursor-collab-lock` – VS Code-compatible Cursor extension that watches edits, requests locks, and surfaces conflict prompts.
- `packages/orchestrator` – Node.js (Fastify + WebSocket) coordination service that tracks locks per repo/file/range and brokers conflict resolutions.
- `docs/` – architecture notes and design rationale.

## Quick Start
1. Install dependencies from the repo root:
   ```bash
   npm install
   ```
2. Run the orchestrator (default port 4321):
   ```bash
   npm run dev --workspace packages/orchestrator
   ```
3. In Cursor, open the command palette and install the extension from `extensions/cursor-collab-lock` (use `npm run package` first to build a `.vsix`).
4. Configure the extension settings per developer/agent:
   - `cursorCollab.agentId`
   - `cursorCollab.orchestratorUrl`
   - `cursorCollab.repoId` (auto-detected but can be overridden)
   - `cursorCollab.lockHoldMs` (default 120000 ms)
   - `cursorCollab.enableCommitPushOption` (gate lock release on commit/push)
   - `cursorCollab.enableDiffSharing` (controls diff-based arbitration)

## Status
- ✅ Architecture + protocol draft.
- 🚧 MVP implementation with HTTP + WebSocket wiring.
- ⏳ Future work: persistence, authentication, richer UI overlays.
