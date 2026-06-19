# Notifications SDK

A small, transport-agnostic way to get **action-needed** signals out of a GJC
session and deliver **replies** back — without scraping the terminal and without
the depth of the RPC / Coordinator / Bridge surfaces. You build your own
Discord / Telegram / Slack client against a tiny WebSocket JSON protocol; no
upstream changes are required.

> Status: the Rust core (`crates/gjc-notifications`) is implemented — the wire
> protocol, action lifecycle, loopback WebSocket server, and endpoint discovery
> file. The in-session TypeScript extension that wires GJC's `ask`/idle events to
> this core, and a bundled Telegram reference client, are tracked as follow-up
> work (see the PR description). This document is the stable client contract.

## Architecture

```
GJC session (upstream)                          your client (anywhere)
┌───────────────────────────────┐               ┌──────────────────────────┐
│ ask-tool fires / agent idle    │  action_needed │ Telegram / Discord / ... │
│   → notifications core         │ ─────────────▶ │  render + collect reply  │
│ ws://127.0.0.1:<port> (+token) │ ◀───────────── │                          │
│   reply → resolve ask gate     │     reply       │                          │
└───────────────────────────────┘               └──────────────────────────┘
```

- **One endpoint per session.** Each session runs its own loopback WebSocket
  server. There is no shared daemon, singleton, or chat↔session registry in
  upstream; multiplexing many sessions into one bot is a client-side concern.
- **Off unless configured.** No endpoint exists unless notifications are enabled
  and a token is present.
- **tmux-agnostic.** The endpoint behaves identically with or without tmux.

## Endpoint discovery

A running session writes a discovery file at:

```
<repo>/.gjc/state/notifications/<sessionId>.json
```

(`.gjc/state/` is git-ignored.) Shape:

```json
{
  "version": 1,
  "sessionId": "019edd41-...",
  "pid": 12345,
  "host": "127.0.0.1",
  "port": 53124,
  "url": "ws://127.0.0.1:53124",
  "token": "<per-session token>",
  "startedAt": 1718760000000,
  "updatedAt": 1718760000000,
  "stale": false
}
```

- The file is created `0700`/`0600` (unix) and written atomically.
- The **token is in the file** because clients need it; never log it raw.
  Stale files (dead PID, past TTL, or explicitly marked) are cleaned up on the
  next start.

Connect with the token as a query parameter:

```
ws://127.0.0.1:<port>/?token=<token>
```

A wrong/missing token is rejected at the handshake with HTTP `401`.

## Protocol

JSON text frames. Field names are `camelCase`; the `type` discriminator is
`snake_case`.

### Server → client

`action_needed` — something needs attention:

```json
{ "type": "action_needed", "id": "wg_run_stage_1", "kind": "ask",
  "sessionId": "sess-1", "question": "Proceed?", "options": ["Yes", "No"] }
```

```json
{ "type": "action_needed", "id": "idle-sess-1-7", "kind": "idle",
  "sessionId": "sess-1", "summary": "finished refactor; awaiting next step" }
```

- `kind: "ask"` is answerable **only in unattended/RPC mode** (see below). The
  `id` is the real workflow-gate id.
- `kind: "idle"` is notify-only and ephemeral (not replayed to clients that
  connect later).

`action_resolved` — a pending action is now terminal and **non-repliable**:

```json
{ "type": "action_resolved", "id": "wg_run_stage_1", "resolvedBy": "local" }
```

`resolvedBy` is `local` (answered in the CLI/TUI), `client` (a remote reply won),
or `timeout`.

`reply_rejected` — sent only to the client whose reply failed:

```json
{ "type": "reply_rejected", "id": "wg_run_stage_1", "reason": "already_answered" }
```

Reasons: `already_answered`, `unknown_action`, `invalid_answer`,
`resolver_unavailable`, `idempotency_conflict`, `unauthorized`.

### Client → server

`reply` — answer a pending `ask`:

```json
{ "type": "reply", "id": "wg_run_stage_1", "answer": 0, "token": "<token>" }
```

`answer` accepts:

- a number — zero-based option index (`0` = first option);
- a string — an option label, or free text;
- an object — `{ "selected": [0, "Maybe"], "custom": "..." }` for multi-select.

Optional `idempotencyKey` makes retries safe: the same key + same body re-acks;
the same key + different body is rejected with `idempotency_conflict`.

## Answer semantics

A remote reply answers a pending ask in **both** modes — RPC is not required:

- **Interactive / TUI mode:** the ask tool races the local selector against the
  remote reply (first valid answer wins). If you tap a button in the client, the
  ask resolves with that option; if you answer locally, the client receives
  `action_resolved` (`resolvedBy: "local"`) and the action becomes non-repliable.
- **Unattended / RPC mode:** the reply resolves the real workflow-gate, driving
  the session the same way a local answer would.

In both modes the first valid reply wins; later replies get `already_answered`.
Idle pings are notify-only.

## Minimal client example

```js
import { readFileSync } from "node:fs";
import WebSocket from "ws";

const { url, token } = JSON.parse(
  readFileSync(`.gjc/state/notifications/${sessionId}.json`, "utf8"),
);

const ws = new WebSocket(`${url}/?token=${encodeURIComponent(token)}`);

ws.on("message", (data) => {
  const msg = JSON.parse(data.toString());
  if (msg.type === "action_needed" && msg.kind === "ask") {
    // present msg.question / msg.options to the human, then:
    ws.send(JSON.stringify({ type: "reply", id: msg.id, answer: 0, token }));
  } else if (msg.type === "action_resolved") {
    // mark this action as no longer answerable in your UI
  } else if (msg.type === "reply_rejected") {
    // e.g. reason === "already_answered" → the ask was answered elsewhere
  }
});
```

Swap `ws` for a Telegram bot's long-poll loop, a Discord gateway client, or a
Slack socket-mode app — the contract above is all you implement.

## Bundled Telegram reference CLI

A runnable example client ships with the repo. Start a session with notifications
enabled, message your bot once, then bridge it:

```sh
# 1. in your repo, run a session (interactive or rpc) with notifications on
GJC_NOTIFICATIONS=1 gjc

# 2. in another terminal, bridge that session's endpoint to your Telegram bot
bun run packages/coding-agent/src/notifications/telegram-cli.ts --bot-token "$BOT_TOKEN"
#   --chat-id is auto-resolved (message the bot first); the newest endpoint file
#   under .gjc/state/notifications/ is used unless --session-id/--endpoint-file is given.
```

The bot then DMs you each `action_needed` (ask questions get inline-keyboard
buttons; idle pings are informational), and your tap / reply answers the ask in
the session. Copy `telegram-reference.ts` as the template for Discord/Slack.
