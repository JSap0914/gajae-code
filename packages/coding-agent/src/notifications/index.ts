/**
 * Notifications extension.
 *
 * Hosts a per-session loopback WebSocket notification server (the Rust core via
 * N-API) and bridges GJC session events to it:
 * - `tool_call` for the `ask` tool   -> `action_needed` (kind `ask`)
 * - `tool_result` for the `ask` tool -> `action_resolved` (resolved locally)
 * - `turn_end`                        -> `action_needed` (kind `idle`, deduped)
 * - `session_shutdown`                -> stop the server
 *
 * Interactive/TUI mode is **notify-only**: there is no in-process unattended gate
 * resolver on `ExtensionContext`, so remote replies are rejected with
 * `resolver_unavailable`. Wiring the unattended `WorkflowGateExtensionBridge`
 * (so remote answers resolve the real gate) is the follow-up integration.
 *
 * Enable by setting `GJC_NOTIFICATIONS=1` (a token is generated) or by providing
 * `GJC_NOTIFICATIONS_TOKEN`.
 */

import * as crypto from "node:crypto";
import * as path from "node:path";
import { NotificationServer } from "@gajae-code/natives";
import { logger } from "@gajae-code/utils";
import type { ExtensionContext, ExtensionFactory } from "../extensibility/extensions";
import { asksFromAskInput, idleDedupeKey, summaryFromMessage } from "./helpers";

interface SessionRuntime {
	server: NotificationServer;
	notifiedIdleTurns: Set<string>;
	/** toolCallId -> action ids registered for that ask call. */
	pendingByToolCall: Map<string, string[]>;
	/** Unattended/RPC mode: remote replies resolve the real gate. */
	unattended: boolean;
	/** gate_id -> option labels, captured at gate emission for answer mapping. */
	gateOptions: Map<string, string[]>;
}

/** Map a client answer (JSON `ReplyAnswer`) to the workflow-gate answer shape. */
function mapAnswerToGate(
	answerJson: string,
	options: string[],
): { selected: string[]; other?: boolean; custom?: string } {
	let answer: unknown;
	try {
		answer = JSON.parse(answerJson);
	} catch {
		answer = answerJson;
	}
	if (typeof answer === "number") {
		const label = options[answer];
		return label === undefined ? { selected: [], other: true, custom: String(answer) } : { selected: [label] };
	}
	if (typeof answer === "string") {
		return options.includes(answer) ? { selected: [answer] } : { selected: [], other: true, custom: answer };
	}
	if (answer && typeof answer === "object") {
		const obj = answer as { selected?: unknown; custom?: unknown };
		const selected = Array.isArray(obj.selected)
			? obj.selected.map(s => (typeof s === "number" ? (options[s] ?? String(s)) : String(s)))
			: [];
		const custom = typeof obj.custom === "string" ? obj.custom : undefined;
		return { selected, other: custom !== undefined, custom };
	}
	return { selected: [] };
}

export function notificationsEnabled(): boolean {
	return process.env.GJC_NOTIFICATIONS === "1" || Boolean(process.env.GJC_NOTIFICATIONS_TOKEN);
}

function resolveToken(): string {
	return process.env.GJC_NOTIFICATIONS_TOKEN ?? crypto.randomBytes(24).toString("base64url");
}

export const createNotificationsExtension: ExtensionFactory = api => {
	const runtimes = new Map<string, SessionRuntime>();
	const sessionId = (ctx: ExtensionContext): string => ctx.sessionManager.getSessionId();

	api.on("session_start", async (_event, ctx) => {
		if (!notificationsEnabled()) return;
		const id = sessionId(ctx);
		if (runtimes.has(id)) return;

		const stateRoot = path.join(ctx.cwd, ".gjc", "state");
		const gate = ctx.workflowGate;
		const unattended =
			gate?.isUnattended?.() === true &&
			typeof gate.onGateEmitted === "function" &&
			typeof gate.resolveGate === "function";
		const gateOptions = new Map<string, string[]>();

		// Resolver is available only in unattended/RPC mode; TUI is notify-only.
		const server = new NotificationServer(id, resolveToken(), stateRoot, unattended);

		server.onReply((err, reply) => {
			if (err || !reply) return;
			if (unattended && gate?.resolveGate) {
				// Resolve the REAL workflow gate, then confirm so action_resolved is genuine.
				const options = gateOptions.get(reply.id) ?? [];
				const answer = mapAnswerToGate(reply.answerJson, options);
				gate
					.resolveGate({ gate_id: reply.id, answer, idempotency_key: reply.idempotencyKey ?? undefined })
					.then(() => server.resolveClient(reply.id, reply.answerJson, reply.idempotencyKey ?? undefined))
					.catch(e => {
						logger.warn(`notifications: resolveGate failed: ${String(e)}`);
						try {
							server.reject(reply.id, "invalid_answer");
						} catch {}
					});
				return;
			}
			// No resolver: reject rather than emitting a false action_resolved.
			try {
				server.reject(reply.id, "resolver_unavailable");
			} catch (e) {
				logger.warn(`notifications: reject failed: ${String(e)}`);
			}
		});

		try {
			const endpoint = await server.start();
			runtimes.set(id, {
				server,
				notifiedIdleTurns: new Set(),
				pendingByToolCall: new Map(),
				unattended,
				gateOptions,
			});
			logger.info(`notifications: serving session ${id} at ${endpoint.url} (unattended=${unattended})`);

			// Unattended: a real ask emits a workflow gate; register it repliable by gate_id.
			if (unattended && gate?.onGateEmitted) {
				gate.onGateEmitted(g => {
					const options = (g.options ?? []).map(o => String((o as { label?: unknown }).label ?? ""));
					gateOptions.set(g.gate_id, options);
					const promptCtx = g.context as { prompt?: unknown; title?: unknown } | undefined;
					const question =
						(typeof promptCtx?.prompt === "string" && promptCtx.prompt) ||
						(typeof promptCtx?.title === "string" && promptCtx.title) ||
						"Question";
					try {
						server.registerAsk(
							JSON.stringify({ id: g.gate_id, kind: "ask", sessionId: id, question, options }),
							true,
						);
					} catch (e) {
						logger.warn(`notifications: registerAsk (gate) failed: ${String(e)}`);
					}
				});
			}
		} catch (e) {
			logger.warn(`notifications: failed to start server: ${String(e)}`);
		}
	});

	api.on("tool_call", (event, ctx) => {
		if (event.toolName !== "ask") return;
		const rt = runtimes.get(sessionId(ctx));
		if (!rt) return;
		// Unattended mode registers asks via onGateEmitted (real gate_id); skip here.
		if (rt.unattended) return;
		const asks = asksFromAskInput(event.toolCallId, (event as { input?: unknown }).input);
		const ids: string[] = [];
		for (const ask of asks) {
			const needed = {
				id: ask.id,
				kind: "ask",
				sessionId: sessionId(ctx),
				question: ask.question,
				options: ask.options,
			};
			try {
				// repliable=false: interactive/TUI cannot resolve the gate remotely.
				rt.server.registerAsk(JSON.stringify(needed), false);
				ids.push(ask.id);
			} catch (e) {
				logger.warn(`notifications: registerAsk failed: ${String(e)}`);
			}
		}
		if (ids.length > 0) rt.pendingByToolCall.set(event.toolCallId, ids);
	});

	api.on("tool_result", (event, ctx) => {
		if (event.toolName !== "ask") return;
		const rt = runtimes.get(sessionId(ctx));
		if (!rt) return;
		const ids = rt.pendingByToolCall.get(event.toolCallId);
		if (!ids) return;
		rt.pendingByToolCall.delete(event.toolCallId);
		for (const id of ids) {
			try {
				// The local CLI/TUI answered it -> broadcast action_resolved (local).
				rt.server.resolveLocal(id, undefined);
			} catch (e) {
				logger.warn(`notifications: resolveLocal failed: ${String(e)}`);
			}
		}
	});

	api.on("turn_end", (event, ctx) => {
		const id = sessionId(ctx);
		const rt = runtimes.get(id);
		if (!rt) return;
		const key = idleDedupeKey(id, event.turnIndex);
		if (rt.notifiedIdleTurns.has(key)) return;
		rt.notifiedIdleTurns.add(key);
		const needed = {
			id: `idle:${key}`,
			kind: "idle",
			sessionId: id,
			summary: summaryFromMessage(event.message),
		};
		try {
			rt.server.noteIdle(JSON.stringify(needed));
		} catch (e) {
			logger.warn(`notifications: noteIdle failed: ${String(e)}`);
		}
	});

	api.on("session_shutdown", (_event, ctx) => {
		const id = sessionId(ctx);
		const rt = runtimes.get(id);
		if (!rt) return;
		runtimes.delete(id);
		try {
			rt.server.stop();
		} catch (e) {
			logger.warn(`notifications: stop failed: ${String(e)}`);
		}
	});
};
