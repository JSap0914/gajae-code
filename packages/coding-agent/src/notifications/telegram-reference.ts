/**
 * Telegram **reference** client for the notifications SDK.
 *
 * This is an example/template, NOT an upstream-owned integration: it implements
 * the documented WS protocol (see `docs/notifications-sdk.md`) so you can copy it
 * to build Discord/Slack/etc. clients with zero upstream changes. The Bot API
 * transport shape is salvaged from the removed `telegram-remote` package.
 *
 * Flow: read the endpoint discovery file -> connect to the session WS -> render
 * `action_needed` to a Telegram chat (inline keyboard for options) -> map button
 * taps / text replies to `reply` frames -> reflect `action_resolved` /
 * `reply_rejected`.
 *
 * Dependency-free: uses global `fetch` and `WebSocket` (Bun/Node 22+).
 */

import * as fs from "node:fs";

/** One inline-keyboard button. */
export interface InlineButton {
	text: string;
	callback_data: string;
}

/** A rendered Telegram message for an `action_needed`. */
export interface RenderedMessage {
	text: string;
	inline_keyboard?: InlineButton[][];
}

/** Encode `actionId` + option `index` into Telegram callback_data (<=64 bytes). */
export function encodeCallbackData(actionId: string, index: number): string {
	return `r:${index}:${actionId}`.slice(0, 64);
}

/** Decode callback_data produced by {@link encodeCallbackData}. */
export function decodeCallbackData(data: string): { id: string; index: number } | null {
	const m = /^r:(\d+):(.+)$/.exec(data);
	if (!m) return null;
	return { index: Number(m[1]), id: m[2]! };
}

/** Render an `action_needed` payload into a Telegram message. */
export function buildActionMessage(action: {
	kind: "ask" | "idle";
	id: string;
	question?: string;
	options?: string[];
	summary?: string;
}): RenderedMessage {
	if (action.kind === "idle") {
		return { text: `🟢 Agent idle\n${action.summary ?? "(no summary)"}` };
	}
	const text = `❓ ${action.question ?? "Question"}`;
	const options = action.options ?? [];
	if (options.length === 0) return { text: `${text}\n\n(reply with text)` };
	const inline_keyboard = options.map((label, i) => [
		{ text: label, callback_data: encodeCallbackData(action.id, i) },
	]);
	return { text, inline_keyboard };
}

/** A protocol `reply` frame the client should send to the server. */
export interface ReplyFrame {
	type: "reply";
	id: string;
	answer: number | string;
	token: string;
}

/**
 * Map a Telegram update into a reply frame, given the most recent pending ask id
 * (for free-text replies). Returns `null` when the update is not actionable.
 */
export function telegramUpdateToReply(
	update: unknown,
	token: string,
	latestPendingAskId: string | undefined,
): ReplyFrame | null {
	const u = update as {
		callback_query?: { data?: string };
		message?: { text?: string };
	};
	if (u.callback_query?.data) {
		const decoded = decodeCallbackData(u.callback_query.data);
		if (decoded) return { type: "reply", id: decoded.id, answer: decoded.index, token };
	}
	if (u.message?.text && latestPendingAskId) {
		return { type: "reply", id: latestPendingAskId, answer: u.message.text, token };
	}
	return null;
}

/** Read `{url, token}` from an endpoint discovery file. */
export function readEndpoint(path: string): { url: string; token: string } {
	const raw = JSON.parse(fs.readFileSync(path, "utf8")) as { url?: unknown; token?: unknown };
	if (typeof raw.url !== "string" || typeof raw.token !== "string") {
		throw new Error(`invalid endpoint file: ${path}`);
	}
	return { url: raw.url, token: raw.token };
}

/** Options for {@link runTelegramReferenceClient}. */
export interface TelegramReferenceOptions {
	botToken: string;
	chatId: string;
	endpointFile: string;
	apiBase?: string;
	fetchImpl?: typeof fetch;
}

/**
 * Run the reference bridge until the WebSocket closes. Sends `action_needed` to
 * the chat and forwards taps/text as replies. This is a minimal example loop;
 * production clients add reconnection, multi-chat routing, and persistence.
 */
export async function runTelegramReferenceClient(opts: TelegramReferenceOptions): Promise<void> {
	const fetchImpl = opts.fetchImpl ?? fetch;
	const apiBase = opts.apiBase ?? "https://api.telegram.org";
	const api = `${apiBase}/bot${opts.botToken}`;
	const { url, token } = readEndpoint(opts.endpointFile);

	const ws = new WebSocket(`${url}/?token=${encodeURIComponent(token)}`);
	let latestPendingAskId: string | undefined;

	const send = (method: string, body: unknown): Promise<Response> =>
		fetchImpl(`${api}/${method}`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify(body),
		});

	ws.addEventListener("message", (ev: MessageEvent) => {
		const msg = JSON.parse(String(ev.data)) as {
			type: string;
			kind?: "ask" | "idle";
			id?: string;
			question?: string;
			options?: string[];
			summary?: string;
			reason?: string;
		};
		if (msg.type === "action_needed" && msg.id) {
			if (msg.kind === "ask") latestPendingAskId = msg.id;
			const rendered = buildActionMessage({
				kind: msg.kind ?? "ask",
				id: msg.id,
				question: msg.question,
				options: msg.options,
				summary: msg.summary,
			});
			void send("sendMessage", {
				chat_id: opts.chatId,
				text: rendered.text,
				...(rendered.inline_keyboard ? { reply_markup: { inline_keyboard: rendered.inline_keyboard } } : {}),
			});
		} else if (msg.type === "action_resolved" && msg.id === latestPendingAskId) {
			latestPendingAskId = undefined;
		}
	});

	// Telegram long-poll loop.
	let offset = 0;
	let running = true;
	ws.addEventListener("close", () => {
		running = false;
	});

	while (running) {
		const res = await send("getUpdates", { offset, timeout: 25, allowed_updates: ["message", "callback_query"] });
		const body = (await res.json()) as { result?: Array<{ update_id: number } & Record<string, unknown>> };
		for (const update of body.result ?? []) {
			offset = update.update_id + 1;
			const callbackId = (update as { callback_query?: { id?: unknown } }).callback_query?.id;
			if (typeof callbackId === "string") {
				void send("answerCallbackQuery", { callback_query_id: callbackId });
			}
			const reply = telegramUpdateToReply(update, token, latestPendingAskId);
			if (reply && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(reply));
		}
	}
}
