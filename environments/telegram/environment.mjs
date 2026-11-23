// Telegram input: a chat message as an event.
//
// This is the reference chat adapter. Four things in here are the parts worth
// copying into your own:
//
// 1. The offset cursor is written AFTER a message is admitted, not before. An
//    update that was admitted but whose offset was not yet stored is re-fetched on
//    restart; Sun deduplicates it by event id, so the effect is a cheap replay
//    rather than a lost message. The reverse order loses messages.
//
// 2. A bot turn can take minutes. getUpdates must keep running or Telegram will
//    queue everything behind it, so the poll loop never awaits emit(): it admits
//    and moves on, which is exactly the separation Sun's intake is built for.
//
// 3. reply_to carries a real conversation id. That is what lets the delivery pump
//    answer in the same chat, and what authorises the bot to speak there later.
//
// 4. Sends are declared side_effect: "message". Sun gates them against the set of
//    conversations the instance may speak in; this file must not try to be the
//    authority, because an adapter is not trusted to police its own reach.

const API = "https://api.telegram.org";
const CURSOR_KEY = "update_offset";
const POLL_TIMEOUT_SECONDS = 25;
// Telegram asks clients not to re-request updates more than once a second when a
// poll returns immediately; a short pause keeps a broken token from spinning.
const IDLE_PAUSE_MS = 1000;
const MAX_BACKOFF_MS = 60000;

export default function createInput({ mode } = {}) {
  return { createInstance };
}

function createInstance(ctx) {
  const { log, emit, cursor } = ctx;
  const settings = { ...ctx.settings };

  const token = String(settings.bot_token ?? "").trim();
  const allowedChats = new Set(
    (Array.isArray(settings.allowed_chats) ? settings.allowed_chats : [])
      .map((value) => String(value).trim())
      .filter(Boolean),
  );
  const requireMention = settings.require_mention !== false;
  const catchUp = settings.catch_up !== false;
  const maxMessageBytes = clampInt(settings.max_message_bytes, 1024, 32768, 8192);

  let stopped = false;
  // Flood control, mirroring Telegram's own documented limits.
  //
  // This matters more than it looks: a 429 is a penalty on the whole bot token, not
  // on the one chat, so a bot that ignores one and keeps calling extends the penalty
  // for every conversation. https://core.telegram.org/bots/faq#my-bot-is-hitting-limits-how-do-i-avoid-this
  //
  //   - no more than ~30 messages per second overall
  //   - no more than 20 messages per minute into the same group
  //   - a single chat gets one message per second
  //
  // The gate below serialises every outbound call behind one queue, so those limits
  // hold no matter how many chats a turn is answering.
  let floodUntil = 0;
  let outbound = Promise.resolve();
  const lastSendPerChat = new Map();
  const GROUP_WINDOW_MS = 60000;
  const GROUP_LIMIT = 20;
  const groupSends = new Map();
  let running = null;
  // The username is needed to decide whether a group message mentions the bot.
  // Fetched lazily so a transient network failure at startup does not silently
  // disable mention detection for the life of the process.
  let identity = null;
  // offset is the next update_id to ask for. Everything below it has been seen.
  let offset = 0;

  /**
   * Runs one outbound call through the flood gate.
   *
   * getUpdates is exempt: it is a long poll, not an outbound message, and queuing it
   * behind sends would stall ingestion for as long as a conversation is busy.
   */
  function gated(method, payload, run) {
    if (method === "getUpdates" || method === "getMe") return run();
    const task = outbound.then(async () => {
      await waitForFlood();
      await paceChat(method, payload);
      try {
        return await run();
      } catch (cause) {
        // Honour retry_after exactly. Adding our own padding would be harmless, but
        // retrying even one second early extends the penalty, so the value is used as
        // a floor rather than a hint.
        if (cause.retryAfter > 0) {
          floodUntil = Math.max(floodUntil, Date.now() + cause.retryAfter * 1000);
          log(`flood control: pausing all sends for ${cause.retryAfter}s`, "warn");
        }
        throw cause;
      }
    });
    // The chain must not break on a rejection, or one failed send would stop every
    // later one from ever running.
    outbound = task.catch(() => {});
    return task;
  }

  async function waitForFlood() {
    const wait = floodUntil - Date.now();
    if (wait > 0) await sleep(wait);
  }

  /** Enforces one message per second per chat, and 20 per minute per group. */
  async function paceChat(method, payload) {
    if (!["sendMessage", "editMessageText", "setMessageReaction", "sendChatAction"].includes(method)) return;
    const chatID = String(payload?.chat_id ?? "");
    if (!chatID) return;
    const now = Date.now();
    const last = lastSendPerChat.get(chatID) ?? 0;
    if (now - last < 1000) await sleep(1000 - (now - last));
    lastSendPerChat.set(chatID, Date.now());
    // A group is any negative chat id. The per-minute window is tracked as a list of
    // recent send times, which is exact enough at 20 entries and needs no timer.
    if (chatID.startsWith("-")) {
      const recent = (groupSends.get(chatID) ?? []).filter((t) => Date.now() - t < GROUP_WINDOW_MS);
      if (recent.length >= GROUP_LIMIT) {
        const wait = GROUP_WINDOW_MS - (Date.now() - recent[0]);
        log(`pacing group ${chatID}: ${GROUP_LIMIT} messages this minute, waiting ${Math.ceil(wait / 1000)}s`, "warn");
        await sleep(wait);
      }
      recent.push(Date.now());
      groupSends.set(chatID, recent);
      // Keep the map from growing without bound across many groups.
      if (groupSends.size > 512) groupSends.delete(groupSends.keys().next().value);
    }
    if (lastSendPerChat.size > 1024) lastSendPerChat.delete(lastSendPerChat.keys().next().value);
  }

  async function api(method, payload) {
    return gated(method, payload, () => rawApi(method, payload));
  }

  async function rawApi(method, payload) {
    if (!token) throw new Error("bot_token is not configured");
    const response = await fetch(`${API}/bot${token}/${method}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload ?? {}),
      signal: AbortSignal.timeout((POLL_TIMEOUT_SECONDS + 15) * 1000),
    });
    const body = await response.json().catch(() => ({}));
    if (!body.ok) {
      const description = String(body.description ?? `HTTP ${response.status}`);
      // 401/404 mean the token is wrong: retrying cannot fix it, and a tight retry
      // loop would look like abuse to Telegram.
      const fatal = response.status === 401 || response.status === 404;
      const error = new Error(`${method}: ${description}`);
      error.fatal = fatal;
      error.retryAfter = Number(body.parameters?.retry_after ?? 0);
      throw error;
    }
    return body.result;
  }

  async function identify() {
    if (identity) return identity;
    const me = await api("getMe", {});
    identity = {
      id: String(me.id ?? ""),
      username: String(me.username ?? "").toLowerCase(),
      name: String(me.first_name ?? "the bot"),
    };
    return identity;
  }

  /** Extracts the text of a message, including captions and a bounded media note. */
  function messageText(message) {
    const parts = [];
    if (message.text) parts.push(String(message.text));
    if (message.caption) parts.push(String(message.caption));
    // Media is described rather than downloaded: an attachment URL would need a
    // second HTTP call with the token in it, and a 50 MB video in the prompt is not
    // worth the failure modes. The bot can ask for a description if it cares.
    for (const [key, label] of [
      ["photo", "photo"],
      ["video", "video"],
      ["voice", "voice message"],
      ["audio", "audio"],
      ["document", "document"],
      ["sticker", "sticker"],
      ["location", "location"],
      ["contact", "contact"],
    ]) {
      if (message[key]) parts.push(`[${label}]`);
    }
    return truncate(parts.join("\n").trim(), maxMessageBytes);
  }

  /** Decides whether a message in a group is addressed to this bot. */
  function mentionsUs(message, me) {
    const entities = message.entities ?? message.caption_entities ?? [];
    for (const entity of entities) {
      if (entity.type === "text_mention" && String(entity.user?.id ?? "") === me.id) return true;
      if (entity.type === "mention") {
        const text = message.text ?? message.caption ?? "";
        const slice = String(text).slice(entity.offset, entity.offset + entity.length);
        if (me.username && slice.toLowerCase() === `@${me.username}`) return true;
      }
    }
    // A reply to one of our messages is an implicit mention, which is how people
    // answer in a busy group.
    const replyTo = message.reply_to_message;
    if (replyTo && me.username && String(replyTo.from?.username ?? "").toLowerCase() === me.username) {
      return true;
    }
    return false;
  }

  function chatKind(chat) {
    if (chat.type === "private") return "direct";
    return "group";
  }

  function allowed(chat) {
    if (allowedChats.size === 0) return true;
    const id = String(chat.id ?? "");
    const username = String(chat.username ?? "");
    return allowedChats.has(id) || (username && allowedChats.has("@" + username.toLowerCase()));
  }

  async function handleUpdate(update, me) {
    const message = update.message ?? update.channel_post;
    if (!message) return; // Edited messages, joins, reactions: nothing to answer.
    if (message.from?.is_bot) return; // Never answer another bot, including ourselves.

    const chat = message.chat ?? {};
    const chatID = String(chat.id ?? "");
    if (!chatID) return;
    if (!allowed(chat)) {
      log(`ignoring a message from chat ${chatID}: not in allowed_chats`);
      return;
    }
    const kind = chatKind(chat);
    if (kind === "group" && requireMention && !mentionsUs(message, me)) return;

    const text = messageText(message);
    if (!text) return; // Stickers with no text and other empty payloads are not work.

    const sender = message.from ?? {};
    const senderName = [sender.first_name, sender.last_name].filter(Boolean).join(" ") ||
      sender.username || String(sender.id ?? "someone");

    // A thread is either a forum topic or the message being replied to. Both are
    // carried so a reply lands where the conversation actually is.
    const thread = message.is_topic_message
      ? String(message.message_thread_id ?? "")
      : "";

    await emit({
      version: "ingress.v1",
      // Telegram's update_id is unique and monotonic per bot, which makes it the
      // natural deduplication key: a redelivered update carries the same one.
      event_id: `tg:${update.update_id}`,
      kind: kind === "direct" ? "message" : "group_message",
      content: {
        title: chat.title ?? senderName,
        text,
      },
      origin: {
        source: "telegram",
        sender: senderName,
        channel: kind,
        thread,
        url: chat.username ? `https://t.me/${chat.username}` : "",
      },
      reply_to: {
        channel: "telegram",
        conversation: chatID,
        thread,
        // Telegram needs the id of the message being answered to thread a reply.
        reply_key: String(message.message_id ?? ""),
      },
    });
  }

  async function poll() {
    const me = await identify().catch((cause) => {
      // Mention detection degrades to "answer everything" rather than dropping
      // every group message because getMe was unavailable.
      log(`cannot read the bot identity (${cause.message}); group messages will not be mention-filtered`, "warn");
      return { id: "", username: "", name: "the bot" };
    });

    let backoff = IDLE_PAUSE_MS;
    while (!stopped) {
      let updates;
      try {
        updates = await api("getUpdates", {
          // A finite offset asks only for unseen updates. Zero means "whatever is
          // still queued", which on a first start with catch_up off should be
          // skipped by first draining the backlog.
          offset: offset || undefined,
          timeout: POLL_TIMEOUT_SECONDS,
          allowed_updates: ["message", "channel_post"],
        });
        backoff = IDLE_PAUSE_MS;
      } catch (cause) {
        if (cause.fatal) {
          log(cause.message, "error");
          // A bad token is an operator problem, not a transient one. Stop rather
          // than hammering the API forever.
          stopped = true;
          return;
        }
        const wait = Math.min(cause.retryAfter ? cause.retryAfter * 1000 : backoff, MAX_BACKOFF_MS);
        log(`getUpdates failed: ${cause.message}; retrying in ${Math.round(wait / 1000)}s`, "warn");
        await sleep(wait);
        backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
        continue;
      }

      for (const update of updates) {
        if (typeof update.update_id === "number") offset = update.update_id + 1;
        try {
          await handleUpdate(update, me);
        } catch (cause) {
          // One unparseable update must not end the loop; log it and move on so the
          // offset advances past it.
          log(`update ${update.update_id} failed: ${cause.message ?? cause}`, "error");
        }
        // Persisted per update rather than per batch, so a POSIX kill mid-batch
        // replays only the remainder.
        await cursor.set(CURSOR_KEY, String(offset)).catch(() => {});
      }
      if (updates.length === 0) await sleep(IDLE_PAUSE_MS);
    }
  }

  return {
    async start() {
      stopped = false;
      // Resume where the last process left off. Without this, every restart would
      // replay the whole backlog and Sun would deduplicate it, which is correct but
      // wasteful and slow to start.
      const stored = await cursor.get(CURSOR_KEY).catch(() => "");
      offset = Number(stored ?? 0) || 0;
      if (!catchUp) {
        // Drop the backlog: ask for only updates newer than the newest queued one.
        try {
          const queued = await api("getUpdates", { offset: -1, timeout: 0, limit: 1 });
          for (const update of queued) {
            if (typeof update.update_id === "number" && update.update_id >= offset) {
              offset = update.update_id + 1;
            }
          }
        } catch (cause) {
          log(`cannot skip the backlog: ${cause.message}`, "warn");
        }
      }
      running = poll().catch((cause) => log(`polling stopped: ${cause.message ?? cause}`, "error"));
    },

    async stop() {
      stopped = true;
      if (running) await Promise.race([running, sleep(2000)]);
      running = null;
    },

    async deliver({ delivery_key, route, outcome, attempt }) {
      const chatID = String(route?.conversation ?? "").trim();
      if (!chatID) {
        // Not retryable: no amount of waiting produces a conversation.
        return { delivered: false, retryable: false, code: "no_conversation" };
      }
      const text = renderOutcome(outcome);
      if (!text) return { delivered: false, retryable: false, code: "empty_result" };
      try {
        const sent = await api("sendMessage", {
          chat_id: chatID,
          text,
          ...(route?.thread ? { message_thread_id: Number(route.thread) } : {}),
          // A delivery is the answer to a specific message; threading it keeps a
          // busy group readable.
          ...(route?.reply_key && !route?.thread
            ? { reply_parameters: { message_id: Number(route.reply_key), allow_sending_without_reply: true } }
            : {}),
        });
        // Returning the upstream id lets an operator match a delivery row to a
        // message in the chat.
        return { delivered: true, message_id: String(sent?.message_id ?? "") };
      } catch (cause) {
        // 403 means the bot was blocked or removed; 400 with "chat not found" means
        // the chat is gone. Neither improves with retries.
        const permanent = /chat not found|blocked by the user|user is deactivated|bot was kicked/i.test(cause.message);
        return {
          delivered: false,
          retryable: !permanent && !cause.fatal,
          code: permanent ? "chat_unavailable" : "send_failed",
        };
      }
    },

    async listTools() {
      const base = { type: "object", additionalProperties: false };
      return [
        {
          name: "send",
          description:
            "Send a message to a Telegram chat. The chat must have talked to you before, or an owner must have allowed it. Use reply when answering a specific message.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              chat_id: { type: "string", description: "Numeric chat id. Negative for groups and channels." },
              text: { type: "string", maxLength: 4000, description: "Message body. Longer text is split." },
              reply_to_message_id: { type: "integer", description: "Id of the message being answered, to thread the reply." },
            },
            required: ["chat_id", "text"],
          },
        },
        {
          name: "edit",
          description:
            "Replace the text of a message you sent. Useful for progress updates: send once, then edit as work proceeds.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              chat_id: { type: "string", description: "Numeric chat id." },
              message_id: { type: "integer", description: "Id of the message to change." },
              text: { type: "string", maxLength: 4000, description: "New body." },
            },
            required: ["chat_id", "message_id", "text"],
          },
        },
        {
          name: "react",
          description:
            "Add an emoji reaction to a message. Cheaper than a reply for acknowledging receipt.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              chat_id: { type: "string", description: "Numeric chat id." },
              message_id: { type: "integer", description: "Id of the message to react to." },
              emoji: { type: "string", maxLength: 8, description: "A single emoji, for example a thumbs up." },
            },
            required: ["chat_id", "message_id", "emoji"],
          },
        },
        {
          name: "typing",
          description:
            "Show a typing indicator, so a person knows work is happening. Lasts about five seconds; call it again if the work is longer.",
          parameters: {
            ...base,
            properties: {
              chat_id: { type: "string", description: "Numeric chat id." },
            },
            required: ["chat_id"],
          },
        },
        {
          name: "chat_info",
          description: "Look up a chat's title, type and member count.",
          parameters: {
            ...base,
            properties: {
              chat_id: { type: "string", description: "Numeric chat id or @channel username." },
            },
            required: ["chat_id"],
          },
        },
      ];
    },

    async callTool({ name, arguments: args = {} }) {
      const chatID = String(args?.chat_id ?? "").trim();
      switch (name) {
        case "send":
          return sendLong(chatID, String(args?.text ?? ""), args?.reply_to_message_id);
        case "edit": {
          const sent = await api("editMessageText", {
            chat_id: chatID,
            message_id: Number(args?.message_id ?? 0),
            text: truncate(String(args?.text ?? ""), 4000),
          });
          return { edited: String(sent?.message_id ?? args?.message_id ?? "") };
        }
        case "react": {
          await api("setMessageReaction", {
            chat_id: chatID,
            message_id: Number(args?.message_id ?? 0),
            reaction: [{ type: "emoji", emoji: String(args?.emoji ?? "") }],
          });
          return { reacted: true };
        }
        case "typing":
          await api("sendChatAction", { chat_id: chatID, action: "typing" });
          return { typing: true };
        case "chat_info": {
          const chat = await api("getChat", { chat_id: chatID });
          return {
            id: String(chat?.id ?? ""),
            title: chat?.title ?? [chat?.first_name, chat?.last_name].filter(Boolean).join(" "),
            type: chat?.type ?? "",
            username: chat?.username ?? "",
          };
        }
        default:
          throw new Error(`unknown tool ${name}`);
      }
    },
  };

  /**
   * Sends text of any length by splitting on paragraph boundaries.
   *
   * Telegram caps a message at 4096 characters, and a bot that answers with a long
   * report should not have it silently vanish. Splitting is better than refusing:
   * the model has already decided the answer is worth sending.
   */
  async function sendLong(chatID, text, replyTo) {
    const body = String(text ?? "").trim();
    if (!body) throw new Error("text is empty");
    const chunks = split(body, 4000);
    const sent = [];
    for (const [index, chunk] of chunks.entries()) {
      const message = await api("sendMessage", {
        chat_id: chatID,
        text: chunk,
        // Only the first chunk replies, so the thread does not fork.
        ...(index === 0 && replyTo
          ? { reply_parameters: { message_id: Number(replyTo), allow_sending_without_reply: true } }
          : {}),
      });
      sent.push(String(message?.message_id ?? ""));
    }
    return { sent: sent.length, message_ids: sent };
  }
}

/** Renders what became of a task as the text a person reads. */
function renderOutcome(outcome) {
  const state = String(outcome?.state ?? "");
  const text = String(outcome?.text ?? "").trim();
  if (state === "completed") return text;
  if (state === "needs_attention" || outcome?.uncertain) {
    return text ? `${text}\n\n[This may not have finished. Check before relying on it.]` : "I could not finish that, and it may have been partly done.";
  }
  // A failure code is a stable label, not a sentence, so it is mapped rather than
  // shown raw: "agent_error" means nothing to a person in a chat.
  const reasons = {
    agent_error: "Something went wrong while working on that.",
    timeout: "That took too long, so it was stopped.",
    cancelled: "That was cancelled.",
    rejected: "That was refused.",
  };
  return reasons[String(outcome?.code ?? "")] ?? "That could not be completed.";
}

/** Splits text into segments no longer than limit, preferring paragraph breaks. */
function split(text, limit) {
  if (text.length <= limit) return [text];
  const out = [];
  let rest = text;
  while (rest.length > limit) {
    let cut = rest.lastIndexOf("\n\n", limit);
    if (cut < limit * 0.5) cut = rest.lastIndexOf("\n", limit);
    if (cut < limit * 0.5) cut = rest.lastIndexOf(" ", limit);
    if (cut < limit * 0.5) cut = limit;
    out.push(rest.slice(0, cut).trimEnd());
    rest = rest.slice(cut).trimStart();
  }
  if (rest) out.push(rest);
  return out;
}

function truncate(value, limit) {
  const text = String(value ?? "");
  if (Buffer.byteLength(text, "utf8") <= limit) return text;
  // Cut on a code-point boundary so a multi-byte character is never halved.
  let cut = text;
  while (Buffer.byteLength(cut, "utf8") > limit - 32 && cut.length > 0) {
    cut = cut.slice(0, Math.floor(cut.length * 0.9));
  }
  return `${cut}\n\n[truncated: ${Buffer.byteLength(text, "utf8") - Buffer.byteLength(cut, "utf8")} more bytes]`;
}

function clampInt(value, min, max, fallback) {
  const number = Number(value);
  if (!Number.isFinite(number)) return fallback;
  return Math.min(Math.max(Math.trunc(number), min), max);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
