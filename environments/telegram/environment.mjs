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
// Shown on the message Sun just accepted, so the person knows it arrived.
const RECEIPT_EMOJI = "\u{1F440}";
// Telegram's typing action lasts about five seconds, so it is refreshed while the
// work runs. Slower than the expiry would stutter; much faster is pointless load.
const TYPING_REFRESH_MS = 4500;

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
  // The controller for the in-flight getUpdates, so stop() can cancel it rather
  // than leave a 25-second request open on Telegram's side.
  let activePoll = null;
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

  async function rawApi(method, payload, { signal } = {}) {
    if (!token) throw new Error("bot_token is not configured");
    // An explicit signal (a stop cancelling its long poll) wins; otherwise the
    // request is bounded by its own timeout.
    const timeout = AbortSignal.timeout((POLL_TIMEOUT_SECONDS + 15) * 1000);
    const response = await fetch(`${API}/bot${token}/${method}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(payload ?? {}),
      signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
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

  // The bot a chat has selected, persisted per chat so a choice survives a restart.
  // Telegram has no server-side per-chat state Sun could read, and the adapter owns
  // the cursor store, so this is the natural home for it.
  const selectedBotKey = (chatID) => `bot:${chatID}`;

  async function selectedBot(chatID) {
    return String((await cursor.get(selectedBotKey(chatID)).catch(() => "")) ?? "").trim();
  }

  // Throws when the selection cannot be stored. Swallowing it made the bot
  // announce "now talking to X" while still answering as the previous bot, which
  // is the worst possible outcome: the user is told their choice took effect when
  // it did not.
  async function setSelectedBot(chatID, alias) {
    await cursor.set(selectedBotKey(chatID), String(alias ?? ""));
  }

  // Commands are parsed here, not in Sun, because only the adapter knows how this
  // channel expresses them. Sun receives a normalised "command" event and owns what
  // the command means, so /stop behaves the same on every channel.
  function parseCommand(text) {
    const trimmed = String(text ?? "").trim();
    if (!trimmed.startsWith("/")) return null;
    // Telegram appends @botname in groups so other bots ignore the command.
    const word = trimmed.slice(1).split(/\s+/)[0].split("@")[0].toLowerCase();
    switch (word) {
      case "new":
      case "stop":
      case "models":
        return { name: word, rest: trimmed.slice(1 + word.length).trim() };
      default:
        return null;
    }
  }

  // A command that names a bot switches this chat to it instead of being sent on.
  async function handleSelect(text, chatID) {
    const match = /^\/select(?:@\S+)?\s+(\S+)/i.exec(String(text ?? "").trim());
    if (!match) return false;
    let text2;
    try {
      await setSelectedBot(chatID, match[1]);
      text2 = `This chat now talks to ${match[1]}.`;
    } catch (cause) {
      log(`could not store the selection: ${cause.message}`, "warn");
      text2 = `I could not remember that choice, so this chat still talks to the previous bot.`;
    }
    await api("sendMessage", { chat_id: chatID, text: text2, parse_mode: undefined })
      .catch((cause) => log(`could not confirm the selection: ${cause.message}`, "warn"));
    return true;
  }

  function replyKeyboard(reply) {
    if (!reply?.choices?.length) return undefined;
    // One button per row: bot names are not fixed-width, and a 2-up grid misaligns
    // as soon as one name is long.
    return {
      inline_keyboard: reply.choices.map((choice) => [
        {
          text: choice.id === reply.active ? `* ${choice.label}` : choice.label,
          callback_data: `select:${choice.id}`.slice(0, 64),
        },
      ]),
    };
  }

  async function sendReply(chatID, reply, thread) {
    if (!reply?.text) return;
    await api("sendMessage", {
      chat_id: chatID,
      text: String(reply.text).slice(0, 4000),
      ...(thread ? { message_thread_id: Number(thread) || undefined } : {}),
      ...(replyKeyboard(reply) ? { reply_markup: replyKeyboard(reply) } : {}),
    }).catch((cause) => log(`could not send the command reply: ${cause.message}`, "warn"));
  }

  // A tap on a /models button. Answered with answerCallbackQuery, which is what
  // stops Telegram showing a spinner on the button forever.
  async function handleCallback(query) {
    const data = String(query?.data ?? "");
    const chatID = String(query?.message?.chat?.id ?? "");
    // Every tap must be answered, including one this build does not understand:
    // Telegram shows a spinner on the button until answerCallbackQuery arrives,
    // and an unanswered tap looks like the bot is broken.
    if (!data.startsWith("select:") || !chatID) {
      await api("answerCallbackQuery", { callback_query_id: query.id }).catch(() => {});
      return;
    }
    const alias = data.slice("select:".length);
    let notice;
    try {
      await setSelectedBot(chatID, alias);
      notice = `This chat now talks to ${alias}.`;
    } catch (cause) {
      log(`could not store the selection: ${cause.message}`, "warn");
      notice = "I could not remember that choice, so this chat still talks to the previous bot.";
    }
    await api("answerCallbackQuery", { callback_query_id: query.id, text: notice }).catch(() => {});
    await api("editMessageText", {
      chat_id: chatID,
      message_id: query.message?.message_id,
      text: notice,
    }).catch((cause) => log(`could not update the message: ${cause.message}`, "warn"));
  }

  // One refresh timer per chat. A second message in the same chat must not start a
  // competing timer, and clearing must stop the one that is running.
  const typingTimers = new Map();

  async function sendTyping(chatID) {
    await api("sendChatAction", { chat_id: chatID, action: "typing" })
      .catch((cause) => log(`typing indicator failed for ${chatID}: ${cause.message}`, "debug"));
  }

  async function startTyping(chatID) {
    await sendTyping(chatID);
    if (typingTimers.has(chatID)) return;
    const timer = setInterval(() => {
      if (stopped || !typingTimers.has(chatID)) {
        clearInterval(timer);
        typingTimers.delete(chatID);
        return;
      }
      void sendTyping(chatID);
    }, TYPING_REFRESH_MS);
    // Never keep the host process alive just to show a typing indicator.
    timer.unref?.();
    typingTimers.set(chatID, timer);
  }

  async function stopTyping(chatID) {
    const timer = typingTimers.get(chatID);
    if (timer) clearInterval(timer);
    typingTimers.delete(chatID);
  }

  async function handleUpdate(update, me) {
    if (update.callback_query) {
      await handleCallback(update.callback_query);
      return;
    }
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

    // Commands are handled before anything is admitted as work.
    if (await handleSelect(text, chatID)) return;

    const command = parseCommand(text);
    const target = await selectedBot(chatID);

    await emit({
      version: "ingress.v1",
      // Telegram's update_id is unique and monotonic per bot, which makes it the
      // natural deduplication key: a redelivered update carries the same one.
      event_id: `tg:${update.update_id}`,
      // A command is an instruction to Sun, not text for a model. Sun decides what
      // it means; this adapter only recognises the shape and normalises the name.
      kind: command ? "command" : kind === "direct" ? "message" : "group_message",
      // The bot this chat selected with /models, if any. Empty lets Sun fall back
      // to the instance's own bot.
      ...(target ? { target } : {}),
      content: {
        title: chat.title ?? senderName,
        text: command ? command.name : text,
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
    }).then((ack) => {
      // Only a command carries a reply. Doing this after admission means the answer
      // to /stop reflects what Sun actually did, not what it was about to do.
      if (command && ack?.reply) return sendReply(chatID, ack.reply, thread);
      return undefined;
    });
  }

  // The commands this bot understands, published to Telegram so typing "/" shows
  // a menu instead of asking the user to remember them. Telegram keeps this
  // server-side, so it must be sent on every start: a fresh token has no menu,
  // and a menu that drifts from what the adapter actually parses is worse than
  // none. The list is fixed here because Sun owns the meaning of each command;
  // this only describes them.
  const COMMANDS = [
    { command: "new", description: "Start a new conversation" },
    { command: "stop", description: "Stop the current answer" },
    { command: "models", description: "Choose which bot answers here" },
  ];

  async function publishCommands() {
    try {
      await api("setMyCommands", { commands: COMMANDS });
    } catch (cause) {
      // A missing menu is a cosmetic loss; failing to start because Telegram
      // refused one would turn it into an outage.
      log(`could not publish the command menu: ${cause.message}`, "warn");
    }
  }

  async function poll() {
    const me = await identify().catch((cause) => {
      // Mention detection degrades to "answer everything" rather than dropping
      // every group message because getMe was unavailable.
      log(`cannot read the bot identity (${cause.message}); group messages will not be mention-filtered`, "warn");
      return { id: "", username: "", name: "the bot" };
    });

    await publishCommands();

    let backoff = IDLE_PAUSE_MS;
    while (!stopped) {
      let updates;
      try {
        activePoll = new AbortController();
        updates = await gated("getUpdates", {
          // A finite offset asks only for unseen updates. Zero means "whatever is
          // still queued", which on a first start with catch_up off should be
          // skipped by first draining the backlog.
          offset: offset || undefined,
          timeout: POLL_TIMEOUT_SECONDS,
          allowed_updates: ["message", "channel_post", "callback_query"],
        }, () => rawApi("getUpdates", {
          offset: offset || undefined,
          timeout: POLL_TIMEOUT_SECONDS,
          allowed_updates: ["message", "channel_post", "callback_query"],
        }, { signal: activePoll.signal }));
        activePoll = null;
        backoff = IDLE_PAUSE_MS;
      } catch (cause) {
        // A stop() aborted the poll on purpose, so this is a clean exit rather than
        // a failure to retry.
        if (stopped && (cause.name === "AbortError" || cause.name === "TimeoutError")) return;
        if (cause.fatal) {
          log(cause.message, "error");
          // A bad token is an operator problem, not a transient one. Stop rather
          // than hammering the API forever.
          stopped = true;
          return;
        }
        // A conflict means another poller briefly overlapped, which is what a
        // restart looks like from Telegram's side. It resolves on its own within a
        // second, so escalating the backoff punished the normal case: the bot went
        // deaf for up to a minute every time Sun restarted. Only a real failure --
        // a network error, a rate limit -- should grow the wait.
        const conflict = /Conflict/i.test(cause.message);
        const wait = Math.min(
          cause.retryAfter ? cause.retryAfter * 1000 : conflict ? IDLE_PAUSE_MS : backoff,
          MAX_BACKOFF_MS,
        );
        log(`getUpdates failed: ${cause.message}; retrying in ${Math.round(wait / 1000)}s`, "warn");
        await sleep(wait);
        if (!conflict) backoff = Math.min(backoff * 2, MAX_BACKOFF_MS);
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
      // A typing timer left running would keep calling the API after Sun believes
      // this instance is gone.
      for (const chatID of [...typingTimers.keys()]) await stopTyping(chatID);
      if (running) {
        // A long poll is open for up to POLL_TIMEOUT_SECONDS. Waiting only a
        // second or two leaves it open on Telegram's side, so the next start's
        // poller is refused with "Conflict: terminated by other getUpdates
        // request" until the old one finally times out.
        //
        // Aborting cancels it locally, but Telegram only notices when its own side
        // ends, which for an in-flight long poll means waiting out the timeout. So
        // the abort is paired with an explicit empty long poll: asking for updates
        // with offset=-1 and timeout=0 makes Telegram close the previous poll
        // immediately, and this process can then confirm the old one is gone before
        // start() opens another.
        activePoll?.abort();
        // Wait for the loop to actually finish, not for a fixed 2 seconds. The
        // in-flight request is bounded at POLL_TIMEOUT_SECONDS+15, so a 2s wait
        // returned while the old poll was still open on Telegram's side. The
        // caller then started a new poller, and the two answered each other with
        // "Conflict: terminated by other getUpdates request" every few seconds
        // until one of them happened to win. Aborting closes the socket, so the
        // loop settles quickly; the timeout is only a backstop.
        await Promise.race([running.catch(() => {}), sleep((POLL_TIMEOUT_SECONDS + 5) * 1000)]);
        await rawApi("getUpdates", { offset: -1, timeout: 0, limit: 1 }).catch(() => {});
      }
      running = null;
      activePoll = null;
    },

    // Shows the status of one piece of work. Best-effort in every direction: a
    // chat that blocked the bot, a message too old to react to, or a rate limit
    // must all be silent, because failing here says nothing about the work.
    async signal({ route, state }) {
      const chatID = String(route?.conversation ?? "").trim();
      if (!chatID) return;
      const messageID = Number(route?.reply_key ?? 0);

      if (state === "working") {
        // A receipt on the message itself: it survives the conversation scrolling
        // and costs one call. Telegram will not react to a message older than 24h,
        // and refuses a second reaction from the same bot, so this is best-effort.
        if (messageID > 0) {
          await api("setMessageReaction", {
            chat_id: chatID,
            message_id: messageID,
            reaction: [{ type: "emoji", emoji: RECEIPT_EMOJI }],
          }).catch((cause) => log(`could not react to ${messageID}: ${cause.message}`, "debug"));
        }
        await startTyping(chatID);
        return;
      }

      if (state === "done") {
        await stopTyping(chatID);
      }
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
