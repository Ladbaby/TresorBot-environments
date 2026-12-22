// Discord environment: a Discord message as an event, and the answer back.
//
// Four things in here are the parts worth copying into your own adapter:
//
// 1. The cursor is written AFTER a message is admitted, not before. Discord
//    replays from the last acknowledged sequence number when a session resumes,
//    and Sun deduplicates by event id, so an event that was admitted but whose
//    position was not yet stored is a cheap replay rather than a lost message.
//    The reverse order loses messages.
//
// 2. A bot turn can take minutes. The gateway socket keeps reading while Sun
//    works, and the handler never waits for the answer: it admits the event and
//    moves on, which is exactly the separation Sun's intake is built for.
//
// 3. reply_to carries a real conversation id. That is what lets the delivery pump
//    answer in the same channel, and what authorises the bot to speak there later.
//    A thread's id is its own channel id, so a thread message is answered in the
//    thread without a special case.
//
// 4. Sends are declared side_effect: "message". Sun gates them against the set of
//    conversations the instance may speak in; this file must not try to be the
//    authority, because an adapter is not trusted to police its own reach.
//
// Everything is in this one file on purpose: the host busts the module cache by
// hashing `environment.json` plus the entry module only, so a second file would
// keep running old code until Sun restarted after an edit.

const DEFAULT_API_BASE = "https://discord.com/api/v10";
const FALLBACK_GATEWAY = "wss://gateway.discord.gg";

// GuildMessages (512) | DirectMessages (4096) | MessageContent (32768).
// MessageContent is privileged: unless it is enabled in the Developer Portal,
// Discord closes the gateway with 4014 and `content` arrives as an empty string.
// No Guilds/members/presence intents: nothing here caches channels, and each
// privileged intent is another thing an operator has to switch on.
const INTENTS = 512 | 4096 | 32768;

const MESSAGE_LIMIT = 2000;
const RECEIPT_EMOJI = "\u{1F440}";
// Discord keeps a typing indicator alive for about ten seconds, so refreshing a
// little faster than that keeps it steady without pointless calls.
const TYPING_REFRESH_MS = 8000;
// Discord allows roughly five messages per five seconds in one channel. The real
// limit is enforced by Discord and honoured through 429s below; this is a floor
// that keeps a burst from tripping it in the first place.
const MIN_SEND_INTERVAL_MS = 1000;
// A rate-limit penalty longer than this is not worth holding a model turn behind:
// the call fails as retryable and Sun's delivery pump comes back later.
const MAX_GATE_WAIT_MS = 10000;
const REQUEST_TIMEOUT_MS = 15000;
const MAX_BACKOFF_MS = 30000;
const USER_AGENT = "DiscordBot (https://github.com/Ladbaby/TresorBot, 1.0)";

// Gateway close codes Discord documents as permanent. A bad token or a missing
// intent cannot fix itself, and reconnecting in a loop looks like abuse.
const FATAL_CLOSE_CODES = new Set([4004, 4010, 4011, 4012, 4013, 4014]);
// Codes after which the session is gone and a fresh IDENTIFY is required.
const NON_RESUMABLE_CLOSE_CODES = new Set([4003, 4005, 4007, 4009]);
// REST error codes that will never improve with a retry.
const PERMANENT_ERROR_CODES = new Set([10003, 50001, 50007, 50013, 50035]);

const SESSION_KEY = "session_id";
const RESUME_KEY = "resume_url";
const SEQ_KEY = "seq";

export default function createInput({ mode } = {}) {
  return { createInstance };
}

function createInstance(ctx) {
  const { log, emit, cursor } = ctx;
  let settings = { ...ctx.settings };

  let token = "";
  let apiBase = "";
  let allowedChannels = new Set();
  let allowedUsers = new Set();
  let requireMention = true;
  let catchUp = true;
  let maxMessageBytes = 8192;

  // Derived from the settings rather than read once, so an edit through the
  // dashboard takes effect where the adapter acts on it.
  function applySettings() {
    token = String(settings.bot_token ?? "").trim().replace(/^Bot\s+/i, "");
    apiBase = (String(settings.api_base ?? "").trim() || DEFAULT_API_BASE).replace(/\/+$/, "");
    allowedChannels = new Set(
      (Array.isArray(settings.allowed_channels) ? settings.allowed_channels : [])
        .map((value) => String(value).trim())
        .filter(Boolean),
    );
    allowedUsers = new Set(
      (Array.isArray(settings.allowed_users) ? settings.allowed_users : [])
        .map((value) => String(value).trim())
        .filter(Boolean),
    );
    requireMention = settings.require_mention !== false;
    catchUp = settings.catch_up !== false;
    maxMessageBytes = clampInt(settings.max_message_bytes, 1024, 32768, 8192);
  }
  applySettings();

  let stopped = false;

  // --- gateway state -------------------------------------------------------
  let ws = null;
  let gatewayURL = "";
  let seq = null;
  let sessionId = "";
  let resumeURL = "";
  let myUserId = "";
  let heartbeatTimer = null;
  let lastHeartbeatAck = true;
  let reconnectTimer = null;
  let reconnectAttempts = 0;
  // The sequence number last persisted as a cursor. Written monotonically so a
  // slow message handler cannot roll the resume point backwards.
  let storedSeq = -1;

  // --- outbound state ------------------------------------------------------
  // Every REST call runs through one queue. Discord's limits are per route and
  // per bucket, and a global 429 is a penalty on the whole token: a bot that
  // ignores one and keeps calling extends it for every channel.
  let outbound = Promise.resolve();
  let floodUntil = 0;
  const lastSendPerChannel = new Map();
  // One typing refresh timer per channel, cleared on stop.
  const typingTimers = new Map();
  // Inbound work is serialised so two messages from one channel reach Sun in the
  // order they were sent. emit() resolves on admission, not on the answer, so
  // this never waits for a model turn.
  let inbound = Promise.resolve();

  /** Chains one outbound call behind the queue. */
  function gated(run) {
    const task = outbound.then(async () => {
      const wait = floodUntil - Date.now();
      if (wait > MAX_GATE_WAIT_MS) {
        const error = new Error(`Discord asked to wait ${Math.ceil(wait / 1000)}s before the next send`);
        error.retryAfter = wait / 1000;
        throw error;
      }
      if (wait > 0) await sleep(wait);
      return run();
    });
    // The chain must not break on a rejection, or one failed send would stop
    // every later one from ever running.
    outbound = task.catch(() => {});
    return task;
  }

  /** Enforces a minimum gap between two messages in the same channel. */
  async function paceChannel(channelId) {
    const last = lastSendPerChannel.get(channelId) ?? 0;
    const now = Date.now();
    if (now - last < MIN_SEND_INTERVAL_MS) {
      await sleep(MIN_SEND_INTERVAL_MS - (now - last));
    }
    lastSendPerChannel.set(channelId, Date.now());
    // Keep the map from growing without bound across many channels.
    if (lastSendPerChannel.size > 1024) lastSendPerChannel.delete(lastSendPerChannel.keys().next().value);
  }

  /**
   * One REST call, through the queue.
   *
   * A 429 is recorded as a pause and thrown as a retryable error rather than
   * slept through: the delay belongs to whoever decides to come back (Sun's
   * delivery pump, or the model's next tool call), not to a held request.
   */
  async function request(method, path, { body, channelId } = {}) {
    if (!token) throw new Error("bot_token is not configured");
    return gated(async () => {
      if (channelId) await paceChannel(channelId);
      const response = await fetch(`${apiBase}${path}`, {
        method,
        headers: {
          authorization: `Bot ${token}`,
          "content-type": "application/json",
          "user-agent": USER_AGENT,
        },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      });
      const text = await response.text().catch(() => "");
      let payload = {};
      try {
        payload = text ? JSON.parse(text) : {};
      } catch {
        // A 429 or a Cloudflare page is not always JSON, and treating an
        // unparseable body as "no body" is better than failing on the parse.
        payload = {};
      }
      if (response.ok) return payload;

      const code = Number(payload?.code ?? 0);
      const description = String(payload?.message ?? `HTTP ${response.status}`);
      const error = new Error(`${method} ${path} failed: ${description}${code ? ` (code ${code})` : ""}`);
      error.status = response.status;
      error.discordCode = code;
      error.fatal = response.status === 401 || response.status === 403;
      error.permanent = error.fatal || PERMANENT_ERROR_CODES.has(code);
      error.retryAfter = retryAfterSeconds(response, payload);
      if (response.status === 429) {
        // Honour the penalty exactly: retrying even one second early extends it.
        const wait = (error.retryAfter || 1) * 1000;
        floodUntil = Math.max(floodUntil, Date.now() + wait);
        log(`rate limited: pausing sends for ${Math.ceil(wait / 1000)}s`, "warn");
      }
      throw error;
    });
  }

  // --- gateway -------------------------------------------------------------

  /** Appends the protocol parameters Discord expects on every gateway URL. */
  function gatewayEndpoint(base) {
    try {
      const url = new URL(base || FALLBACK_GATEWAY);
      if (!url.searchParams.has("v")) url.searchParams.set("v", "10");
      if (!url.searchParams.has("encoding")) url.searchParams.set("encoding", "json");
      return url.toString();
    } catch {
      return base || FALLBACK_GATEWAY;
    }
  }

  function send(payload) {
    if (!ws || ws.readyState !== 1) return false;
    try {
      ws.send(JSON.stringify(payload));
      return true;
    } catch (cause) {
      log(`could not write to the gateway: ${cause.message ?? cause}`, "warn");
      return false;
    }
  }

  function stopHeartbeat() {
    if (heartbeatTimer) clearTimeout(heartbeatTimer);
    heartbeatTimer = null;
  }

  function startHeartbeat(intervalMs) {
    stopHeartbeat();
    const interval = clampInt(intervalMs, 1000, 300000, 45000);
    const beat = () => {
      if (stopped || !ws) return;
      // No acknowledgement since the last beat means the socket is dead even
      // though it still looks open: reconnect rather than wait on it.
      if (!lastHeartbeatAck) {
        log("the gateway stopped acknowledging heartbeats; reconnecting", "warn");
        reconnect({ preferResume: true });
        return;
      }
      lastHeartbeatAck = false;
      send({ op: 1, d: seq });
      heartbeatTimer = setTimeout(beat, interval);
      heartbeatTimer.unref?.();
    };
    // The first beat is jittered, as Discord asks, so a fleet of bots does not
    // heartbeat in lockstep.
    heartbeatTimer = setTimeout(() => {
      lastHeartbeatAck = false;
      send({ op: 1, d: seq });
      heartbeatTimer = setTimeout(beat, interval);
      heartbeatTimer.unref?.();
    }, interval * Math.random());
    heartbeatTimer.unref?.();
  }

  function resetSession() {
    sessionId = "";
    resumeURL = "";
    seq = null;
    storedSeq = -1;
    // The stored session is dropped too, so a restart after an invalid session
    // does not try to resume something Discord has already discarded.
    cursor.set(SESSION_KEY, "").catch(() => {});
    cursor.set(RESUME_KEY, "").catch(() => {});
    cursor.set(SEQ_KEY, "").catch(() => {});
  }

  function identify() {
    send({
      op: 2,
      d: {
        token,
        intents: INTENTS,
        properties: { os: process.platform, browser: "tresorbot", device: "tresorbot" },
      },
    });
  }

  function resumeSession() {
    send({ op: 6, d: { token, session_id: sessionId, seq } });
  }

  function connect({ resume = false } = {}) {
    if (stopped) return;
    stopHeartbeat();
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectTimer = null;
    if (ws) {
      const previous = ws;
      ws = null;
      try {
        previous.close(1000, "reconnecting");
      } catch {
        // Already closing; the listener ignores it because ws no longer points at it.
      }
    }
    const resumeState = resume && sessionId && seq !== null;
    const socket = new WebSocket(gatewayEndpoint(resumeState ? resumeURL : gatewayURL));
    ws = socket;
    lastHeartbeatAck = true;
    socket.addEventListener("message", (event) => onGatewayMessage(socket, event.data));
    socket.addEventListener("close", (event) => onGatewayClose(socket, event.code));
    socket.addEventListener("error", (event) => {
      // A close event always follows an error; this only keeps the reason visible.
      if (socket === ws) log(`gateway socket error: ${event?.message ?? "connection error"}`, "debug");
    });
  }

  function reconnect({ preferResume, minDelayMs = 0 } = {}) {
    if (stopped) return;
    stopHeartbeat();
    if (ws) {
      const previous = ws;
      ws = null;
      try {
        previous.close(1000, "reconnecting");
      } catch {
        // Already closing.
      }
    }
    if (reconnectTimer) clearTimeout(reconnectTimer);
    reconnectAttempts++;
    const backoff = Math.min(MAX_BACKOFF_MS, 1000 * 2 ** Math.min(reconnectAttempts - 1, 5));
    const delay = Math.max(minDelayMs, backoff * (0.8 + Math.random() * 0.4));
    log(`reconnecting to the Discord gateway in ${Math.round(delay / 1000)}s`, "warn");
    reconnectTimer = setTimeout(
      () => connect({ resume: Boolean(preferResume) && Boolean(sessionId) && seq !== null }),
      delay,
    );
    reconnectTimer.unref?.();
  }

  function onGatewayClose(socket, code) {
    if (socket !== ws) return;
    ws = null;
    stopHeartbeat();
    if (stopped) return;
    if (FATAL_CLOSE_CODES.has(code)) {
      stopped = true;
      log(`Discord closed the gateway with ${code}: ${closeCodeReason(code)}`, "error");
      return;
    }
    if (NON_RESUMABLE_CLOSE_CODES.has(code)) {
      log(`Discord discarded the session (close ${code}); starting a fresh one`, "warn");
      resetSession();
      reconnect({ preferResume: false });
      return;
    }
    reconnect({ preferResume: true });
  }

  function onGatewayMessage(socket, raw) {
    if (socket !== ws) return;
    let payload;
    try {
      payload = JSON.parse(typeof raw === "string" ? raw : Buffer.from(raw).toString("utf8"));
    } catch {
      log("Discord sent a gateway frame that is not JSON", "warn");
      return;
    }
    if (typeof payload?.s === "number") seq = payload.s;

    switch (payload?.op) {
      case 10: {
        // HELLO: start beating, then IDENTIFY or RESUME.
        startHeartbeat(payload?.d?.heartbeat_interval);
        if (sessionId && seq !== null) resumeSession();
        else identify();
        return;
      }
      case 11:
        lastHeartbeatAck = true;
        return;
      case 1:
        // The server asked for an immediate heartbeat.
        lastHeartbeatAck = false;
        send({ op: 1, d: seq });
        return;
      case 7:
        log("Discord asked us to reconnect", "info");
        reconnect({ preferResume: true });
        return;
      case 9: {
        // INVALID_SESSION: `d` is a boolean saying whether the session can be
        // resumed, unlike every other opcode where `d` is an object.
        const resumable = payload.d === true;
        if (!resumable) resetSession();
        reconnect({ preferResume: resumable, minDelayMs: 1000 + Math.random() * 4000 });
        return;
      }
      case 0:
        dispatch(payload.t, payload.d, payload.s);
        return;
      default:
        return;
    }
  }

  function dispatch(type, data, position) {
    switch (type) {
      case "READY": {
        myUserId = String(data?.user?.id ?? myUserId);
        sessionId = String(data?.session_id ?? "");
        resumeURL = String(data?.resume_gateway_url ?? "");
        reconnectAttempts = 0;
        cursor.set(SESSION_KEY, sessionId).catch(() => {});
        cursor.set(RESUME_KEY, resumeURL).catch(() => {});
        log(`connected to Discord as ${data?.user?.username ?? myUserId}`, "info");
        return;
      }
      case "RESUMED":
        reconnectAttempts = 0;
        log("resumed the Discord session", "info");
        return;
      case "MESSAGE_CREATE":
        queueInbound(() => handleMessage(data), position);
        return;
      default:
        return;
    }
  }

  function queueInbound(task, position) {
    inbound = inbound
      .then(task)
      // The stored position is this message's own sequence number, not whatever
      // is newest on the socket: storing `seq` would skip a message that arrived
      // while this one was being admitted and had not been handled yet. Every
      // message advances it, including the ones this instance deliberately
      // ignores, so a resume does not replay them. Written after the work, never
      // before: a kill mid-message then replays it, and Sun deduplicates by event
      // id.
      .then(() => rememberPosition(position))
      .catch((cause) => log(`an inbound message failed: ${cause.message ?? cause}`, "error"));
  }

  async function rememberPosition(position) {
    if (typeof position !== "number" || position <= storedSeq) return;
    storedSeq = position;
    await cursor.set(SEQ_KEY, String(position)).catch(() => {});
  }

  // --- inbound -------------------------------------------------------------

  /** Decides whether a channel or its server is allowed to talk to this bot. */
  function channelAllowed(message) {
    if (allowedChannels.size === 0) return true;
    const channelId = String(message.channel_id ?? "");
    const guildId = String(message.guild_id ?? "");
    return allowedChannels.has(channelId) || (guildId !== "" && allowedChannels.has(guildId));
  }

  function userAllowed(author) {
    if (allowedUsers.size === 0) return true;
    return allowedUsers.has(String(author?.id ?? ""));
  }

  /** Decides whether a message in a server channel is addressed to this bot. */
  function mentionsUs(message) {
    if (!myUserId) {
      // Without the bot's own id there is nothing to compare against. Answering
      // everything degrades mention filtering rather than dropping every message.
      return true;
    }
    for (const user of message.mentions ?? []) {
      if (String(user?.id ?? "") === myUserId) return true;
    }
    const content = String(message.content ?? "");
    if (content.includes(`<@${myUserId}>`) || content.includes(`<@!${myUserId}>`)) return true;
    // @everyone in a channel the bot is in is a way of addressing it, and so is
    // replying to one of its messages without typing a mention.
    if (message.mention_everyone) return true;
    if (String(message.referenced_message?.author?.id ?? "") === myUserId) return true;
    return false;
  }

  /**
   * Extracts the text of a message, including a bounded note for anything that
   * is not text.
   *
   * Attachments are described rather than downloaded: a file URL needs a second
   * authenticated call, and a large video in the prompt is not worth the failure
   * modes. The bot can ask for a description if it cares.
   */
  function messageText(message) {
    let text = String(message.content ?? "");
    // Discord marks mentions as <@123>; put the readable name back so the model
    // sees who was addressed instead of an opaque number.
    const names = new Map();
    for (const user of message.mentions ?? []) {
      const name = user?.global_name || user?.username || "";
      if (name) names.set(String(user?.id ?? ""), String(name));
    }
    if (names.size > 0) {
      text = text.replace(/<@!?(\d+)>/g, (whole, id) => (names.has(id) ? `@${names.get(id)}` : whole));
    }
    const parts = [];
    if (text.trim()) parts.push(text.trim());
    for (const attachment of message.attachments ?? []) {
      parts.push(`[attachment: ${String(attachment?.filename ?? "file")}]`);
    }
    for (const embed of message.embeds ?? []) {
      const label = [embed?.title, embed?.url].filter(Boolean).join(" ");
      if (label) parts.push(`[embed: ${truncate(label, 200)}]`);
    }
    for (const sticker of message.sticker_items ?? []) {
      parts.push(`[sticker: ${String(sticker?.name ?? "sticker")}]`);
    }
    return truncate(parts.join("\n").trim(), maxMessageBytes);
  }

  function senderName(message) {
    const author = message.author ?? {};
    const member = message.member ?? {};
    return String(member.nick || author.global_name || author.username || author.id || "someone");
  }

  /**
   * Parses a text command.
   *
   * Commands are parsed here, not in Sun, because only the adapter knows how
   * this channel expresses them. Sun receives a normalised "command" event and
   * owns what the command means, so /stop behaves the same on every channel.
   */
  function parseCommand(text) {
    const trimmed = String(text ?? "").trim();
    if (!trimmed.startsWith("/")) return null;
    const word = trimmed.slice(1).split(/\s+/)[0].toLowerCase();
    switch (word) {
      case "new":
      case "stop":
      case "models":
        return { name: word };
      default:
        return null;
    }
  }

  // The bot a channel has selected, persisted per channel so a choice survives a
  // restart. The adapter owns the cursor store, so this is the natural home.
  const selectedBotKey = (channelId) => `bot:${channelId}`;

  async function selectedBot(channelId) {
    return String((await cursor.get(selectedBotKey(channelId)).catch(() => "")) ?? "").trim();
  }

  // Throws when the selection cannot be stored. Swallowing it made the bot
  // announce "now talking to X" while still answering as the previous bot.
  async function setSelectedBot(channelId, alias) {
    await cursor.set(selectedBotKey(channelId), String(alias ?? ""));
  }

  /** A command that names a bot switches this channel to it instead of being sent on. */
  async function handleSelect(text, channelId) {
    const match = /^\/select(?:@\S+)?\s+(\S+)/i.exec(String(text ?? "").trim());
    if (!match) return false;
    let notice;
    try {
      await setSelectedBot(channelId, match[1]);
      notice = `This channel now talks to ${match[1]}.`;
    } catch (cause) {
      log(`could not store the selection: ${cause.message}`, "warn");
      notice = "I could not remember that choice, so this channel still talks to the previous bot.";
    }
    await request("POST", `/channels/${channelId}/messages`, {
      channelId,
      body: { content: notice, allowed_mentions: { parse: [] } },
    }).catch((cause) => log(`could not confirm the selection: ${cause.message}`, "warn"));
    return true;
  }

  /** Renders Sun's answer to a command as a message. */
  function renderCommandReply(reply) {
    const lines = [];
    if (reply.text) lines.push(String(reply.text));
    for (const choice of reply.choices ?? []) {
      const label = String(choice.label ?? choice.id ?? "");
      if (!label) continue;
      lines.push(`${choice.id === reply.active ? "*" : "-"} ${label}`);
    }
    return lines.join("\n").trim();
  }

  async function handleMessage(message) {
    if (!message || typeof message !== "object") return;
    const author = message.author ?? {};
    // Never answer another bot, a webhook, or ourselves. Our own messages come
    // back over the gateway like any other, so the id check is not redundant.
    if (author.bot) return;
    if (message.webhook_id) return;
    if (!author.id) return;
    if (myUserId && String(author.id) === myUserId) return;
    // A slash-command invocation arrives as a message with no content; it is an
    // interaction, not something to answer.
    if (message.type === 20) return;

    const channelId = String(message.channel_id ?? "");
    if (!channelId) return;
    if (!channelAllowed(message)) {
      log(`ignoring a message from channel ${channelId}: not in allowed_channels`, "debug");
      return;
    }
    if (!userAllowed(author)) {
      log(`ignoring a message from user ${author.id}: not in allowed_users`, "debug");
      return;
    }
    const guildId = String(message.guild_id ?? "");
    const direct = guildId === "";
    if (!direct && requireMention && !mentionsUs(message)) return;

    const text = messageText(message);
    if (!text) return; // An empty message with nothing attached is not work.

    const sender = senderName(message);
    const url = direct ? "" : `https://discord.com/channels/${guildId}/${channelId}/${message.id}`;

    if (await handleSelect(String(message.content ?? "").trim(), channelId)) return;

    const command = parseCommand(text);
    const target = await selectedBot(channelId);

    try {
      const ack = await emit({
        version: "ingress.v1",
        // A Discord message id is a snowflake: unique and immutable, so a
        // replayed dispatch carries the same one and Sun recognises the duplicate.
        event_id: `discord:${message.id}`,
        // A command is an instruction to Sun, not text for a model. Sun decides
        // what it means; this adapter only recognises the shape.
        kind: command ? "command" : direct ? "message" : "group_message",
        // The bot this channel selected with /models, if any. Empty lets Sun
        // fall back to the instance's own bot.
        ...(target ? { target } : {}),
        content: {
          title: sender,
          text: command ? command.name : text,
        },
        origin: {
          source: "discord",
          sender,
          channel: direct ? "direct" : "group",
          // A thread's channel id is carried in conversation; whether this is a
          // thread is only visible from a channel fetch, and the hot path must
          // not spend a REST call to find out.
          thread: "",
          url,
        },
        reply_to: {
          channel: "discord",
          conversation: channelId,
          thread: "",
          // Discord needs the id of the message being answered to thread a reply.
          reply_key: String(message.id ?? ""),
        },
      });
      // Only a command carries a reply. Doing this after admission means the
      // answer reflects what Sun actually did, not what it was about to do.
      if (command && ack?.reply) {
        const body = renderCommandReply(ack.reply);
        if (body) {
          await request("POST", `/channels/${channelId}/messages`, {
            channelId,
            body: { content: truncate(body, MESSAGE_LIMIT), allowed_mentions: { parse: [] } },
          }).catch((cause) => log(`could not send the command reply: ${cause.message}`, "warn"));
        }
      }
    } catch (cause) {
      // Sun's refusal arrives as a protocol error, whose message carries the
      // reason. One refused event must not end the loop: a gateway dispatch is
      // not re-requested by the socket, so the message is logged and the position
      // still advances rather than being replayed forever.
      log(`event for message ${message.id} was refused: ${cause.message ?? cause}`, "error");
    }
  }

  // --- status signals ------------------------------------------------------

  async function startTyping(channelId) {
    await sendTyping(channelId);
    if (typingTimers.has(channelId)) return;
    const timer = setInterval(() => {
      if (stopped || !typingTimers.has(channelId)) {
        clearInterval(timer);
        typingTimers.delete(channelId);
        return;
      }
      void sendTyping(channelId);
    }, TYPING_REFRESH_MS);
    // Never keep the shared host process alive just to show a typing indicator.
    timer.unref?.();
    typingTimers.set(channelId, timer);
  }

  async function sendTyping(channelId) {
    await request("POST", `/channels/${channelId}/typing`).catch((cause) =>
      log(`typing indicator failed for ${channelId}: ${cause.message}`, "debug"),
    );
  }

  function stopTyping(channelId) {
    const timer = typingTimers.get(channelId);
    if (timer) clearInterval(timer);
    typingTimers.delete(channelId);
  }

  // --- message sending -----------------------------------------------------

  /**
   * Sends text of any length by splitting on paragraph boundaries.
   *
   * Discord caps a message at 2000 characters, and a bot that answers with a long
   * report should not have it silently vanish. Splitting is better than refusing:
   * the model has already decided the answer is worth sending.
   */
  async function sendLong(channelId, text, replyToMessageId) {
    const body = String(text ?? "").trim();
    if (!body) throw new Error("text is empty");
    const chunks = split(body, MESSAGE_LIMIT);
    const sent = [];
    for (const [index, chunk] of chunks.entries()) {
      const message = await request("POST", `/channels/${channelId}/messages`, {
        channelId,
        body: {
          content: chunk,
          // Nothing the model wrote can ping @everyone or a user: a mention is a
          // notification to a real person, and the model is not the authority on
          // who should be interrupted.
          allowed_mentions: { parse: [] },
          // Only the first chunk replies, so the thread does not fork.
          ...(index === 0 && replyToMessageId
            ? { message_reference: { message_id: String(replyToMessageId), fail_if_not_exists: false } }
            : {}),
        },
      });
      sent.push(String(message?.id ?? ""));
    }
    return { sent: sent.length, message_ids: sent };
  }

  // --- quoted emoji --------------------------------------------------------

  /** Turns a custom emoji token into the name:id form Discord's URL expects. */
  function normalizeEmoji(value) {
    const raw = String(value ?? "").trim();
    const custom = /^<a?:([A-Za-z0-9_]+):(\d+)>$/.exec(raw);
    if (custom) return `${custom[1]}:${custom[2]}`;
    return raw;
  }

  return {
    async start() {
      stopped = false;
      if (!token) throw new Error("bot_token is not configured");

      // Identifies the bot and validates the token in one call. Without the id,
      // a resumed session would not know which user to filter out or which
      // mentions count, and the token check gives the dashboard a readable
      // reason for an unhealthy instance.
      try {
        const me = await request("GET", "/users/@me");
        myUserId = String(me.id ?? myUserId);
      } catch (cause) {
        if (cause.fatal || cause.status === 401) {
          throw new Error(`Discord rejected the bot token: ${cause.message}`);
        }
        log(`could not read the bot identity (${cause.message}); the token may be wrong`, "warn");
      }

      try {
        const info = await request("GET", "/gateway/bot");
        gatewayURL = String(info.url ?? "");
      } catch (cause) {
        // A missing gateway URL is not fatal: the well-known one works, and a
        // DNS blip at boot must not leave the instance permanently unhealthy.
        log(`could not read the gateway URL (${cause.message}); using the default`, "warn");
      }

      if (catchUp) {
        // Resume where the last process left off. Without this, a restart opens a
        // fresh session and Discord does not replay what arrived while we were
        // gone, which is a silent gap in the conversation.
        sessionId = String((await cursor.get(SESSION_KEY).catch(() => "")) ?? "");
        resumeURL = String((await cursor.get(RESUME_KEY).catch(() => "")) ?? "");
        const stored = Number((await cursor.get(SEQ_KEY).catch(() => "")) ?? "");
        seq = Number.isFinite(stored) && stored > 0 ? stored : null;
        storedSeq = seq ?? -1;
      }

      connect({ resume: catchUp && Boolean(sessionId) && seq !== null });
    },

    // Optional. The host calls this instead of restarting when settings change,
    // and without it an edit left the old filters running while the dashboard
    // showed the new ones.
    //
    // The filters are re-read in place, so they take effect on the next message.
    // The token and the API base are connection identity: the running socket was
    // opened with the old one, so a change there reconnects rather than silently
    // keeping the previous credentials in use.
    async reconfigure(next) {
      const before = { token, apiBase };
      settings = { ...settings, ...(next ?? {}) };
      applySettings();
      log(`settings updated (${Object.keys(next ?? {}).length} keys)`);
      if (token !== before.token || apiBase !== before.apiBase) {
        if (!token) {
          log("bot_token is empty, so the current connection keeps running with the old one", "warn");
          return;
        }
        log("the token or API base changed; reconnecting", "info");
        // A fresh session is required: the stored session belongs to the old
        // credentials, and resuming it would be refused.
        resetSession();
        reconnectAttempts = 0;
        connect({ resume: false });
      }
    },

    async stop() {
      stopped = true;
      stopHeartbeat();
      if (reconnectTimer) clearTimeout(reconnectTimer);
      reconnectTimer = null;
      for (const channelId of [...typingTimers.keys()]) stopTyping(channelId);
      if (ws) {
        const closing = ws;
        ws = null;
        try {
          closing.close(1000, "stopping");
        } catch {
          // The socket was never open; nothing to close.
        }
      }
    },

    // Shows the status of one piece of work. Best-effort in every direction: a
    // channel the bot was removed from, a message too old to react to, or a rate
    // limit must all be silent, because failing here says nothing about the work.
    async signal({ route, state }) {
      const channelId = String(route?.conversation ?? "").trim();
      if (!channelId) return;
      const messageId = String(route?.reply_key ?? "").trim();

      if (state === "working") {
        // A receipt on the message itself: it survives the conversation scrolling
        // and costs one call.
        if (messageId) {
          await request(
            "PUT",
            `/channels/${channelId}/messages/${messageId}/reactions/${encodeURIComponent(RECEIPT_EMOJI)}/@me`,
          ).catch((cause) => log(`could not react to ${messageId}: ${cause.message}`, "debug"));
        }
        await startTyping(channelId);
        return;
      }

      if (state === "done") stopTyping(channelId);
    },

    async deliver({ delivery_key, route, outcome }) {
      const channelId = String(route?.conversation ?? "").trim();
      if (!channelId) {
        // Not retryable: no amount of waiting produces a channel.
        return { delivered: false, retryable: false, code: "no_conversation" };
      }
      const text = renderOutcome(outcome);
      if (!text) return { delivered: false, retryable: false, code: "empty_result" };
      try {
        const result = await sendLong(channelId, text, route?.reply_key);
        // Returning the upstream id lets an operator match a delivery row to a
        // message in the channel.
        return { delivered: true, message_id: String(result.message_ids[0] ?? "") };
      } catch (cause) {
        // 10003 unknown channel, 50001 missing access, 50007 cannot DM, 50013
        // missing permissions: none of these improves with retries, so reporting
        // them as permanent lets Sun record the fact instead of retrying to the
        // attempt limit, which would hide the real problem.
        const permanent = cause.permanent === true;
        return {
          delivered: false,
          retryable: !permanent,
          code: permanent ? "channel_unavailable" : cause.status === 429 ? "rate_limited" : "send_failed",
        };
      }
    },

    async listTools() {
      const base = { type: "object", additionalProperties: false };
      return [
        {
          name: "send",
          description:
            "Send a message to a Discord channel. The channel must have talked to you before, or an owner must have allowed it. Use reply_to_message_id when answering a specific message.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              channel_id: { type: "string", description: "Channel id. A thread's id is its own channel id." },
              text: { type: "string", maxLength: 2000, description: "Message body. Longer text is split." },
              reply_to_message_id: {
                type: "string",
                description: "Id of the message being answered, so the reply threads under it.",
              },
            },
            required: ["channel_id", "text"],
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
              channel_id: { type: "string", description: "Channel id." },
              message_id: { type: "string", description: "Id of the message to change." },
              text: { type: "string", maxLength: 2000, description: "New body." },
            },
            required: ["channel_id", "message_id", "text"],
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
              channel_id: { type: "string", description: "Channel id." },
              message_id: { type: "string", description: "Id of the message to react to." },
              emoji: {
                type: "string",
                maxLength: 64,
                description: "One emoji, unicode such as a thumbs up, or a custom one as <:name:id>.",
              },
            },
            required: ["channel_id", "message_id", "emoji"],
          },
        },
        {
          name: "typing",
          description:
            "Show a typing indicator, so a person knows work is happening. Lasts about ten seconds; call it again if the work is longer.",
          parameters: {
            ...base,
            properties: {
              channel_id: { type: "string", description: "Channel id." },
            },
            required: ["channel_id"],
          },
        },
        {
          name: "channel_info",
          description: "Look up a channel's name, type and parent, including a thread's parent channel.",
          parameters: {
            ...base,
            properties: {
              channel_id: { type: "string", description: "Channel id." },
            },
            required: ["channel_id"],
          },
        },
      ];
    },

    async callTool({ name, arguments: args = {} }) {
      const channelId = String(args?.channel_id ?? "").trim();
      if (!channelId) throw new Error("channel_id is required");
      switch (name) {
        case "send":
          return sendLong(channelId, String(args?.text ?? ""), args?.reply_to_message_id);
        case "edit": {
          const messageId = String(args?.message_id ?? "").trim();
          if (!messageId) throw new Error("message_id is required");
          const edited = await request("PATCH", `/channels/${channelId}/messages/${messageId}`, {
            channelId,
            body: {
              content: truncate(String(args?.text ?? ""), MESSAGE_LIMIT),
              allowed_mentions: { parse: [] },
            },
          });
          return { edited: String(edited?.id ?? messageId) };
        }
        case "react": {
          const messageId = String(args?.message_id ?? "").trim();
          const emoji = normalizeEmoji(args?.emoji);
          if (!messageId) throw new Error("message_id is required");
          if (!emoji) throw new Error("emoji is required");
          await request(
            "PUT",
            `/channels/${channelId}/messages/${messageId}/reactions/${encodeURIComponent(emoji)}/@me`,
          );
          return { reacted: true };
        }
        case "typing":
          await request("POST", `/channels/${channelId}/typing`);
          return { typing: true };
        case "channel_info": {
          const channel = await request("GET", `/channels/${channelId}`);
          return {
            id: String(channel?.id ?? ""),
            name: channel?.name ?? "",
            type: Number(channel?.type ?? 0),
            guild_id: String(channel?.guild_id ?? ""),
            parent_id: String(channel?.parent_id ?? ""),
          };
        }
        default:
          throw new Error(`unknown tool ${name}`);
      }
    },
  };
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

/** Reads how long Discord asked us to wait, preferring the body's exact value. */
function retryAfterSeconds(response, payload) {
  const fromBody = Number(payload?.retry_after);
  if (Number.isFinite(fromBody) && fromBody > 0) return fromBody;
  for (const header of ["retry-after", "x-ratelimit-reset-after"]) {
    const value = Number(response.headers.get(header));
    if (Number.isFinite(value) && value > 0) return value;
  }
  return 0;
}

/** A sentence a person can act on for the gateway close codes that stop us. */
function closeCodeReason(code) {
  switch (code) {
    case 4004:
      return "the bot token was rejected. Check bot_token.";
    case 4010:
      return "the gateway sharding configuration was refused.";
    case 4011:
      return "Discord requires this bot to be sharded.";
    case 4012:
      return "the gateway API version is not supported.";
    case 4013:
      return "the intents this adapter asked for are not valid.";
    case 4014:
      return "a privileged intent is not enabled. Turn on Message Content Intent on the Bot tab of the Discord Developer Portal, then restart this environment.";
    default:
      return "Discord closed the connection and reconnecting would not help.";
  }
}

function clampInt(value, min, max, fallback) {
  const number = Number(value);
  if (!Number.isFinite(number)) return fallback;
  return Math.min(Math.max(Math.trunc(number), min), max);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
