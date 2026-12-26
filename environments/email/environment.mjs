// Email environment: a mailbox over IMAP and SMTP.
//
// Four things in here are the parts worth copying into your own adapter:
//
// 1. The UID cursor is written AFTER Sun admits a message, not before. A message
//    that was admitted but whose UID was not yet stored is re-fetched on the next
//    poll; Sun deduplicates it by event id, so the effect is a cheap replay rather
//    than a lost email. The reverse order loses mail.
//
// 2. A poll only collects what is new and then releases the mailbox lock before
//    calling emit(). Admission can take a moment (a busy bot defers the event),
//    and a poll loop holding an IMAP connection open across that would stall the
//    connection it just used.
//
// 3. reply_to carries the sender's address as the conversation. That is what lets
//    the delivery pump email the answer back, and what authorises the bot to write
//    to that address later through the send/reply tools.
//
// 4. Sends are declared side_effect: "message". Sun gates them against the set of
//    addresses this instance may write to; this file must not try to be the
//    authority, because an adapter is not trusted to police its own reach.
//
// Sign-in is either an app password or an OAuth2 refresh token. OAuth2 is
// deliberately adapter-side: the exchange is the mail provider's, not Sun's, and
// a fresh access token is fetched per operation rather than persisted.

// The three packages this adapter needs are loaded on first use rather than at
// the top of the file. A catalogue scan imports every adapter, and Sun installs
// `requires` into the adapter directory only when the environment itself is
// installed; a static import would make an uninstalled environment report itself
// broken in the dashboard instead of "not installed yet".
let deps = null;

async function loadDeps() {
  if (deps) return deps;
  const missing = [];
  let imapflow = null;
  let mailparser = null;
  let nodemailer = null;
  for (const [name, load] of [
    ["imapflow", () => import("imapflow")],
    ["mailparser", () => import("mailparser")],
    ["nodemailer", () => import("nodemailer")],
  ]) {
    try {
      const module = await load();
      if (name === "imapflow") imapflow = module;
      else if (name === "mailparser") mailparser = module;
      else nodemailer = module;
    } catch {
      missing.push(name);
    }
  }
  if (missing.length) {
    throw new Error(
      `email: missing packages ${missing.join(", ")}. They are declared in "requires" and installed with the environment; reinstall it so they are present.`,
    );
  }
  deps = {
    ImapFlow: imapflow.ImapFlow ?? imapflow.default,
    simpleParser: mailparser.simpleParser ?? mailparser.default,
    nodemailer: nodemailer.default ?? nodemailer,
  };
  return deps;
}

// Cursor keys. Their meaning belongs to this adapter; Sun only stores them.
const CURSOR_LAST_UID = "last_uid";
const CURSOR_UID_VALIDITY = "uid_validity";

// At most this many messages are collected in one poll. A backlog larger than
// this is drained across subsequent polls, so one flood cannot hold a connection
// or a turn's worth of admissions open indefinitely.
const MAX_MESSAGES_PER_POLL = 20;
// How many times one message is offered to Sun before it is skipped. Sun's
// refusals arrive without their retryable flag, so a message that keeps failing
// has to be bounded here or it would block every later email forever.
const MAX_REFUSAL_ATTEMPTS = 3;
// On a first start with catch_up on, only the newest few existing messages are
// processed. A mailbox with years of history should not replay years of history.
const CATCH_UP_LIMIT = 10;
// A message's raw source is bounded before parsing: the envelope is small, the
// body is not, and a 50 MB attachment must not be fetched to read a sentence.
const MAX_SOURCE_BYTES = 512 * 1024;
// Timed connects and greetings, so a dead server fails the poll rather than
// hanging until the socket decides something.
const IMAP_CONNECT_TIMEOUT_MS = 15000;
const IMAP_GREETING_TIMEOUT_MS = 10000;
const IMAP_SOCKET_TIMEOUT_MS = 60000;
const SMTP_CONNECT_TIMEOUT_MS = 15000;
const SMTP_GREETING_TIMEOUT_MS = 10000;
const SMTP_SOCKET_TIMEOUT_MS = 60000;

export default function createInput({ mode } = {}) {
  // describe mode runs on every catalogue scan, so it only hands over the factory
  // and touches nothing else.
  if (mode === "describe") return { createInstance };
  return { createInstance };
}

function createInstance(ctx) {
  const { log, emit, cursor } = ctx;
  let settings = { ...ctx.settings };

  // ---- configuration, read once per settings change -------------------------

  let config = null;

  function compile() {
    const address = String(settings.address ?? "").trim();
    const imapHost = String(settings.imap_host ?? "").trim();
    const smtpHost = String(settings.smtp_host ?? "").trim();
    const username = String(settings.username ?? "").trim() || address;
    const authMode = String(settings.auth ?? "password").trim() || "password";
    const password = String(settings.password ?? "").trim();
    const clientId = String(settings.oauth_client_id ?? "").trim();
    const clientSecret = String(settings.oauth_client_secret ?? "").trim();
    const refreshToken = String(settings.oauth_refresh_token ?? "").trim();
    const tokenURL =
      String(settings.oauth_token_url ?? "").trim() || "https://oauth2.googleapis.com/token";
    const scope = String(settings.oauth_scope ?? "").trim();
    const mailbox = String(settings.mailbox ?? "INBOX").trim() || "INBOX";

    if (!address) throw new Error("email: address is required");
    if (!imapHost) throw new Error("email: imap_host is required");
    if (!smtpHost) throw new Error("email: smtp_host is required");
    if (!username) throw new Error("email: username or address is required");
    if (authMode !== "password" && authMode !== "oauth2") {
      throw new Error(`email: auth must be "password" or "oauth2", not ${JSON.stringify(authMode)}`);
    }
    if (authMode === "password" && !password) {
      throw new Error("email: password is required for password sign-in");
    }
    if (authMode === "oauth2" && (!clientId || !refreshToken)) {
      throw new Error("email: oauth_client_id and oauth_refresh_token are required for oauth2 sign-in");
    }

    config = {
      address,
      username,
      password,
      authMode,
      clientId,
      clientSecret,
      refreshToken,
      tokenURL,
      scope,
      mailbox,
      imapHost,
      imapPort: clampInt(settings.imap_port, 1, 65535, 993),
      imapSecure: settings.imap_secure !== false,
      smtpHost,
      smtpPort: clampInt(settings.smtp_port, 1, 65535, 465),
      smtpSecure: settings.smtp_secure !== false,
      allowedSenders: (Array.isArray(settings.allowed_senders) ? settings.allowed_senders : [])
        .map((value) => String(value).trim().toLowerCase())
        .filter(Boolean),
      wake: settings.wake !== false,
      catchUp: settings.catch_up !== false,
      pollMs: clampInt(settings.poll_seconds, 15, 3600, 60) * 1000,
      maxMessageBytes: clampInt(settings.max_message_bytes, 1024, 16384, 8192),
    };
    return config;
  }

  // ---- OAuth2 token cache ---------------------------------------------------

  let tokenCache = null; // { value, expiresAt }

  async function accessToken() {
    // Reuse a token until a minute before it expires; an exchange is a network
    // round trip that a 15-minute token should only pay for rarely.
    if (tokenCache && tokenCache.expiresAt - 60000 > Date.now()) return tokenCache.value;
    const form = new URLSearchParams({
      grant_type: "refresh_token",
      client_id: config.clientId,
      refresh_token: config.refreshToken,
    });
    if (config.clientSecret) form.set("client_secret", config.clientSecret);
    if (config.scope) form.set("scope", config.scope);
    const response = await fetch(config.tokenURL, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body: form,
      signal: AbortSignal.timeout(15000),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || !payload.access_token) {
      const detail = payload.error_description || payload.error || `HTTP ${response.status}`;
      throw new Error(`OAuth2 token request failed: ${detail}`);
    }
    const lifetimeSeconds = Number(payload.expires_in) || 3600;
    tokenCache = {
      value: String(payload.access_token),
      expiresAt: Date.now() + lifetimeSeconds * 1000,
    };
    return tokenCache.value;
  }

  async function imapCredentials() {
    if (config.authMode === "oauth2") {
      return { user: config.username, accessToken: await accessToken() };
    }
    return { user: config.username, pass: config.password };
  }

  /**
   * Connects, runs fn on the connected client, and always closes the socket.
   *
   * Every operation opens its own connection. A mailbox is touched a few times a
   * minute at most, and a shared connection would have to be re-established
   * anyway whenever a poll, a tool call and a send overlapped.
   */
  async function imapSession(fn) {
    const { ImapFlow } = await loadDeps();
    const credentials = await imapCredentials();
    const client = new ImapFlow({
      host: config.imapHost,
      port: config.imapPort,
      secure: config.imapSecure,
      auth: credentials,
      logger: false,
      connectionTimeout: IMAP_CONNECT_TIMEOUT_MS,
      greetingTimeout: IMAP_GREETING_TIMEOUT_MS,
      socketTimeout: IMAP_SOCKET_TIMEOUT_MS,
      // This adapter polls explicitly; background IDLE would hold a connection
      // open between polls for no benefit and complicate clean shutdown.
      disableAutoIdle: true,
    });
    activeClient = client;
    try {
      await client.connect();
      return await fn(client);
    } finally {
      if (activeClient === client) activeClient = null;
      try {
        client.close();
      } catch {
        // Closing an already-dead socket is expected after a failed connect.
      }
    }
  }

  // ---- message parsing ------------------------------------------------------

  /**
   * Turns a parsed message plus its IMAP locator into the small shape both the
   * event and the read tool need. Everything returned here is bounded.
   */
  function describeMessage(parsed, envelope, { uid, mailbox, internalDate }) {
    const firstAddress = (value) => {
      if (!Array.isArray(value) || value.length === 0) return { name: "", address: "" };
      return { name: String(value[0].name ?? "").trim(), address: String(value[0].address ?? "").trim() };
    };

    // mailparser exposes an address header as {value: [...]}; the IMAP envelope
    // gives a plain array. Either may be missing when a message is malformed.
    const from = firstAddress(parsed?.from?.value ?? parsed?.from);
    const envelopeFrom = firstAddress(envelope?.from);
    const fromName = from.name || envelopeFrom.name;
    const fromAddress = (from.address || envelopeFrom.address || "").toLowerCase();

    const subject = String(parsed?.subject ?? envelope?.subject ?? "").replace(/[\r\n]+/g, " ").trim();
    const messageId = normalizeMessageId(parsed?.messageId ?? envelope?.messageId ?? "");
    const date = parsed?.date ?? envelope?.date ?? internalDate ?? null;

    const body = String(parsed?.text ?? "").replace(/\r\n/g, "\n").replace(/\n{3,}/g, "\n\n").trim();

    const attachments = [];
    for (const attachment of parsed?.attachments ?? []) {
      if (attachments.length >= 32) break;
      const name = String(attachment?.filename ?? "attachment").slice(0, 200);
      attachments.push({
        name,
        description: `${String(attachment?.contentType ?? "application/octet-stream")}, ${formatBytes(attachment?.size ?? 0)}`,
        media_type: String(attachment?.contentType ?? "").slice(0, 200),
      });
    }

    return { fromName, fromAddress, subject, messageId, date, body, attachments, uid, mailbox };
  }

  function attachmentLine(attachments) {
    if (!attachments.length) return "";
    const names = attachments.map((attachment) => attachment.name).join(", ");
    return `Attachments: ${names}`;
  }

  function rendersEventText(message, maxBytes) {
    const trail = [
      `Mailbox: ${message.mailbox}`,
      `UID: ${message.uid}`,
      message.messageId ? `Message-ID: ${message.messageId}` : "",
      attachmentLine(message.attachments),
    ]
      .filter(Boolean)
      .join(" · ");
    // Leave room for the trail and the renderer's own provenance block.
    const bodyBudget = Math.max(512, maxBytes - 512);
    const body = truncateBytes(message.body, bodyBudget);
    return `${body ? `${body}\n\n` : ""}[${trail}]`;
  }

  function displaySender(fromName, fromAddress) {
    if (!fromAddress) return fromName || "unknown sender";
    return fromName ? `${fromName} <${fromAddress}>` : fromAddress;
  }

  // ---- inbound polling ------------------------------------------------------

  let stopped = false;
  let pollTimer = null;
  // Resolves the wait between polls early, so stop() finishes at once instead of
  // waiting out the full interval.
  let wakePause = null;
  let pollRunning = null;
  let activeClient = null;
  // Refusal counters, keyed by event id. In memory on purpose: a restart earns a
  // fresh set of attempts, and nothing here needs to outlive the process.
  const refusalAttempts = new Map();

  function senderAllowed(fromAddress) {
    if (!config.allowedSenders.length) return true;
    const address = fromAddress.toLowerCase();
    const domain = address.includes("@") ? address.slice(address.indexOf("@")) : "";
    return config.allowedSenders.some((entry) =>
      entry.startsWith("@") ? entry === domain : entry === address,
    );
  }

  /** Fetches one message's envelope and raw source, bounded by MAX_SOURCE_BYTES. */
  async function fetchMessage(client, uid) {
    const fetched = await client.fetchOne(
      String(uid),
      {
        uid: true,
        envelope: true,
        flags: true,
        internalDate: true,
        source: { maxLength: MAX_SOURCE_BYTES },
      },
      { uid: true },
    );
    if (!fetched) return null;
    return parseFetched(fetched, uid);
  }

  /** Parses one fetched message, tolerating a body the parser cannot read. */
  async function parseFetched(fetched, uid, mailbox = config.mailbox) {
    const { simpleParser } = await loadDeps();
    let parsed = null;
    try {
      parsed = await simpleParser(fetched.source ?? Buffer.alloc(0), {
        skipTextLinks: true,
        // A giant HTML part is not converted; the text part then falls back to an
        // empty body rather than burning memory on a newsletter.
        maxHtmlLengthToParse: 200_000,
        maxChildNodes: 100,
      });
    } catch (cause) {
      log(`could not parse message uid ${uid}: ${cause.message}`, "warn");
    }
    return describeMessage(parsed, fetched.envelope, {
      uid: Number(fetched.uid ?? uid),
      mailbox,
      internalDate: fetched.internalDate,
    });
  }

  /**
   * One poll: connect, read what is new, disconnect, then admit.
   *
   * The cursor is persisted per message only after Sun's answer, which is what
   * makes a crash or a refused batch replay safely.
   */
  async function pollOnce() {
    let pending = [];
    let uidValidity = "0";

    await imapSession(async (client) => {
      const lock = await client.getMailboxLock(config.mailbox, { readOnly: true });
      try {
        const mailbox = client.mailbox;
        if (!mailbox) throw new Error(`mailbox ${config.mailbox} could not be opened`);
        uidValidity = String(mailbox.uidValidity ?? "0");
        const uidNext = Number(mailbox.uidNext ?? 1);

        let lastUid = Number(await cursor.get(CURSOR_LAST_UID)) || 0;
        const storedValidity = await cursor.get(CURSOR_UID_VALIDITY);

        if (storedValidity !== uidValidity) {
          // Either the first run or a server-side reset (UIDVALIDITY changed, so
          // every UID we stored now denotes a different message).
          if (storedValidity) {
            log(`mailbox ${config.mailbox} changed UIDVALIDITY (${storedValidity} → ${uidValidity}); resetting position`);
          }
          if (config.catchUp) {
            lastUid = Math.max(0, uidNext - 1 - CATCH_UP_LIMIT);
          } else {
            // Skip everything already present: only mail arriving from now on is work.
            lastUid = uidNext - 1;
          }
          await cursor.set(CURSOR_UID_VALIDITY, uidValidity);
          await cursor.set(CURSOR_LAST_UID, String(lastUid));
        }

        const found = await client.search({ uid: `${lastUid + 1}:*` }, { uid: true });
        // IMAP answers a range whose lower bound is above the newest UID by
        // including the newest message anyway, so filter to strictly new UIDs.
        let uids = (Array.isArray(found) ? found : [])
          .map((value) => Number(value))
          .filter((value) => Number.isFinite(value) && value > lastUid)
          .sort((a, b) => a - b);
        if (uids.length > MAX_MESSAGES_PER_POLL) {
          log(
            `${uids.length} new messages in ${config.mailbox}; handling the oldest ${MAX_MESSAGES_PER_POLL} now and the rest on later polls`,
          );
          uids = uids.slice(0, MAX_MESSAGES_PER_POLL);
        }

        for (const uid of uids) {
          try {
            const message = await fetchMessage(client, uid);
            pending.push({ uid, message });
          } catch (cause) {
            // The connection is gone: stop this poll without recording anything,
            // so the same UIDs are read again on the next attempt. Treating a
            // dropped connection like an unreadable message would skip mail.
            if (isConnectionFailure(cause)) throw cause;
            // One unreadable message must not wedge the mailbox forever: record
            // the UID as seen and log it, so the next message still gets through.
            log(`message uid ${uid} could not be fetched: ${cause.message ?? cause}`, "error");
            pending.push({ uid, message: null });
          }
        }
      } finally {
        lock.release();
      }
    });

    if (!pending.length) return;

    for (const { uid, message } of pending) {
      if (!message) {
        await cursor.set(CURSOR_LAST_UID, String(uid)).catch(() => {});
        continue;
      }
      if (!message.fromAddress) {
        log(`skipping uid ${uid}: it has no From address to reply to`);
        await cursor.set(CURSOR_LAST_UID, String(uid)).catch(() => {});
        continue;
      }
      if (!senderAllowed(message.fromAddress)) {
        log(`not waking for uid ${uid}: sender ${message.fromAddress} is not in allowed_senders`);
        await cursor.set(CURSOR_LAST_UID, String(uid)).catch(() => {});
        continue;
      }

      const eventID = `mail:${message.mailbox}:${uidValidity}:${message.uid}`;
      const attemptKey = eventID;
      const event = {
        version: "ingress.v1",
        // UIDVALIDITY plus UID is the message's stable identity on this server. A
        // replay after a crash carries the same pair, so Sun deduplicates it
        // instead of admitting the email twice; a server-side UID reset changes
        // the pair, so a reused UID is not mistaken for an email already handled.
        event_id: eventID,
        kind: "email",
        ...(isValidDate(message.date) ? { occurred_at: new Date(message.date).toISOString() } : {}),
        content: {
          title: message.subject || "(no subject)",
          text: rendersEventText(message, config.maxMessageBytes),
          ...(message.attachments.length ? { attachments: message.attachments } : {}),
        },
        origin: {
          source: "email",
          sender: displaySender(message.fromName, message.fromAddress),
          channel: "email",
          thread: message.subject,
        },
        reply_to: {
          channel: "email",
          conversation: message.fromAddress,
          thread: message.subject,
          reply_key: message.messageId,
        },
      };

      let ack = null;
      let failure = null;
      try {
        ack = await emit(event);
      } catch (cause) {
        failure = cause;
      }
      if (failure) {
        // Sun encodes both verdicts as an RPC error, so the retryable flag does not
        // arrive here; only the reason code does. Deferred and permanently refused
        // look the same from this side, and the two mistakes are not equal: moving
        // past a merely deferred email loses it, while re-offering a refused one
        // costs one ledger lookup that answers "already rejected" and lets this
        // loop move on. So nothing is skipped on the first refusal.
        const reason = describeRefusal(failure);
        const attempts = refusalCount(attemptKey) + 1;
        noteRefusal(attemptKey);
        if (attempts < MAX_REFUSAL_ATTEMPTS) {
          log(`event for uid ${uid} was not admitted (${reason}); it will be offered again on the next check`);
          return; // Leave the cursor where it is and stop this batch.
        }
        // Nothing Sun can answer has satisfied this message after several tries, so
        // it is skipped rather than allowed to block every later email.
        log(`uid ${uid} was refused ${attempts} times (${reason}); skipping it so the mailbox can move on`, "error");
        forgetRefusal(attemptKey);
      } else if (ack && ack.accepted === false) {
        // A rejection delivered as an answer rather than an error does carry the
        // flag, so it is acted on precisely.
        if (ack.retryable) {
          log(`event for uid ${uid} deferred (${ack.reason || "retryable"}); leaving it for the next check`);
          return;
        }
        log(`uid ${uid} was refused permanently (${ack.reason || "rejected"}); moving past it`);
      }
      forgetRefusal(attemptKey);
      await cursor.set(CURSOR_LAST_UID, String(uid)).catch(() => {});
    }
  }

  // Sun's verdicts arrive as RPC errors without the retryable flag, so a message
  // that keeps being refused is tracked here. The counters live in memory: a
  // restart gets a fresh set of attempts, which is desirable rather than a leak.
  function refusalCount(key) {
    return refusalAttempts.get(key) ?? 0;
  }

  function noteRefusal(key) {
    refusalAttempts.set(key, refusalCount(key) + 1);
  }

  function forgetRefusal(key) {
    refusalAttempts.delete(key);
  }

  function describeRefusal(cause) {
    const reason = String(cause?.reason ?? "").trim();
    const message = String(cause?.message ?? cause).trim();
    return reason ? `${reason}: ${message}` : message;
  }

  async function pollLoop() {
    let backoff = 0;
    while (!stopped) {
      try {
        await pollOnce();
        backoff = 0;
      } catch (cause) {
        if (stopped) return;
        backoff = backoff ? Math.min(backoff * 2, 5 * 60 * 1000) : Math.min(config.pollMs * 2, 60_000);
        log(`checking ${config.mailbox} failed: ${cause.message ?? cause}; retrying in ${Math.round(backoff / 1000)}s`, "warn");
      }
      if (stopped) return;
      await pause(backoff || config.pollMs);
    }
  }

  /** Waits ms, or until stop() asks the loop to finish. */
  function pause(ms) {
    return new Promise((resolve) => {
      wakePause = resolve;
      pollTimer = setTimeout(() => {
        pollTimer = null;
        wakePause = null;
        resolve();
      }, ms);
      // Never keep the host process alive just to wait for the next poll.
      pollTimer.unref?.();
    });
  }

  // ---- outbound mail --------------------------------------------------------

  async function sendMail({ to, cc, bcc, subject, text, inReplyTo, references }) {
    const { nodemailer } = await loadDeps();
    const credentials = await imapCredentials();
    const auth =
      config.authMode === "oauth2"
        ? { type: "OAuth2", user: config.username, accessToken: credentials.accessToken }
        : { user: config.username, pass: credentials.pass };
    const transport = nodemailer.createTransport({
      host: config.smtpHost,
      port: config.smtpPort,
      secure: config.smtpSecure,
      auth,
      connectionTimeout: SMTP_CONNECT_TIMEOUT_MS,
      greetingTimeout: SMTP_GREETING_TIMEOUT_MS,
      socketTimeout: SMTP_SOCKET_TIMEOUT_MS,
    });
    try {
      const info = await transport.sendMail({
        from: config.address,
        to,
        ...(cc ? { cc } : {}),
        ...(bcc ? { bcc } : {}),
        subject,
        text,
        ...(inReplyTo ? { inReplyTo } : {}),
        ...(references ? { references } : {}),
      });
      return info;
    } finally {
      transport.close?.();
    }
  }

  /** True for responses a retry cannot improve: bad recipient, bad credentials. */
  function isPermanentSmtpFailure(cause) {
    const code = Number(cause?.responseCode ?? 0);
    if (code >= 500 && code < 600) return true;
    return /invalid login|authentication (failed|unsuccessful)|EAUTH/i.test(String(cause?.message ?? ""));
  }

  /** Renders what became of a task as the text a person reads in an email. */
  function renderOutcome(outcome) {
    const state = String(outcome?.state ?? "");
    const text = String(outcome?.text ?? "").trim();
    if (state === "completed") return text;
    if (state === "needs_attention" || outcome?.uncertain) {
      return text
        ? `${text}\n\n[This may not have finished. Check before relying on it.]`
        : "I could not finish that, and it may have been partly done.";
    }
    const reasons = {
      agent_error: "Something went wrong while working on that.",
      timeout: "That took too long, so it was stopped.",
      cancelled: "That was cancelled.",
      rejected: "That was refused.",
    };
    return reasons[String(outcome?.code ?? "")] ?? "That could not be completed.";
  }

  // ---- lifecycle ------------------------------------------------------------

  return {
    async start() {
      stopped = false;
      compile();
      if (!config.wake) {
        log("new-mail polling is off; tools are available and nothing will wake the bot");
        return;
      }
      // Resolve a token (if OAuth2) and prove the mailbox opens before declaring
      // the instance healthy: a wrong password should show on the dashboard now,
      // not as a poll loop failing in the logs later.
      await imapSession(async (client) => {
        const lock = await client.getMailboxLock(config.mailbox, { readOnly: true });
        lock.release();
      });
      log(`watching ${config.mailbox} on ${config.imapHost} every ${Math.round(config.pollMs / 1000)}s`);
      pollRunning = pollLoop().catch((cause) => log(`poll loop stopped: ${cause.message ?? cause}`, "error"));
    },

    async reconfigure(next) {
      const previous = config;
      settings = { ...settings, ...(next ?? {}) };
      compile();
      if (!previous || previous.mailbox !== config.mailbox || previous.pollMs !== config.pollMs || previous.wake !== config.wake) {
        // Those three shape the poll loop, so restart it under the new settings.
        await this.stop();
        await this.start();
        return;
      }
      log("email settings updated");
    },

    async stop() {
      stopped = true;
      if (pollTimer) {
        clearTimeout(pollTimer);
        pollTimer = null;
      }
      // Release the wait between polls so the loop finishes now rather than after
      // the full interval.
      if (wakePause) {
        const wake = wakePause;
        wakePause = null;
        wake();
      }
      // An in-flight connection is closed so its connect or fetch settles instead
      // of lingering past shutdown.
      if (activeClient) {
        try {
          activeClient.close();
        } catch {
          // The socket may already be gone.
        }
        activeClient = null;
      }
      if (pollRunning) {
        await Promise.race([pollRunning.catch(() => {}), sleep(2000)]);
      }
      pollRunning = null;
    },

    async deliver({ delivery_key, route, outcome }) {
      const to = String(route?.conversation ?? "").trim();
      if (!to) {
        // Not retryable: no amount of waiting produces a recipient.
        return { delivered: false, retryable: false, code: "no_conversation" };
      }
      const text = renderOutcome(outcome);
      if (!text) return { delivered: false, retryable: false, code: "empty_result" };
      const messageId = String(route?.reply_key ?? "").trim();
      const originalSubject = String(route?.thread ?? "").replace(/[\r\n]+/g, " ").trim();
      const subject = ensureReplySubject(originalSubject);
      try {
        const info = await sendMail({
          to,
          subject,
          text,
          inReplyTo: messageId || undefined,
          references: messageId || undefined,
        });
        log(`delivered ${delivery_key} to ${to}`);
        return { delivered: true, message_id: String(info?.messageId ?? "") };
      } catch (cause) {
        return {
          delivered: false,
          retryable: !isPermanentSmtpFailure(cause),
          code: isPermanentSmtpFailure(cause) ? "send_rejected" : "send_failed",
        };
      }
    },

    async listTools() {
      const base = { type: "object", additionalProperties: false };
      return [
        {
          name: "search",
          description:
            "Search this mailbox. Each result has a uid for reading the full message and an address for replying to its sender. Use it before claiming an email is not there.",
          parameters: {
            ...base,
            properties: {
              query: { type: "string", maxLength: 200, description: "Words to look for in the headers or body." },
              from: { type: "string", maxLength: 200, description: "Only messages from this sender name or address." },
              subject: { type: "string", maxLength: 200, description: "Only messages whose subject contains this text." },
              since_days: { type: "integer", description: "Only messages received in the last this many days." },
              unread_only: { type: "boolean", description: "Only messages that are still unread." },
              mailbox: { type: "string", maxLength: 200, description: "Folder to search. Defaults to the configured one." },
              limit: { type: "integer", description: "Maximum messages to list, 1 to 20. Defaults to 10." },
            },
          },
        },
        {
          name: "read",
          description:
            "Read one message in full by its UID from a search result or an incoming mail. Returns sender, address, subject, date, plain-text body and attachment names.",
          parameters: {
            ...base,
            properties: {
              uid: { type: "integer", description: "Mailbox UID of the message." },
              mailbox: { type: "string", maxLength: 200, description: "Folder holding the message. Defaults to the configured one." },
            },
            required: ["uid"],
          },
        },
        {
          name: "send",
          description:
            "Email someone. Only addresses already allowed for this mailbox can be reached; an address this mailbox has never heard from must first be allowed by the owner in the dashboard. Use reply to answer an email that is already in the mailbox.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              to: { type: "string", maxLength: 500, description: "Bare recipient address, for example alice@example.com. No display name." },
              subject: { type: "string", maxLength: 500, description: "Message subject." },
              text: { type: "string", maxLength: 20000, description: "Plain-text body." },
              cc: { type: "string", maxLength: 500, description: "Optional CC address." },
            },
            required: ["to", "subject", "text"],
          },
        },
        {
          name: "reply",
          description:
            "Reply to an email, keeping it in the same conversation. Pass the sender's bare address as to and the original Message-ID as message_id so the reply threads under it.",
          side_effect: "message",
          parameters: {
            ...base,
            properties: {
              to: { type: "string", maxLength: 500, description: "Bare address of the person being answered, as shown in the sender's address field." },
              subject: { type: "string", maxLength: 500, description: "Subject of the message being answered. A Re: prefix is added when missing." },
              text: { type: "string", maxLength: 20000, description: "Plain-text body." },
              message_id: { type: "string", maxLength: 500, description: "Message-ID of the message being answered, for threading." },
              cc: { type: "string", maxLength: 500, description: "Optional CC address." },
            },
            required: ["to", "subject", "text", "message_id"],
          },
        },
      ];
    },

    async callTool({ name, arguments: args = {} }) {
      switch (name) {
        case "search":
          return toolSearch(args);
        case "read":
          return toolRead(args);
        case "send":
          return toolSend(args);
        case "reply":
          return toolReply(args);
        default:
          throw new Error(`unknown tool ${name}`);
      }
    },
  };

  // ---- tool implementations -------------------------------------------------

  async function toolSearch(args) {
    const mailbox = String(args?.mailbox ?? "").trim() || config.mailbox;
    const limit = clampInt(args?.limit, 1, 20, 10);
    const query = {};
    if (String(args?.query ?? "").trim()) query.text = String(args.query).trim();
    if (String(args?.from ?? "").trim()) query.from = String(args.from).trim();
    if (String(args?.subject ?? "").trim()) query.subject = String(args.subject).trim();
    if (args?.unread_only === true) query.seen = false;
    const sinceDays = Number(args?.since_days);
    if (Number.isFinite(sinceDays) && sinceDays > 0) {
      query.since = new Date(Date.now() - sinceDays * 24 * 60 * 60 * 1000);
    }
    if (!Object.keys(query).length) query.all = true;

    return imapSession(async (client) => {
      const lock = await client.getMailboxLock(mailbox, { readOnly: true });
      try {
        const found = await client.search(query, { uid: true });
        const uids = (Array.isArray(found) ? found : [])
          .map((value) => Number(value))
          .filter((value) => Number.isFinite(value));
        if (!uids.length) return { mailbox, messages: [] };
        // Newest first: the messages a person means by "check my mail" are the
        // recent ones, not the oldest in the folder.
        const selected = uids.sort((a, b) => b - a).slice(0, limit).sort((a, b) => a - b);
        const rows = await client.fetchAll(
          selected.join(","),
          { uid: true, envelope: true, flags: true, size: true, internalDate: true },
          { uid: true },
        );
        const messages = (rows ?? [])
          .map((row) => {
            const address = String(row.envelope?.from?.[0]?.address ?? "").toLowerCase();
            return {
              uid: Number(row.uid),
              // `from` is for reading and `address` is the exact string a reply
              // must be addressed to: the outbound gate matches this mailbox's
              // conversation by that value, so the bot needs it on its own.
              from: displaySender(row.envelope?.from?.[0]?.name ?? "", address),
              address,
              subject: String(row.envelope?.subject ?? "").replace(/[\r\n]+/g, " ").slice(0, 200),
              date: isoDate(row.internalDate ?? row.envelope?.date),
              unread: row.flags ? !row.flags.has("\\Seen") : undefined,
              size: Number(row.size ?? 0),
            };
          })
          .sort((a, b) => b.uid - a.uid);
        return { mailbox, messages };
      } finally {
        lock.release();
      }
    });
  }

  async function toolRead(args) {
    const uid = Number(args?.uid);
    if (!Number.isFinite(uid) || uid <= 0) throw new Error("uid must be a positive message UID");
    const mailbox = String(args?.mailbox ?? "").trim() || config.mailbox;

    return imapSession(async (client) => {
      const lock = await client.getMailboxLock(mailbox, { readOnly: true });
      try {
        const fetched = await client.fetchOne(
          String(uid),
          {
            uid: true,
            envelope: true,
            flags: true,
            internalDate: true,
            source: { maxLength: MAX_SOURCE_BYTES },
          },
          { uid: true },
        );
        if (!fetched) throw new Error(`no message with uid ${uid} in ${mailbox}`);
        const message = await parseFetched(fetched, uid, mailbox);
        return {
          uid: message.uid,
          mailbox,
          from: displaySender(message.fromName, message.fromAddress),
          address: message.fromAddress,
          subject: message.subject,
          message_id: message.messageId,
          date: isoDate(message.date),
          text: truncateBytes(message.body, config.maxMessageBytes),
          attachments: message.attachments,
        };
      } finally {
        lock.release();
      }
    });
  }

  async function toolSend(args) {
    const to = String(args?.to ?? "").trim();
    const subject = String(args?.subject ?? "").trim();
    const text = String(args?.text ?? "").trim();
    if (!to) throw new Error("to is required");
    if (!text) throw new Error("text is required");
    const info = await sendMail({
      to,
      cc: String(args?.cc ?? "").trim() || undefined,
      subject: subject || "(no subject)",
      text,
    });
    return { sent: true, to, subject, message_id: String(info?.messageId ?? "") };
  }

  async function toolReply(args) {
    const to = String(args?.to ?? "").trim();
    const text = String(args?.text ?? "").trim();
    const messageId = normalizeMessageId(args?.message_id ?? "");
    if (!to) throw new Error("to is required");
    if (!text) throw new Error("text is required");
    if (!messageId) throw new Error("message_id is required so the reply threads under the original");
    const subject = ensureReplySubject(String(args?.subject ?? "").trim());
    const info = await sendMail({
      to,
      cc: String(args?.cc ?? "").trim() || undefined,
      subject,
      text,
      inReplyTo: messageId,
      references: messageId,
    });
    return { sent: true, to, subject, message_id: String(info?.messageId ?? ""), in_reply_to: messageId };
  }
}

// ---- pure helpers -----------------------------------------------------------

/** Keeps a Message-ID in its angle-bracket form and rejects header injections. */
function normalizeMessageId(value) {
  const text = String(value ?? "").replace(/[\r\n]+/g, " ").trim();
  if (!text) return "";
  return text.startsWith("<") ? text : `<${text}>`;
}

function ensureReplySubject(subject) {
  const value = String(subject ?? "").replace(/[\r\n]+/g, " ").trim();
  if (!value) return "Re: your message";
  return /^re[:：]/i.test(value) ? value : `Re: ${value}`;
}

function isValidDate(value) {
  if (!value) return false;
  const date = value instanceof Date ? value : new Date(value);
  return !Number.isNaN(date.getTime());
}

function isoDate(value) {
  if (!isValidDate(value)) return "";
  return new Date(value).toISOString();
}

function formatBytes(value) {
  const bytes = Number(value) || 0;
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${Math.round(bytes / 102.4) / 10} KB`;
  return `${Math.round(bytes / (1024 * 102.4)) / 10} MB`;
}

/** Truncates to at most limit UTF-8 bytes without splitting a character. */
function truncateBytes(text, limit) {
  const value = String(text ?? "");
  if (Buffer.byteLength(value, "utf8") <= limit) return value;
  const marker = "\n\n[truncated]";
  const budget = Math.max(0, limit - Buffer.byteLength(marker, "utf8"));
  let low = 0;
  let high = value.length;
  while (low < high) {
    const mid = Math.ceil((low + high) / 2);
    if (Buffer.byteLength(value.slice(0, mid), "utf8") <= budget) low = mid;
    else high = mid - 1;
  }
  let cut = value.slice(0, low);
  // A trailing high surrogate would decode as a replacement character.
  if (cut.length && /[\uD800-\uDBFF]/.test(cut[cut.length - 1])) cut = cut.slice(0, -1);
  return `${cut}${marker}`;
}

function clampInt(value, min, max, fallback) {
  const number = Number(value);
  if (!Number.isFinite(number)) return fallback;
  return Math.min(Math.max(Math.trunc(number), min), max);
}

/**
 * True for a failure that means the connection is gone rather than that one
 * message is unreadable.
 *
 * The distinction matters: an unreadable message is skipped and the mailbox moves
 * on, while a dropped connection must leave the position untouched so the same
 * mail is read again.
 */
function isConnectionFailure(cause) {
  const code = String(cause?.code ?? "");
  if (
    ["NoConnection", "EConnectionClosed", "StateLogout", "ETIMEOUT", "CONNECT_TIMEOUT", "GREETING_TIMEOUT", "ECONNRESET", "EPIPE", "ETIMEDOUT", "ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN"].includes(
      code,
    )
  ) {
    return true;
  }
  return /connection (closed|lost)|socket|not connected|timed out/i.test(String(cause?.message ?? ""));
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
