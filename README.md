# TresorBot Environments

Environment adapters for [TresorBot](https://github.com/Ladbaby/TresorBot) Sun.

This repository is a catalogue, not a runtime. Each directory under
`environments/` is one environment adapter: a manifest and a JavaScript module.
Sun installs only the adapters you choose, from a release bundle, verified
against a digest you supply.

The environment host itself lives inside the TresorBot binary. You never clone
this repository to run Sun.

## What an environment is

An environment is a surface the bot interacts with, in **both directions**:

- **Inbound** — it turns something outside TresorBot into work: a chat message,
  a pull request, an email, a schedule tick, a webhook. It admits an **event**.
- **Outbound** — Sun sends the settled result back to the adapter, which posts it
  where it belongs.

That is why these are not called "inputs". A cron environment wakes a bot on a
schedule; the same environment is where a "schedule a job" tool would land once
tool exposure ships. Naming one side would have hidden the other.

Sun does everything between the two directions — decides which bot an event
belongs to, queues it, runs it, and hands the result back. That division is why
an adapter is small. It never touches the database, never decides which bot a
conversation belongs to, and never retries. It reads its source, calls `emit()`,
and tracks where it is through a cursor.

### Tools

An adapter may declare the `tools` capability and then implement two functions:

```js
async listTools() {
  return [{
    name: "next_run",                 // ^[a-z][a-z0-9_]*$, max 40 chars
    description: "Report the next time this schedule will fire.",
    parameters: {                     // see the schema subset below
      type: "object",
      properties: { count: { type: "integer" } },
      additionalProperties: false,
    },
  }];
}

async callTool({ name, arguments: args, callId }) {
  // Return any JSON-serialisable value, or throw with a message the model can read.
}
```

Sun never advertises these directly. Instead it adds three meta-tools to every
bot — `TresorBotToolSearch`, `TresorBotToolDescribe`, `TresorBotToolCall` — and a
bot discovers the rest at runtime. That is deliberate: an adapter's tool set is
unbounded and third-party, and putting it in the prompt would spend context on
tools the bot never uses. When the catalogue overflows its 8 KiB budget, Sun
shortens descriptions first, then drops entries, always appending an explicit
count of what was withheld.

**Who may use them.** An instance's tools are available only to the bot the
instance is bound to. There is no separate grant: it is the same rule as
messages and delegation, so one operator concept covers all three.

## Installing an environment

The easiest route is the dashboard: Sun lists the official environments on its
**Environments** tab and installs one when you press **Install**. Sun fetches the
list and the bundles from this repository's latest release, and checks every
download against the digest published with it.

The command line does the same job, and is the route for a local or custom
adapter:

```bash
tresorbot-sun environment install \
  https://github.com/Ladbaby/TresorBot-environments/releases/download/v1.0.0/cron-1.0.0.json \
  --sha256 <digest>

tresorbot-sun environment list
tresorbot-sun environment remove cron
```

Here `--sha256` is optional.

Environments land in `~/.tresorbot/inputs/<name>/`.

Removing an environment does not delete the instances that use it. Their settings
and cursors are your data, and an instance whose environment is missing is
reported as misconfigured rather than silently dropped; reinstalling makes it work
again.

## Publishing a release

Releases are built and published from a workstation, not from CI. That keeps
publishing free and deliberate: nothing is uploaded until you run the command and
watch it finish.

```bash
node release.mjs v1.0.0              # run the suite, pack, publish
node release.mjs v1.0.0 --dry-run    # everything except the upload
node release.mjs v1.0.0 --notes "Telegram flood control"
```

`npm run release -- v1.0.0` is the same thing. The script:

1. refuses a tag that already exists, so a published release is never replaced;
2. runs `npm test` (the conformance suite talks to the real host);
3. runs `pack.mjs` to build `dist/`;
4. checks that **every** bundle declares the release version, and stops if one
   does not — a release is all-or-nothing, because the dashboard reads one
   `digests.txt`;
5. uploads the bundles and `digests.txt` with `gh`, marked as the latest release.

It needs `gh` authenticated against the repository. The upload is a handful of
small files, so publishing costs no CI minutes.

The dashboard reads `digests.txt` from the latest release and caches it for five
minutes, so a new release appears without restarting anything.

## Configuring an environment

Inputs are installed once and then **instantiated** any number of times. A
schedule environment might become `morning-brief` at 08:00 and `weekly-review` on
Friday afternoons; a webhook environment might become one instance per upstream.
Instances are created in Sun's dashboard, on the Inputs tab, because they need a
per-instance revision to keep two browser tabs from overwriting each other.

Sun passes settings only: `environment.json` declares what it accepts, Sun validates
and defaults them, and the adapter receives the result unchanged.

Supported types: `string`, `path`, `bool`, `int`, `string_list`, `enum`.

A setting marked `sensitive` is never stored as a value. Enter `env:NAME` in the
dashboard and Sun resolves it from its own environment at configuration time, so
a token exists only in the frame handed to the host — never in the database, a
log line, or the process table.

```yaml
# systemd, on the host running Sun
EnvironmentFile=/etc/tresorbot/sun.env
```
