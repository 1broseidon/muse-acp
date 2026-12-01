# muse-acp

Muse Code as an [Agent Client Protocol](https://agentclientprotocol.com) agent.

Requires **Muse Code ≥ 1.4.25**.

Muse Code embeds through its own protocol, MSP (`muse serve`), not ACP. This
adapter is an ACP agent that starts `muse serve` behind itself and translates,
so any ACP client (Zed, [Hotline](https://github.com/1broseidon/hotline),
anything else that speaks ACP) can run Muse Code as it runs Claude Code or
Codex. It runs on your own Muse login, so a Muse subscription works. The
model-only Responses API takes an API key and cannot use the subscription.

Nothing about Muse is reimplemented. Your settings, sandbox, approval rules,
skills and session history are Muse's own, and Muse runs every tool itself.
See [docs/SECURITY.md](docs/SECURITY.md) for the trust boundaries.

## Install

```bash
cargo install --git https://github.com/1broseidon/muse-acp
```

You also need Muse Code ≥ 1.4.25 (`muse` on your `PATH`), signed in once:

```bash
muse login
```

## Use

### Zed

In `settings.json`:

```json
{
  "agent_servers": {
    "Muse Code": {
      "command": "muse-acp",
      "args": [],
      "env": {}
    }
  }
}
```

### Any ACP client

Start `muse-acp` and speak ACP on its stdin and stdout. Options before `--`
configure the adapter; arguments after `--` go to `muse serve` unchanged:

```bash
muse-acp                                          # your Muse settings
muse-acp --muse /opt/muse/bin/muse                # a muse that is not on PATH
muse-acp -c reasoning_effort=high -c foo=bar      # repeatable config overrides for muse serve
muse-acp --trust-workspace                        # opt in to workspace skills and rules (off by default)
muse-acp -- --provider meta --model muse-spark-1.3
muse-acp -- --disable-sandbox                     # sandbox posture is fixed per host
```

| Flag / env | Effect |
|---|---|
| `--muse <PATH>` | Path or command name of the `muse` executable (default: `muse`, resolved via `PATH`/`PATHEXT`) |
| `-c <KEY=VALUE>` | Forwarded as `-c KEY=VALUE` to `muse serve` (repeatable, passed as separate argv entries) |
| `--trust-workspace` | Pass `--trust-workspace` to `muse serve` (off by default so untrusted repos cannot load rules) |
| `-- <args>...` | Pass remaining arguments straight through to `muse serve` |
| `login` | Run `muse login` in the current terminal |
| `MUSE_ACP_LOGIN=1` | Force `login` mode regardless of CLI arguments (used by the terminal auth method so login still works when launch args contain `--`) |

### Signing in

The adapter offers one ACP sign-in method (`muse-login`), a terminal method
that sets `MUSE_ACP_LOGIN=1` and passes `["login"]`, running `muse login`. A
client that supports terminal auth shows it as **Log in with Meta** when a
session open or turn fails for want of a login.

`MUSE_NO_AUTO_UPDATE=1` is set and `META_API_KEY` is removed from `muse serve`
and `muse login`'s environment, because Muse prefers `META_API_KEY` over the
account login and this adapter exists to use the subscription. A key stored
with `muse auth set` still works.

## What maps to what

| ACP | MSP |
|---|---|
| `initialize` | `initialize` (with `experimentalApi: true`), requesting per-session MCP and declining Muse's own question dialogs; reports `agentInfo._meta.muse` (`{version, schema}`) |
| `session/new` (cwd, extra folders, MCP servers) | `session/start` (`workspaceRoots`, `config.mcpServers`, `permissionProfile`) and `account/read` sign-in check |
| `session/load` | `session/resume` with inline history, replayed as updates, plus `account/read` sign-in check |
| `session/resume` | `session/resume` without history, plus `account/read` sign-in check |
| `session/list` | `session/list` (filtered by canonical `cwd` when given, passing `nextCursor` through) |
| `session/prompt` | `turn/start`, answered when `turn/completed` arrives |
| `session/cancel` | `turn/interrupt` (with a 10 s local fallback so cancel always settles) |
| `_session/steering` (extension) | `turn/steer`, aimed at the running turn by id |
| `session/update` | `item/*` (messages, reasoning, tool calls with locations/diffs, subagents), `session/todoListChanged` as a plan |
| `session/update` (`usage_update`) | `session/contextUsage` (`used`, `size`) plus `_meta["_muse/planUsage"]` from `usage/changed` and `_meta["_muse/turn"]` on unprompted wake turns |
| `_muse/planUsage` (extension) | cached `usage/changed` reading, or live `usage/read` |
| `session/request_permission` | `approval/request` → `approval/decide`, one stage at a time (fails closed on cancel/drop) |
| session modes | Muse's approval modes (`onRequest`, `askFirst`, `denyUnlisted`, `allowAll`) and fail-closed `permissionProfile` (`:ask-me`) |
| config options: model, effort | `model/list`, `session/setModel`, `session/setReasoningEffort` |
| `authenticate` / `auth_required` error | `account/read` at session open and `authenticate`, plus turns failing with `authRequired` or not-logged-in text |

Muse's internal reminder checks, hooks, compaction and side chats are left
out of the transcript. A turn that fails, such as a 429 when the subscription
window is used up, fails the prompt with Muse's own message.

## Extensions

Extension payloads carry `"schema": 1` so clients can tell them apart from any
future upstream format.

### `_muse/planUsage` (`usage_update._meta` key and extension method)

Every `usage_update` emitted from `session/contextUsage` or `usage/changed`
omits `cost` and attaches the latest subscription usage under
`_meta["_muse/planUsage"]` when observed:

```json
{
  "sessionUpdate": "usage_update",
  "used": 14200,
  "size": 1007997,
  "_meta": {
    "_muse/planUsage": {
      "schema": 1,
      "plan": "pro",
      "at": 1760380000000,
      "windows": [
        {
          "kind": "five_hour",
          "usedPercent": 42,
          "resetsAt": 1760398000000,
          "windowMinutes": 300,
          "status": "allowed"
        },
        {
          "kind": "seven_day",
          "usedPercent": 15,
          "resetsAt": 1760900000000,
          "windowMinutes": 10080,
          "status": "allowed"
        }
      ]
    }
  }
}
```

Clients can also query `_muse/planUsage` directly as a JSON-RPC request with
`{}`. When a reading is available it returns:

```json
{
  "planUsage": {
    "schema": 1,
    "at": 1760380000000,
    "windows": []
  }
}
```

Before Muse has observed usage (or when `experimentalApi` was not granted by
the host), it returns:

```json
{ "planUsage": null, "reason": "notObservedYet" }
```

```json
{ "planUsage": null, "reason": "unsupported" }
```

### `_muse/turn` (`usage_update._meta` key for wake turns)

When an unprompted (wake) turn starts with no waiting `session/prompt` and
completes, the adapter emits one `usage_update` (without `cost`) carrying
`_meta["_muse/turn"]`:

```json
{
  "sessionUpdate": "usage_update",
  "used": 14200,
  "size": 1007997,
  "_meta": {
    "_muse/turn": {
      "schema": 1,
      "turnId": "01950000-0000-7000-8000-000000000010",
      "terminal": "completed",
      "prompted": false
    }
  }
}
```

## Limits

- MCP over SSE has no MSP transport, so SSE servers are skipped. stdio and
  streamable HTTP pass through.
- Audio prompts have no MSP part and are dropped.
- Images larger than 5 MiB (base64) are rejected before reaching Muse.
- Muse's own question dialogs (`userInput/request`) are declined at
  initialize and cancelled if received, because ACP has nowhere to show them.
- Muse features with no ACP equivalent (goals, workflows, plugins, recaps,
  forks) are not exposed. Use them from `muse` directly.

## Develop

```bash
cargo test
MUSE_ACP_REQUIRE_LIVE=1 cargo test   # fail instead of skipping if `muse` is absent
python3 tests/schema/check_drift.py  # compare pinned MSP schema against installed `muse`
```

`tests/bridge.rs` drives the adapter end to end against a scripted Muse host
whose wire shapes come from a live `muse serve`. `tests/live.rs` runs the
built binary in front of a real `muse serve --provider echo`, which needs no
account or network, and skips itself when `muse` is not installed unless
`MUSE_ACP_REQUIRE_LIVE=1` is set.

## Release

Set the version in `Cargo.toml`, then push a matching tag (`v0.2.0` for
`0.2.0`). The release workflow checks, tests and builds an archive for each
platform the ACP registry lists (macOS, Linux and Windows, on x86_64 and
aarch64), and publishes them as one GitHub release with their checksums. The
run's summary includes the `distribution.binary` block for the ACP registry
entry. A manual run of the workflow builds the archives without releasing.

## License

MIT or Apache-2.0, at your option.
