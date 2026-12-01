# Security and Trust Boundaries

`muse-acp` is a thin protocol adapter between an ACP client (such as Hotline or Zed) and `muse serve`. It keeps four trust boundaries:

## 1. ACP client requests

The ACP client is the person's own application, but every incoming request is still treated as untrusted input:

- **Workspace directories**: `cwd` and `additionalDirectories` on `session/new`, `session/load`, `session/resume`, and `cwd` on `session/list` must be absolute paths that exist and canonicalize cleanly. Invalid paths are refused with `invalid_params` before reaching `muse serve`.
- **Session IDs**: client-supplied session IDs on `session/load` and `session/resume` must parse as UUIDs. Malformed IDs are refused with `invalid_params` before reaching `muse serve`.
- **Image sizes**: image blocks larger than 5 MiB (base64) are refused before reaching `muse serve`.
- **MCP servers**: MCP server definitions pass through to `muse serve` as ACP allows, and `muse-acp`'s own diagnostic lines **never log** them (they may carry bearer tokens and environment secrets).

## 2. `muse serve` output

Everything `muse serve` writes on stdout or stderr includes untrusted model and tool output:

- Output is rendered only as ACP text, titles, diffs, or status updates — never used to build filesystem paths, shell commands, or process arguments.
- Stdout JSON-RPC frames are capped at 16 MiB; oversized frames are dropped without unbounded buffering.
- Unparseable stdout lines are logged truncated to 200 characters; `muse serve`'s own stderr lines are forwarded prefixed with `muse serve: ` and truncated to 500 characters, **not filtered for secrets**.

## 3. Workspace content

`muse-acp` never reads files in the workspace. It does not pass `--trust-workspace` to `muse serve` unless the caller explicitly requests `--trust-workspace` on the command line (because trusted workspaces may load repository rules that change approval posture).

## 4. The person's Muse login

Authentication belongs to Muse Code alone:

- `muse-acp` never reads `auth.json`, Keychain items, or tokens.
- `muse-acp` removes `META_API_KEY` from the child environment and sets `MUSE_NO_AUTO_UPDATE=1`.
- `muse-acp` never calls `account/loginStart` or `account/logout` and never opens a browser from the serve path; sign-in happens only when the client runs the `muse-login` terminal auth method (`muse login`).

## Approvals, processes, and logging

- Approvals fail closed: a dropped, cancelled, or unanswered permission prompt always resolves to Muse's deny choice, never an allow option.
- Every subprocess is spawned with an explicit argv array (never through a shell), `kill_on_drop(true)`, a 5-second graceful shutdown followed by kill+reap (also guarded on `Drop`), and `CREATE_NO_WINDOW` on Windows.
- `muse-acp`'s own diagnostic lines go to stderr only, one line per event, and never log the parameters of `session/start`, `session/resume`, `turn/start`, or `approval/*`, nor MCP headers, env vars, or tokens. (`muse serve`'s stderr is forwarded truncated as described above and is not secret-filtered.)
