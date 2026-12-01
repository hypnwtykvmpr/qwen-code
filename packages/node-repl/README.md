# Node REPL MCP server

The server runs a persistent Node.js kernel for an MCP client. Bindings, closures, and loaded modules stay available between calls in a session. This checkout builds a standard REPL entry point and a separate entry point for managed process I/O.

## Build from this checkout

To build the workspace and set up managed I/O, follow the [source setup guide](../../SETUP.md). For the standard JavaScript server alone, install Node.js 22.13 or later and Corepack, then run these commands from the repository root:

```bash
corepack pnpm install --frozen-lockfile
npm run build
```

## Connect an MCP client

Point your MCP client at the managed I/O server as `node-repl` (same name as upstream). From the repository root, use the [source setup guide](../../SETUP.md) and run `node scripts/setup.mjs`. That script installs the locked dependencies, builds the package (native worker included; pass `--native` to the package build if you only need that step), runs the MCP handshake smokes, then prints the `mcpServers` block to paste into the client. Paste what it prints. The block uses absolute paths, sets `NODE_REPL_IO_BYTE_PATH` to `rust`, and on the development-only targets `darwin-x64` and `linux-arm64` it also sets `NATIVE_IO_DEVELOPMENT_ROOT` to the same `dist/native` directory the smoke used.

Restart the client after pasting. You should see `js`, `js_reset`, and the I/O tools. Call `io_capabilities` first so you know which backend and features are live. Native I/O is release-qualified on Windows x64 and macOS Apple silicon. Linux and Intel Mac builds stay development-unqualified; `io_capabilities` reports that. Field details live in the tools' MCP schemas for the version you are running. If you only want the ordinary persistent-JavaScript server, use `dist/index.js`.

## Run JavaScript

- `js` executes JavaScript. The standard entry point accepts `code`, an optional `title`, and an optional `timeout_ms`. The default timeout is 30 seconds.
- `js_reset` discards bindings and starts a fresh kernel on the next call.
- Use `console.log()` or `nodeRepl.write(value)` for text and `nodeRepl.emitImage()` for images. A bare expression produces no output. Use dynamic `await import()` to load a module.
- Bare packages resolve from `<workspace>/node_modules` and host-configured module directories. The kernel caches package entry points. Local `.js` and `.mjs` modules reload on each execution.
- After cancellation or timeout, binding values usually return to their state at cell entry. Object mutations, file writes, and other external effects can persist. If the host has to replace the kernel, it reports the lost bindings.

Imported modules and Node builtins run with the permissions of the host process. The VM isolates the JavaScript namespace. Use a trusted workspace and watch for external effects before retrying a call.

## Manage process I/O

Open a session with `session_open`. Use `io_explain` to inspect the command plan and `io_run` to start work. Use `io_wait` or `io_status` to observe the resulting operation. The operation handle identifies its streams for `io_read` and `io_write`.

Use `io_cancel` to request cancellation. Check exit, stream completion, and cleanup separately. A request ID lets a retry refer to the original submission. Use a fresh ID for new work.

On Unix, kernel shutdown sends TERM to the kernel's process group while the kernel still owns it. Processes that stay in the group receive KILL if they ignore TERM. A child that leaves the group, such as one started detached, may outlive the kernel. Managed I/O gives you an operation handle and explicit cleanup status.

On Linux, discovery tests whether `sh` can execute a POSIX command. The inventory reports its version as `unversioned`.

## Browser and desktop tools

The standard server preloads `cua` on the first cell when the runtime is available. Start with `await cua.getState()` to see the devices and controls the host reports. Browser automation uses Browser Use, while the CUA SDK provides desktop tools. The [CUA Driver guide](../cua-driver/README.md) covers host setup and permissions.

The managed I/O server coordinates desktop access through a per-login lease. One participating session can hold the lease at a time. JavaScript cells on the standard server run outside this lease. Independent drivers imported directly by your code are unmanaged by the lease. It does not admit them, serialize them, or clean them up with the session.

On macOS, grant Accessibility and Screen Recording to the host macOS identifies, such as the terminal or MCP client. On Linux, start the server with the environment of the desktop session you intend to control. Common variables include `DISPLAY`, `XAUTHORITY`, `DBUS_SESSION_BUS_ADDRESS`, and `XDG_RUNTIME_DIR`. Check the driver’s discovery result for the active display and available controls.

The native agent cursor is enabled by default. On macOS, a local picture-in-picture preview also tracks the session's two most recently observed, authorized windows and refreshes while JavaScript is idle. Add `--no-overlay` or `--no-pip` to the server arguments in the MCP configuration to disable either surface; the flags pass through to the kernel. `js_reset` starts a fresh kernel, which retires the cursor and preview it owns. Setting `"experimental_pip": false` in the driver's `~/.cua-driver/config.json`, preserving other keys, also disables the preview; restart the owning host after editing. The [CUA Driver guide](../cua-driver/README.md) documents these surfaces and their controls.

Use the stdio configuration above to run this checkout. The upstream desktop relay installation flow expects released packages and is a separate deployment path.

## Host settings

- `QWEN_NODE_REPL_ROOTS` adds readable roots. Use the host’s path-list separator.
- `QWEN_NODE_REPL_MODULE_DIRS` adds host-configured `node_modules` directories and persists across reset.
- `QWEN_NODE_REPL_DEBUG` enables debug logging on stderr.
- `NODE_REPL_IO_STATE_DIR` sets the experimental server’s state directory. Give each independent server its own location.

## Check changes

Run these commands from `packages/node-repl` after building the workspace:

```bash
npm run typecheck
npm run typecheck:io
npm test
npm run test:io -- tests/io/contracts.test.ts
```

The last command checks the public I/O contract against the current harness. See the [fork overview](../../README.md) for the base revision and the changes this release carries.
