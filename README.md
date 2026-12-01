# node-repl-io

Run persistent JavaScript from an MCP client and manage subprocess I/O from the same checkout. This fork starts from Qwen Code’s standalone Node REPL and keeps the Browser Use and CUA SDK packages it uses.

## What this fork adds

- A separate MCP entry point for session-scoped process I/O alongside the standard `js` and `js_reset` tools.
- Byte streams, pipelines, terminal sessions, input and output controls, and output retained for later reads.
- Request IDs that identify a submission when a client retries, plus separate status for process exit, output completion, and cleanup.
- A Rust worker for native process ownership and cancellation. The server reports the backend and capabilities it could enable on the host.

## Build and connect

Install Node.js 22.13 or later, Corepack, and the host's Rust and C build tools. From the repository root, run:

```bash
node scripts/setup.mjs
```

Setup builds the REPL, Browser Use, and CUA SDK, prepares the native I/O bundle, and prints the MCP client configuration after both servers answer. See the [setup guide](SETUP.md) for prerequisites and [MCP configuration](packages/node-repl/README.md) for the individual entry points.

The [CUA Driver](packages/cua-driver/README.md) and [CUA SDK](packages/cua-driver/typescript/README.md) guides describe the desktop tools and their platform requirements.

## Checks

Run `npm run typecheck` for the workspace and `npm run typecheck:io --workspace=@qwen-code/node-repl-mcp` for the I/O tests and harness. In a standalone clone, run `git config --local core.hooksPath .githooks` to enable staged whitespace and formatting checks.

The CI matrix covers x64 and arm64 on Windows, macOS, and Ubuntu. Use `io_capabilities` to check the features available in the host session before selecting an I/O mode.

## Provenance and licenses

This fork uses [Qwen Code 0.29.0](https://github.com/QwenLM/qwen-code/commit/0884e1edf76375a8b64d5595cfe8a90a0f471879) as its upstream base. The workspace follows the upstream project version. The Node REPL, Browser Use, and CUA SDK keep their component versions.

See [NOTICE](NOTICE) for the changes made in the fork and [LICENSE](LICENSE) for the Apache-2.0 license. The package licenses and third-party notices remain with their packages.
