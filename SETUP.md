# Source setup

Install Node.js 22.13 or later and Corepack. To build the native I/O bundle from
source, install Rust through [rustup](https://rustup.rs) and the host's C build
tools. Then run this from the repository root.

```bash
node scripts/setup.mjs
```

Setup installs locked dependencies, builds Browser Use and the CUA SDK, and
builds the REPL and its native I/O bundle. Cargo fetches the locked crates
before the offline compile and reuses its build cache on subsequent runs.
If this checkout already contains a complete build and Cargo is unavailable,
setup checks the existing build.

The script connects to both MCP servers before it prints the client
configuration. Copy the managed I/O configuration into your client's settings.
The script leaves those settings untouched. The management probe uses its own
temporary state directory.

Each managed server needs its own state directory. If another server is
already using the default directory, set `NODE_REPL_IO_STATE_DIR` in the new
server's MCP configuration.

The command builds the SDKs used by the REPL. For browser and desktop runtime
requirements, see the [MCP guide](packages/node-repl/README.md#browser-and-desktop-tools)
and the [CUA Driver guide](packages/cua-driver/README.md).

## Native support

Windows x64 and macOS arm64 are release-qualified for managed I/O. Other native
builds report `development-unqualified` in `io_capabilities`. Setup builds for
the current host.

A package built without the native bundle can run the standard REPL. Use the
source setup above to provision managed I/O.
