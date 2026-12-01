This directory is deliberately empty of modules.

`main.rs` declares its Windows-only services as an inline `worker` module whose
children use `#[path = "../pipe_service.rs"]` and siblings. `#[path]` values are
resolved relative to the inline module's directory, so rustfmt canonicalises
`src/worker/../pipe_service.rs`; when `src/worker` did not exist as a directory,
darwin's rustfmt refused that path while Windows' tolerated it, and
`cargo fmt --check` failed on macOS only.

Keeping this directory present, rather than moving the sources under it or
rewriting their `#[path]` values, keeps every recorded source path in the
contract fixtures valid and every target's rustfmt working.
