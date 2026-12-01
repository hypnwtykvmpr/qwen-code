//! Node-API ownership bootstrap.
//!
//! Windows and the two selected Unix targets export `napi_register_module_v1`.
//! The entry points are resolved from the loading executable at init time, so no
//! version-specific import library is needed and no Node headers are compiled
//! in. Other targets produce a stub library with no Node-API entry point on
//! purpose: the loader reports an unsupported platform before it ever tries to
//! load an addon.
//!
//! The Unix surface is unqualified. `native_supported()` in the core still
//! reports Windows only, and the loader selects a Linux or macOS bundle only
//! from the explicit development root (`NATIVE_IO_DEVELOPMENT_ROOT`), reporting
//! it as `development-unqualified`; an installed or packaged Unix bundle is
//! never selected until the native qualification packet has passed on a real
//! host.

#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
mod bootstrap;
#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
mod ffi;
#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
mod js;
#[cfg(windows)]
mod runtime;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "runtime_unix.rs"]
mod runtime;
#[cfg(any(windows, target_os = "linux", target_os = "macos"))]
mod state;

/// What a successful `startWorker` hands back to JavaScript.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaunchHandoff {
    /// The launch thread owns the whole launch, and the backend already knows
    /// the channel names it will accept connections on.
    #[cfg(windows)]
    InThread,
    /// The broker descriptors exist and belong to JavaScript from this point on.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Descriptors { control: i32, data: i32 },
}

/// The claim's transport kind. `socketpair` is the only Unix transport, and the
/// field exists so a future transport cannot be selected silently.
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClaimTransport {
    Socketpair,
}
