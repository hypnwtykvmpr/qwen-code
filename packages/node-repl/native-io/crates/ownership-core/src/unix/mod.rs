// SPDX-License-Identifier: Apache-2.0

//! Additive Unix foundation (M3).
//!
//! Root declares the module as
//! `#[cfg(any(target_os = "linux", target_os = "macos"))] mod unix;`, so other
//! unsupported Unix targets stay buildable on the truthful `unsupported`
//! surface. The module is private and does not replace that surface:
//! `native_supported()` stays false and the console/lane names keep refusing.
//! The TypeScript loader executes this code only from the explicit development
//! root, as a `development-unqualified` target, until the native qualification
//! packet passes on a real host.
//!
//! These are the targets selected for the foundation; native-host verification
//! is still pending for every line below. The slices so far are the fallible
//! sleep-inclusive clock, descriptor flag helpers over `std::os::fd`, bounded
//! `poll(2)`, an anonymous-pipe read/write seam, a bounded pump that composes
//! them, a process launch on `posix_spawn` with an explicit descriptor
//! allowlist, exit observation for exactly one owned child, and a duplex
//! Unix-domain endpoint seam. Launch starts a child and exit observation reaps
//! only that child; the endpoint listener owns only the path it bound.
#![allow(dead_code)]

pub(crate) mod clone_launch;
pub(crate) mod contain;
pub(crate) mod desktop_lock;
pub(crate) mod exit;
pub(crate) mod fd;
pub(crate) mod fifo;
pub(crate) mod launch;
pub(crate) mod pipeline;
pub(crate) mod pipeline_relay;
pub(crate) mod pipes;
pub(crate) mod poll;
pub(crate) mod pty;
pub(crate) mod pump;
pub(crate) mod time;
pub(crate) mod transport;
pub(crate) mod user_sockets;
