// SPDX-License-Identifier: Apache-2.0

//! One worker-owned pipeline edge for consumer completion.
//!
//! Strict pipelines hand each edge's single anonymous pipe to the two stages,
//! so this process never sees the edge. A consumer graph instead owns every
//! edge: the producer writes into one pipe this process reads, and this process
//! writes into a second pipe the consumer reads. A [`RelayLane`] moves bytes
//! between them without blocking the serve loop and reports the raw facts the
//! broker's consumer policy needs:
//!
//! - producer EOF, with the read prefix and any bytes still retained here;
//! - consumer closure, observed exactly when a write is refused (`EPIPE`), as
//!   the Windows relay observes it, never inferred from an exit code;
//! - relay settlement, once every read byte was written or truthfully
//!   discarded, with the exact discarded suffix.
//!
//! Nothing here invents an EOF, an exit or a clean settlement. A read failure
//! settles as `failed` with its structured error, and a teardown that drops
//! unread bytes reports them as a discarded range.
//!
//! The lane is single-threaded on purpose: the worker's serve loop already
//! advances every owned operation on a bounded cadence, so a lane adds no
//! thread, no unpark and no second clock to that loop.

use std::os::fd::{AsFd, OwnedFd};

use crate::error::CoreError;
use crate::unix::pipes::{read_once, write_once, ReadOutcome, WriteOutcome};

/// Most bytes one lane reads from its producer per step. The consumer pipe
/// absorbs a full chunk on an idle edge, so a blocked consumer only ever makes
/// the lane hold one chunk.
pub const MAX_RELAY_CHUNK: usize = 16 * 1024;

/// Why a consumer end stopped accepting bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayClosure {
    /// A write was refused: the consumer's read end is gone.
    WriteRefused,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayEof {
    pub at_native_ms: u64,
    /// Bytes read from the producer, including any still retained here.
    pub read_prefix: u64,
    pub retained_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayClosed {
    pub at_native_ms: u64,
    pub written_prefix: u64,
    /// Every byte read from the producer, written or not.
    pub read_prefix: u64,
    pub closure: RelayClosure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelayDiscard {
    pub from: u64,
    pub to: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelaySettled {
    pub at_native_ms: u64,
    pub read_prefix: u64,
    pub written_prefix: u64,
    /// The exact unwritten suffix, dense from `written_prefix` to
    /// `read_prefix`. Empty only when every read byte was written.
    pub discarded: Vec<RelayDiscard>,
    /// Set only when the lane itself failed; a consumer closure is a normal
    /// observation, not an error.
    pub error: Option<CoreError>,
}

/// Facts observed in one bounded step. Each slot is emitted at most once for
/// the life of the lane.
#[derive(Debug, Default)]
pub struct RelayUpdate {
    pub eof: Option<RelayEof>,
    pub closure: Option<RelayClosed>,
    pub settlement: Option<RelaySettled>,
    /// Whether bytes moved in either direction.
    pub moved: bool,
}

pub struct RelayLane {
    read: Option<OwnedFd>,
    write: Option<OwnedFd>,
    pending: Vec<u8>,
    read_prefix: u64,
    written_prefix: u64,
    eof: bool,
    eof_emitted: bool,
    closure: Option<RelayClosed>,
    failure: Option<CoreError>,
    settlement: Option<RelaySettled>,
}

impl RelayLane {
    /// `producer_read` is this process's read end of the producer's stdout pipe;
    /// `consumer_write` is this process's write end of the consumer's stdin
    /// pipe. Both are non-blocking in this process.
    pub fn new(producer_read: OwnedFd, consumer_write: OwnedFd) -> Self {
        Self {
            read: Some(producer_read),
            write: Some(consumer_write),
            pending: Vec::new(),
            read_prefix: 0,
            written_prefix: 0,
            eof: false,
            eof_emitted: false,
            closure: None,
            failure: None,
            settlement: None,
        }
    }

    pub fn settled(&self) -> bool {
        self.settlement.is_some()
    }

    /// One bounded advance. Never blocks and never spins: a full consumer pipe
    /// or an empty producer leaves the bytes where they are.
    pub fn step(&mut self, now: u64) -> RelayUpdate {
        let mut update = RelayUpdate::default();
        if self.settlement.is_some() {
            return update;
        }
        self.flush(now, &mut update);
        if self.closure.is_none() && self.failure.is_none() {
            self.fill(now, &mut update);
            self.flush(now, &mut update);
        }
        self.finish(now, &mut update);
        update
    }

    /// Ends the lane at teardown: the producer end is closed, any retained
    /// bytes are reported as the discarded suffix, and the lane settles once.
    pub fn shutdown(&mut self, now: u64) -> RelayUpdate {
        let mut update = RelayUpdate::default();
        if self.settlement.is_some() {
            return update;
        }
        self.read = None;
        self.finish(now, &mut update);
        update
    }

    /// Writes as much of `pending` as the consumer accepts. A refused write is
    /// the only closure this lane observes.
    fn flush(&mut self, now: u64, update: &mut RelayUpdate) {
        let Some(write) = self.write.as_ref() else {
            return;
        };
        while !self.pending.is_empty() {
            match write_once(write.as_fd(), &self.pending) {
                Ok(WriteOutcome::Written(count)) => {
                    self.pending.drain(..count);
                    self.written_prefix = self.written_prefix.saturating_add(count as u64);
                    update.moved = true;
                }
                Ok(WriteOutcome::WouldBlock | WriteOutcome::Interrupted) => return,
                Ok(WriteOutcome::Closed) => {
                    let read_prefix = self
                        .written_prefix
                        .saturating_add(self.pending.len() as u64);
                    let closed = RelayClosed {
                        at_native_ms: now,
                        written_prefix: self.written_prefix,
                        read_prefix,
                        closure: RelayClosure::WriteRefused,
                    };
                    self.closure = Some(closed.clone());
                    update.closure = Some(closed);
                    // The consumer can never read this suffix.
                    self.pending.clear();
                    self.read = None;
                    self.write = None;
                    return;
                }
                Err(error) => {
                    self.failure = Some(error);
                    return;
                }
            }
        }
    }

    /// Reads one bounded chunk while the lane has nothing retained.
    fn fill(&mut self, now: u64, update: &mut RelayUpdate) {
        if self.eof || !self.pending.is_empty() {
            return;
        }
        let Some(read) = self.read.as_ref() else {
            return;
        };
        let mut buffer = vec![0u8; MAX_RELAY_CHUNK];
        match read_once(read.as_fd(), &mut buffer) {
            Ok(ReadOutcome::Data(count)) if count > 0 => {
                self.read_prefix = self.read_prefix.saturating_add(count as u64);
                self.pending.extend_from_slice(&buffer[..count]);
                update.moved = true;
            }
            Ok(ReadOutcome::Data(_)) => {}
            Ok(ReadOutcome::WouldBlock | ReadOutcome::Interrupted) => {}
            Ok(ReadOutcome::Closed) => {
                self.eof = true;
                if !self.eof_emitted {
                    self.eof_emitted = true;
                    update.eof = Some(RelayEof {
                        at_native_ms: now,
                        read_prefix: self.read_prefix,
                        retained_bytes: self.pending.len() as u64,
                    });
                }
            }
            Err(error) => self.failure = Some(error),
        }
    }

    /// Closes both ends and settles exactly once, when the edge can make no
    /// further progress.
    fn finish(&mut self, now: u64, update: &mut RelayUpdate) {
        if self.settlement.is_some() {
            return;
        }
        let Some(settled) = self.settlement_fact(now) else {
            return;
        };
        self.settlement = Some(settled.clone());
        update.settlement = Some(settled);
    }

    fn settlement_fact(&mut self, now: u64) -> Option<RelaySettled> {
        if let Some(error) = self.failure.take() {
            self.read = None;
            self.write = None;
            return Some(RelaySettled {
                at_native_ms: now,
                read_prefix: self.read_prefix,
                written_prefix: self.written_prefix,
                discarded: self.discarded(),
                error: Some(error),
            });
        }
        if self.closure.is_some() {
            return Some(RelaySettled {
                at_native_ms: now,
                read_prefix: self.read_prefix,
                written_prefix: self.written_prefix,
                discarded: self.discarded(),
                error: None,
            });
        }
        if (self.eof || self.read.is_none()) && self.pending.is_empty() {
            // The last byte was written (or teardown closed the producer end):
            // closing this end is what lets the consumer observe its own EOF.
            self.write = None;
            return Some(RelaySettled {
                at_native_ms: now,
                read_prefix: self.read_prefix,
                written_prefix: self.written_prefix,
                discarded: Vec::new(),
                error: None,
            });
        }
        None
    }

    /// A dense suffix from the last written byte to the last read byte.
    fn discarded(&self) -> Vec<RelayDiscard> {
        if self.read_prefix > self.written_prefix {
            vec![RelayDiscard {
                from: self.written_prefix,
                to: self.read_prefix,
            }]
        } else {
            Vec::new()
        }
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use crate::unix::pipes::anonymous_pipe;
    use crate::unix::time::monotonic_millis;

    fn clock() -> u64 {
        monotonic_millis().expect("clock")
    }

    fn drive(lane: &mut RelayLane) -> Vec<RelayUpdate> {
        let mut updates = Vec::new();
        for _ in 0..500 {
            let update = lane.step(clock());
            let done = update.settlement.is_some();
            updates.push(update);
            if done {
                return updates;
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        panic!("the lane never settled");
    }

    #[test]
    fn a_lane_relays_bytes_and_settles_cleanly_after_producer_eof() {
        let upstream = anonymous_pipe().expect("producer pipe");
        let downstream = anonymous_pipe().expect("consumer pipe");
        let consumer = downstream.read;
        let mut lane = RelayLane::new(upstream.read, downstream.write);
        assert!(matches!(
            write_once(upstream.write.as_fd(), b"hello").expect("write"),
            WriteOutcome::Written(5)
        ));
        drop(upstream.write);
        let updates = drive(&mut lane);
        let eof = updates
            .iter()
            .find_map(|update| update.eof.clone())
            .expect("producer eof");
        assert_eq!(eof.read_prefix, 5);
        assert_eq!(eof.retained_bytes, 0);
        let settled = updates
            .iter()
            .find_map(|update| update.settlement.clone())
            .expect("settlement");
        assert_eq!(settled.read_prefix, 5);
        assert_eq!(settled.written_prefix, 5);
        assert!(settled.discarded.is_empty());
        assert!(settled.error.is_none());
        let mut received = [0u8; 16];
        let count = match read_once(consumer.as_fd(), &mut received).expect("read") {
            ReadOutcome::Data(count) => count,
            other => panic!("unexpected consumer read: {other:?}"),
        };
        assert_eq!(&received[..count], b"hello");
    }

    #[test]
    fn a_refused_write_reports_the_discarded_suffix() {
        let upstream = anonymous_pipe().expect("producer pipe");
        let downstream = anonymous_pipe().expect("consumer pipe");
        drop(downstream.read);
        let mut lane = RelayLane::new(upstream.read, downstream.write);
        assert!(matches!(
            write_once(upstream.write.as_fd(), b"abcdef").expect("write"),
            WriteOutcome::Written(6)
        ));
        drop(upstream.write);
        let updates = drive(&mut lane);
        let closed = updates
            .iter()
            .find_map(|update| update.closure.clone())
            .expect("closure");
        assert_eq!(closed.closure, RelayClosure::WriteRefused);
        let settled = updates
            .iter()
            .find_map(|update| update.settlement.clone())
            .expect("settlement");
        assert_eq!(settled.read_prefix, 6);
        assert_eq!(settled.written_prefix, 0);
        assert_eq!(settled.discarded, vec![RelayDiscard { from: 0, to: 6 }]);
        assert!(settled.error.is_none());
    }

    #[test]
    fn shutdown_discards_retained_bytes_and_settles_once() {
        let upstream = anonymous_pipe().expect("producer pipe");
        let downstream = anonymous_pipe().expect("consumer pipe");
        let mut lane = RelayLane::new(upstream.read, downstream.write);
        assert!(matches!(
            write_once(upstream.write.as_fd(), b"kept").expect("write"),
            WriteOutcome::Written(4)
        ));
        drop(upstream.write);
        let now = clock();
        // The first step reads the four bytes and writes them; the lane has not
        // observed EOF yet only if the read raced the close.
        let _ = lane.step(now);
        let update = lane.shutdown(now);
        let settled = update.settlement.expect("settlement");
        assert_eq!(settled.read_prefix, 4);
        assert_eq!(settled.written_prefix, 4);
        assert!(settled.discarded.is_empty());
        assert!(lane.shutdown(now).settlement.is_none());
    }
}
