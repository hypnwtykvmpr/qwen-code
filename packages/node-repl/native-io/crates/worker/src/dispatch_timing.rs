// SPDX-License-Identifier: Apache-2.0

//! The one native-dispatch timing fact both worker transports emit.
//!
//! The interval runs from the worker's receipt of the control read that
//! delivered the command to the return of the child-creation call, so it
//! covers parse, dispatch, reservation and creation and excludes every later
//! stream setup. The Windows service and the Unix byte path both build the
//! same acknowledgement field here, so the two can never drift apart.

use serde_json::{json, Value};

/// One measured control-receipt-to-spawn interval.
pub(crate) struct DispatchTiming {
    received_at: u64,
    returned_at: u64,
    outcome: &'static str,
}

impl DispatchTiming {
    /// `None` when the clock did not advance as observed, so no fact is
    /// invented for an unmeasured attempt.
    pub(crate) fn measured(
        received_at: u64,
        returned_at: u64,
        outcome: &'static str,
    ) -> Option<Self> {
        (returned_at >= received_at).then_some(Self {
            received_at,
            returned_at,
            outcome,
        })
    }

    pub(crate) fn attach(&self, ack: &mut Value) {
        ack["nativeTiming"] = json!({
            "dispatch": {
                "receivedAtNativeMs": self.received_at,
                "spawnReturnedAtNativeMs": self.returned_at,
                "outcome": self.outcome,
            }
        });
    }
}

/// The one-shot `native-first-byte` fact, or `None` when it must not be
/// published: a read stamped before the creation return is unordered, and an
/// operation publishes at most one fact. `opened_at` is null when the worker
/// never saw the stream's OPEN acknowledgement.
pub(crate) fn first_byte_fact(
    operation: &str,
    epoch: u64,
    stream_number: u64,
    spawn_returned_at: u64,
    opened_at: u64,
    first_byte_at: u64,
    already_sent: bool,
) -> Option<Value> {
    if already_sent || first_byte_at < spawn_returned_at {
        return None;
    }
    Some(json!({
        "v": 1, "epoch": epoch, "kind": "native-first-byte",
        "operationId": operation,
        "streamNumber": stream_number,
        "spawnReturnedAtNativeMs": spawn_returned_at,
        "openedAtNativeMs": if opened_at == 0 { Value::Null } else { json!(opened_at) },
        "firstByteAtNativeMs": first_byte_at,
    }))
}

#[cfg(test)]
mod tests {
    use super::DispatchTiming;
    use serde_json::json;

    #[test]
    fn a_dispatch_interval_is_emitted_only_when_ordered() {
        assert!(DispatchTiming::measured(10, 9, "success").is_none());
        let mut ack = json!({ "kind": "spawn-ack" });
        DispatchTiming::measured(10, 12, "success")
            .expect("ordered")
            .attach(&mut ack);
        assert_eq!(ack["nativeTiming"]["dispatch"]["receivedAtNativeMs"], 10);
        assert_eq!(
            ack["nativeTiming"]["dispatch"]["spawnReturnedAtNativeMs"],
            12
        );
        assert_eq!(ack["nativeTiming"]["dispatch"]["outcome"], "success");
    }

    #[test]
    fn a_first_byte_fact_is_one_shot_and_ordered() {
        let ordered = super::first_byte_fact("op", 9, 1, 10, 12, 15, false)
            .expect("an ordered read is a fact");
        assert_eq!(ordered["kind"], "native-first-byte");
        assert_eq!(ordered["operationId"], "op");
        assert_eq!(ordered["streamNumber"], 1);
        assert_eq!(ordered["spawnReturnedAtNativeMs"], 10);
        assert_eq!(ordered["openedAtNativeMs"], 12);
        assert_eq!(ordered["firstByteAtNativeMs"], 15);
        // No observed OPEN is null, never a zero instant.
        let unopened = super::first_byte_fact("op", 9, 2, 10, 0, 10, false)
            .expect("an ordered read is a fact");
        assert_eq!(unopened["openedAtNativeMs"], serde_json::Value::Null);
        // Unordered, or already published: no fact at all.
        assert!(super::first_byte_fact("op", 9, 1, 10, 12, 9, false).is_none());
        assert!(super::first_byte_fact("op", 9, 1, 10, 12, 15, true).is_none());
    }

    #[test]
    fn a_failed_spawn_keeps_its_outcome_and_its_interval() {
        let mut ack = json!({ "kind": "spawn-ack", "accepted": false });
        DispatchTiming::measured(5, 5, "failure")
            .expect("an immediate failure is a measured zero")
            .attach(&mut ack);
        assert_eq!(ack["nativeTiming"]["dispatch"]["outcome"], "failure");
        assert_eq!(ack["nativeTiming"]["dispatch"]["receivedAtNativeMs"], 5);
    }
}
