const fs = require('fs');
const p = 'terminal_service.rs';
let t = fs.readFileSync(p, 'utf8');
const rep = (label, a, b) => {
  const n = t.split(a).length - 1;
  if (n !== 1) throw new Error(label + ': ' + n);
  t = t.split(a).join(b);
};

// 1. Credit bookkeeping on the owner.
rep(
  'credit fields',
  '    startup: Mutex<StartupPhase>,',
  '    startup: Mutex<StartupPhase>,\n    credit_started: AtomicBool,\n    credited_written: AtomicU64,',
);
rep(
  'credit init ctor',
  '\n        startup: Mutex::new(StartupPhase::Pending),',
  '\n        startup: Mutex::new(StartupPhase::Pending),\n        credit_started: AtomicBool::new(false),\n        credited_written: AtomicU64::new(0),',
);
rep(
  'credit init fixture',
  '            startup: Mutex::new(StartupPhase::Pending),',
  '            startup: Mutex::new(StartupPhase::Pending),\n            credit_started: AtomicBool::new(false),\n            credited_written: AtomicU64::new(0),',
);

// 2. Pipe-only initial grant and exact proved-write replenishment.
rep(
  'credit planner',
  `fn pump_input(state: &Arc<TerminalState>) {`,
  `/// Initial pipe-mode credit, then only the exact proved-write delta. File and
/// closed input never receive external credit, and the synthetic interrupt byte
/// is not part of the input lane's written prefix.
fn credit_due(pipe: bool, started: bool, written: u64, credited: u64) -> Option<u64> {
    if !pipe {
        return None;
    }
    if !started {
        return Some(super::STDIN_CREDIT_INITIAL);
    }
    (written > credited).then_some(written - credited)
}

fn grant_input_credit(shared: &Arc<Shared>, state: &Arc<TerminalState>) {
    let pipe = state.stdin == StdinMode::Pipe;
    let written = with_input(state, |input| input.written);
    let started = state.credit_started.load(Ordering::SeqCst);
    let credited = state.credited_written.load(Ordering::SeqCst);
    let Some(bytes) = credit_due(pipe, started, written, credited) else {
        return;
    };
    let Some(stream) = super::stream_of(shared, state.input_number) else {
        return;
    };
    // A refused enqueue keeps the fact pending: the same delta is retried.
    if shared.send_credit(&stream, bytes).is_ok() {
        if started {
            state.credited_written.store(written, Ordering::SeqCst);
        } else {
            state.credit_started.store(true, Ordering::SeqCst);
        }
    }
}

fn pump_input(shared: &Arc<Shared>, state: &Arc<TerminalState>) {`,
);
rep(
  'pump_input tail',
  `    let number = state.input_number;
    let _ = adopt_observation(state, &settle, number, discard_ranges(&settle, number), None);
}`,
  `    let number = state.input_number;
    let _ = adopt_observation(state, &settle, number, discard_ranges(&settle, number), None);
    grant_input_credit(shared, state);
}`,
);
rep(
  'pump_input call',
  '        pump_input(&state);',
  '        pump_input(&shared, &state);',
);

// 3. A composed answer for retained owners, used by release refusals.
rep(
  'cleanup answer',
  `pub fn cleanup_reply(shared: &Arc<Shared>, operation: &str) -> Option<super::Result<()>> {`,
  `/// Composed cleanup answer for a retained terminal owner. Never fabricates an
/// owner that is absent: the caller keeps its own not-found shape.
pub fn cleanup_answer(shared: &Arc<Shared>, operation: &str) -> Option<Value> {
    if let Some(state) = state_of(shared, operation) {
        let _publish = state.publish_gate.lock().unwrap_or_else(|p| p.into_inner());
        return Some(composed_answer(&state));
    }
    released_answer(operation)
}

fn composed_answer(state: &Arc<TerminalState>) -> Value {
    let snapshot = reply_snapshot(state);
    let mut cleanup = snapshot["cleanup"].clone();
    cleanup["terminal"] = snapshot.clone();
    json!({
        "operationId": state.operation_id,
        "found": true,
        "cleanup": cleanup,
        "terminal": snapshot,
    })
}

fn released_answer(operation: &str) -> Option<Value> {
    let retained = released_identity(operation)?;
    let cleanup = retained.get("cleanup")?.clone();
    let terminal = retained.get("terminal")?.clone();
    Some(json!({
        "operationId": operation,
        "found": true,
        "cleanup": cleanup,
        "terminal": terminal,
    }))
}

pub fn cleanup_reply(shared: &Arc<Shared>, operation: &str) -> Option<super::Result<()>> {`,
);

// 4. Regressions for the credit planner and the retained refusal answer.
rep(
  'credit tests',
  `    #[test]
    fn terminal_cleanup_leaves_track_retained_proofs() {`,
  `    #[test]
    fn pipe_input_credit_is_initial_then_exactly_replenished() {
        assert_eq!(credit_due(false, false, 0, 0), None);
        assert_eq!(credit_due(false, true, 10, 0), None);
        assert_eq!(
            credit_due(true, false, 0, 0),
            Some(super::STDIN_CREDIT_INITIAL)
        );
        assert_eq!(credit_due(true, true, 0, 0), None);
        assert_eq!(credit_due(true, true, 4, 0), Some(4));
        assert_eq!(credit_due(true, true, 4, 4), None);
        assert_eq!(credit_due(true, true, 9, 4), Some(5));
    }

    #[test]
    fn a_retained_terminal_answer_keeps_the_five_leaves_for_release_refusals() {
        let _serial = RELEASE_TEST_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        reset_released_replies();
        let leaves = json!({
            "termination": "observed", "jobEmptiness": "empty",
            "pendingIo": "none", "finalization": "complete", "certainty": "proved",
        });
        let reply = json!({
            "requestId": "r1", "found": true,
            "cleanup": leaves,
            "terminal": { "version": 1, "revision": 9, "cleanup": leaves },
        });
        retain_released_reply("op-refuse", "r1", reply);
        let answer = released_answer("op-refuse").expect("retained answer");
        assert_eq!(answer["found"], json!(true));
        assert_eq!(answer["cleanup"]["certainty"], json!("proved"));
        assert_eq!(answer["cleanup"]["finalization"], json!("complete"));
        assert_eq!(answer["terminal"]["revision"], json!(9));
        assert!(released_answer("op-missing").is_none());
    }

    #[test]
    fn terminal_cleanup_leaves_track_retained_proofs() {`,
);

fs.writeFileSync(p, t);
console.log('terminal stdin credit and retained answer applied');
