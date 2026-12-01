#![cfg(windows)]

//! Checks the additive raw-command-line seam against a real owned child.
//!
//! The fixture prints each received argument as exact UTF-16 units, so these
//! tests observe what the child parser actually produced rather than trusting a
//! quoting helper. No cmd.exe is involved: cmd quoting is a separate, still
//! unproved layer.

use std::ffi::OsString;
use std::path::PathBuf;
use std::time::Duration;

use ownership_core::{Environment, ReadOutcome};
use ownership_worker::{Operation, OperationSpec, StdinMode};

fn fixture() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_node-repl-io-worker-fixture"))
}

fn dump_line(arg: &str) -> String {
    let units: Vec<u16> = arg.encode_utf16().collect();
    let mut line = format!("{}:", units.len());
    for unit in units {
        line.push_str(&format!("{unit:04x}"));
    }
    line.push('\n');
    line
}

fn read_dump(operation: &mut Operation) -> String {
    let mut stdout = operation.stdout.take().expect("stdout pipe");
    let mut collected = Vec::new();
    loop {
        match Operation::read(&mut stdout, 65_536, Duration::from_millis(500)).expect("read") {
            ReadOutcome::Data(bytes) => collected.extend_from_slice(&bytes),
            ReadOutcome::Eof => break,
            ReadOutcome::Timeout => {}
        }
    }
    assert!(
        operation.observe_empty(Duration::from_secs(10)),
        "the raw-line child must leave its Job empty"
    );
    String::from_utf8(collected).expect("utf8 dump")
}

fn raw_spec(line: String) -> OperationSpec {
    OperationSpec {
        executable: fixture(),
        args: Vec::new(),
        command_line: Some(OsString::from(line)),
        cwd: None,
        environment: Environment::Inherited,
        stdin: StdinMode::Closed,
        reference: None,
        deadline_ms: None,
        console_code_page: None,
    }
}

#[test]
fn a_raw_line_reaches_the_owned_child_exactly() {
    let line = format!(
        "\"{}\" argv plain \"a b\" \"\" \"a\\\"b\" 100% caret^ \"trail\\\\\" \u{1F600}",
        fixture().display()
    );
    let mut operation = Operation::spawn(raw_spec(line)).expect("spawn");
    let observed = read_dump(&mut operation);
    let expected: String = [
        "plain",
        "a b",
        "",
        "a\"b",
        "100%",
        "caret^",
        "trail\\",
        "\u{1F600}",
    ]
    .iter()
    .map(|arg| dump_line(arg))
    .collect();
    assert_eq!(observed, expected);
    assert_eq!(operation.exit_code().expect("exit"), Some(0));
}

#[test]
fn the_existing_argv_path_produces_the_same_argv() {
    let args: Vec<OsString> = [
        "argv",
        "plain",
        "a b",
        "",
        "a\"b",
        "100%",
        "caret^",
        "trail\\",
        "\u{1F600}",
    ]
    .iter()
    .map(OsString::from)
    .collect();
    let mut operation = Operation::spawn(OperationSpec {
        executable: fixture(),
        args,
        command_line: None,
        cwd: None,
        environment: Environment::Inherited,
        stdin: StdinMode::Closed,
        reference: None,
        deadline_ms: None,
        console_code_page: None,
    })
    .expect("spawn");
    let observed = read_dump(&mut operation);
    let expected: String = [
        "plain",
        "a b",
        "",
        "a\"b",
        "100%",
        "caret^",
        "trail\\",
        "\u{1F600}",
    ]
    .iter()
    .map(|arg| dump_line(arg))
    .collect();
    assert_eq!(
        observed, expected,
        "the argv serializer must stay unchanged"
    );
}

#[test]
fn a_raw_line_child_stays_in_the_per_operation_job() {
    let line = format!("\"{}\" sentinel", fixture().display());
    let operation = Operation::spawn(raw_spec(line)).expect("spawn");
    std::thread::sleep(Duration::from_millis(100));
    assert!(!operation.has_exited());
    operation.terminate().expect("terminate owned Job");
    assert!(operation.observe_empty(Duration::from_secs(10)));
}

#[test]
fn invalid_raw_lines_are_refused_before_launch() {
    let mut both = raw_spec(format!("\"{}\" argv", fixture().display()));
    both.args = vec![OsString::from("argv")];
    assert_eq!(
        Operation::spawn(both).err().expect("args + raw").code(),
        "NATIVE_INVALID_ARGUMENT"
    );
    assert_eq!(
        Operation::spawn(raw_spec(String::new()))
            .err()
            .expect("empty")
            .code(),
        "NATIVE_INVALID_ARGUMENT"
    );
    assert_eq!(
        Operation::spawn(raw_spec("a\0b".to_string()))
            .err()
            .expect("nul")
            .code(),
        "NATIVE_INVALID_ARGUMENT"
    );
    let over = "x".repeat(ownership_worker::MAX_COMMAND_LINE_UNITS + 1);
    assert_eq!(
        Operation::spawn(raw_spec(over)).err().expect("over").code(),
        "NATIVE_CAPACITY_EXCEEDED"
    );
}
