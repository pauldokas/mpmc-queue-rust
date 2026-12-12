//! Black-box subprocess tests for the `qctl` interactive shell.

use std::io::Write;
use std::process::{Command, Stdio};

fn run_qctl(script: &str) -> (bool, String, String) {
    let bin = env!("CARGO_BIN_EXE_qctl");
    let mut child = Command::new(bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn qctl");

    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(script.as_bytes()).expect("write stdin");
    }

    let output = child.wait_with_output().expect("wait qctl");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn qctl_full_command_protocol_and_exit() {
    let script = "\
help
create events 60
list
pub events hello world from qctl
sub events
stats events
exit
";
    let (ok, stdout, stderr) = run_qctl(script);
    assert!(ok, "qctl failed: stderr={stderr}");
    assert!(stdout.contains("mpmc-queue CLI (qctl)"), "stdout:\n{stdout}");
    assert!(
        stdout.contains("Created queue 'events' with TTL 60s"),
        "stdout:\n{stdout}"
    );
    assert!(stdout.contains("ACK create"), "stdout:\n{stdout}");
    assert!(stdout.contains("- events:"), "stdout:\n{stdout}");
    assert!(stdout.contains("Message enqueued."), "stdout:\n{stdout}");
    assert!(stdout.contains("ACK pub"), "stdout:\n{stdout}");
    assert!(stdout.contains("Started consumer "), "stdout:\n{stdout}");
    assert!(stdout.contains("=== Stats: events ==="), "stdout:\n{stdout}");
    assert!(stdout.contains("ACK stats"), "stdout:\n{stdout}");
    assert!(stdout.contains("ACK exit"), "stdout:\n{stdout}");
    assert!(stdout.contains("Bye!"), "stdout:\n{stdout}");
}

#[test]
fn qctl_quit_alias_and_eof_exit_cleanly() {
    let (ok_quit, out_quit, err_quit) = run_qctl("quit\n");
    assert!(ok_quit, "quit failed: {err_quit}");
    assert!(out_quit.contains("ACK exit"), "stdout:\n{out_quit}");
    assert!(out_quit.contains("Bye!"), "stdout:\n{out_quit}");

    let (ok_eof, out_eof, err_eof) = run_qctl("create q1\npub q1 msg\n");
    assert!(ok_eof, "eof failed: {err_eof}");
    assert!(
        out_eof.contains("Created queue 'q1' with TTL 600s"),
        "stdout:\n{out_eof}"
    );
    assert!(out_eof.contains("ACK create"), "stdout:\n{out_eof}");
    assert!(out_eof.contains("ACK pub"), "stdout:\n{out_eof}");
}
