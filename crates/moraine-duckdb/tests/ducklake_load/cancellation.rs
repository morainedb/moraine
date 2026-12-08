//! Interrupting a statement, or its `max_execution_time` passing, cancels the
//! metadata read or commit it is blocked in.
//!
//! DuckLake issues its metadata SQL on a connection it creates and never
//! hands out, so that context's own interrupt flag is one nobody can set.
//! The registered metadata manager records the driving context on it, and a
//! read blocked in the core polls that instead — without the hop a blocked
//! read could only end by finishing. A commit cancelled once it has begun may
//! still land, so it reports an unknown outcome and keeps its files.

use std::{
    io::{self, BufRead, BufReader, Read, Write},
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    time::{Duration, Instant},
};

use crate::helpers::*;

/// How long an armed fault stalls: far longer than cancellation needs, so a
/// statement that ends early can only have observed the interrupt. The
/// statement deadline is an hour, so nothing else can end the call first.
const STALL: Duration = Duration::from_mins(1);

/// How long the session is given to report the cancelled call.
const DEADLINE: Duration = Duration::from_secs(20);

struct Session(Child);

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn interrupting_a_statement_cancels_the_metadata_read_it_blocked_on() {
    let store = TempDir::new("cancel-read-store");
    let data = TempDir::new("cancel-read-data");
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT); INSERT INTO lake.main.t VALUES (1);",
    );

    let mut session = Session(
        cli_command()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to spawn duckdb CLI"),
    );
    let output = read_lines(session.0.stdout.take().expect("piped stdout"));

    // Attach and read once unstalled, so the arming below lands on the read
    // the interrupt is aimed at rather than on a reader still warming up.
    write_statements(
        &mut session,
        &format!(
            "SET threads=1;\n{}\nATTACH 'ducklake:moraine:{}' AS lake (DATA_PATH '{}');\n\
             SELECT count(*) FROM lake.main.t;\nSELECT 'warm';\n",
            load_statement(),
            store.path().display(),
            data.path().display(),
        ),
    );
    wait_for_line(&output, "warm", DEADLINE).expect("wait for warm-up");

    write_statements(
        &mut session,
        &format!(
            "CALL moraine_fault_stall_next_read({});\nSELECT count(*) FROM lake.main.t;\n",
            STALL.as_millis(),
        ),
    );
    // The stall is the first thing the read awaits, so it is blocked well
    // inside this wait.
    std::thread::sleep(Duration::from_secs(2));

    let interrupted_at = Instant::now();
    assert!(
        Command::new("kill")
            .args(["-INT", &session.0.id().to_string()])
            .status()
            .expect("failed to signal the session")
            .success()
    );

    drop(session.0.stdin.take());
    let status = wait_for_exit(&mut session);
    assert!(
        interrupted_at.elapsed() < STALL / 2,
        "the session outlasted the stall, so the interrupt never reached the blocked read"
    );
    // The shell reports an interrupted statement by its exit status rather
    // than a message, and `Some(1)` is an error exit: a session killed by
    // the signal would carry no code at all.
    assert_eq!(
        status.code(),
        Some(1),
        "the interrupted session must exit on the failed statement"
    );

    let remainder = output
        .into_iter()
        .map(|line| line.expect("read session output"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        remainder.contains(&STALL.as_millis().to_string()),
        "the arming never ran: {remainder}"
    );
    assert!(
        !remainder.contains("count_star()"),
        "the stalled read answered instead of being cancelled: {remainder}"
    );
}

/// How long a deadline-driven statement may run before the stalled call is
/// cancelled: long enough for the statement to reach the stall first.
const EXECUTION_TIME: Duration = Duration::from_secs(3);

/// A read blocked in the core honors `max_execution_time`, which DuckDB
/// itself enforces only where its own operators check in.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_stalled_read_ends_at_the_execution_deadline() {
    let store = TempDir::new("deadline-read-store");
    let data = TempDir::new("deadline-read-data");
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT); INSERT INTO lake.main.t VALUES (1);",
    );

    let started = Instant::now();
    let output = run_ducklake_sql_expect_err(
        store.path(),
        data.path(),
        &format!(
            "SET max_execution_time = {};\n\
             CALL moraine_fault_stall_next_read({});\n\
             SELECT count(*) FROM lake.main.t;",
            EXECUTION_TIME.as_millis(),
            STALL.as_millis(),
        ),
    );
    assert!(
        started.elapsed() < STALL / 2,
        "the session outlasted the stall, so the deadline never reached the blocked read"
    );
    assert!(
        output.contains("INTERRUPT Error"),
        "the read must end as interrupted: {output}"
    );
    assert!(
        !output.contains("count_star()"),
        "the stalled read answered instead of being cancelled: {output}"
    );
}

/// The deadline passes after the commit has begun, so the statement reports
/// the outcome as unknown rather than a plain interrupt and the Parquet it
/// wrote stays on disk. The stall precedes the submit, so nothing landed.
/// An autocommit commits after its statement's deadline is cleared, so the
/// commit under test is an explicit `COMMIT`.
#[test]
#[ignore = "needs the built DuckDB CLI and packaged Moraine extension"]
fn a_commit_cancelled_at_the_execution_deadline_reports_an_unknown_outcome() {
    let store = TempDir::new("deadline-commit-store");
    let data = TempDir::new("deadline-commit-data");
    run_ducklake_sql(
        store.path(),
        data.path(),
        "CREATE TABLE lake.main.t(a BIGINT);",
    );
    assert!(parquet_files_under(data.path()).is_empty());

    let started = Instant::now();
    let output = run_ducklake_sql_expect_err(
        store.path(),
        data.path(),
        &format!(
            "SET ducklake_default_data_inlining_row_limit = 0;\n\
             SET max_execution_time = {};\n\
             CALL moraine_fault_stall_next_commit({});\n\
             BEGIN;\n\
             INSERT INTO lake.main.t SELECT range FROM range(1000);\n\
             COMMIT;",
            EXECUTION_TIME.as_millis(),
            STALL.as_millis(),
        ),
    );
    assert!(
        started.elapsed() < STALL / 2,
        "the session outlasted the stall, so the deadline never reached the blocked commit"
    );
    assert!(
        output.contains("DuckLake commit outcome unknown; files retained for reconciliation"),
        "the cancelled commit must report an unknown outcome: {output}"
    );

    let files = parquet_files_under(data.path());
    assert_eq!(
        files.len(),
        1,
        "the Parquet the insert wrote must survive the unknown outcome: {files:?}"
    );

    // The stall held the commit before it submitted, so cancellation dropped
    // it and no snapshot references the retained file.
    let rows = csv_rows(&run_ducklake_sql(
        store.path(),
        data.path(),
        "SELECT count(*) FROM lake.main.t;",
    ));
    assert_eq!(rows, vec![vec!["0".to_string()]]);
}

fn write_statements(session: &mut Session, sql: &str) {
    let input = session.0.stdin.as_mut().expect("piped stdin");
    input.write_all(sql.as_bytes()).expect("write statements");
    input.flush().expect("flush statements");
}

fn read_lines(output: impl Read + Send + 'static) -> Receiver<io::Result<String>> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    receiver
}

fn wait_for_line(
    output: &Receiver<io::Result<String>>,
    marker: &str,
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        let line = output
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| io::Error::new(io::ErrorKind::TimedOut, error))??;
        if line.trim() == marker {
            return Ok(());
        }
    }
}

#[test]
#[cfg(unix)]
fn silent_output_obeys_the_warmup_deadline() {
    let (reader, writer) = std::os::unix::net::UnixStream::pair().unwrap();
    let output = read_lines(reader);
    let start = Instant::now();
    let error = wait_for_line(&output, "warm", Duration::from_millis(20)).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(start.elapsed() < Duration::from_secs(2));
    drop(writer);
}

fn wait_for_exit(session: &mut Session) -> std::process::ExitStatus {
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(status) = session.0.try_wait().expect("poll the session") {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "the session never ended: the interrupt did not reach the blocked read"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}
