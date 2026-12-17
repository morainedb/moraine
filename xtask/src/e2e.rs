//! The `e2e` task: builds and packages the extension beside the pinned
//! DuckDB CLI, and runs
//! `crates/moraine-duckdb/tests/duckdb_load.rs`,
//! `crates/moraine-duckdb/tests/ducklake_load.rs`, and the `test/sql`
//! sqllogictest files un-ignored against the real binaries and repository
//! DuckLake patch as a hard assertion.

use std::{path::Path, process::Command};

use anyhow::{Context, ensure};

use crate::{duckdb, ducklake_patch};

/// The single `#[ignore]`d integration test `e2e` un-ignores and runs by
/// exact name. Deleting or renaming it fails `e2e` instead of silently
/// matching zero tests.
const DUCKDB_LOAD_TEST_NAME: &str = "attach_lists_and_scans_through_real_duckdb";

/// The line DuckDB's runner prints when any file skipped, as one does when
/// its `require-env` is unmet or an extension download fails.
const SQLLOGIC_SKIP_SUMMARY: &str = "Skipped tests for the following reasons";

/// Builds Moraine and patched DuckLake, then runs every repository test
/// against those artifacts and the CLI the same build produces.
pub fn e2e() -> anyhow::Result<()> {
    let patched = ducklake_patch::prepare()?;
    println!(
        "ok: patched DuckLake checkout at {}",
        patched.source.display()
    );

    ducklake_patch::check_pin_sources(&duckdb::workspace_root(), &patched.source)?;

    let extension = duckdb::build_and_package_extension(&patched)?;
    println!("ok: packaged {}", extension.display());

    run_credential_bridge_tests()?;
    run_maintenance_retry_tests(&extension)?;
    run_maintenance_schedule_tests(&extension)?;
    run_maintenance_teardown_tests(&extension)?;

    let cli = duckdb::ensure_duckdb_cli()?;
    println!("ok: duckdb CLI at {}", cli.display());

    duckdb::run(Command::new("cargo").args(["test", "-p", "moraine-duckdb", "--release"]))?;

    let envs: &[(&str, &std::ffi::OsStr)] = &[
        ("MORAINE_DUCKDB_CLI", cli.as_os_str()),
        ("MORAINE_DUCKDB_EXT", extension.as_os_str()),
    ];

    duckdb::run_ignored_suite(
        "moraine-duckdb",
        "duckdb_load",
        true,
        &["--exact", DUCKDB_LOAD_TEST_NAME],
        envs,
    )?;
    println!("ok: real DuckDB loaded moraine_duckdb and drove attach/listing/scan");

    duckdb::run_ignored_suite("moraine-duckdb", "ducklake_load", true, &[], envs)?;
    println!(
        "ok: real DuckDB + ducklake attached through moraine:'s metadata catalog and read the lake"
    );

    run_sqllogictests(&extension)?;
    println!(
        "ok: over several connections — two DuckLake transactions raced over one lake, a commit \
         landed under an open reader without moving what it reads, and maintenance contended \
         with a held write transaction instead of deadlocking behind it"
    );

    Ok(())
}

/// Tests the native credential provider against the DuckDB just built.
fn run_credential_bridge_tests() -> anyhow::Result<()> {
    let root = duckdb::workspace_root();
    let library = root.join("build/release/src");
    let binary = root.join("target/s3-credentials-test");
    let compiler = duckdb::cpp_compilers()?.map_or("c++", |compilers| compilers.cxx);
    duckdb::run(
        Command::new(compiler)
            .args(["-std=c++17", "-I"])
            .arg(root.join("duckdb/src/include"))
            .arg("-I")
            .arg(root.join("crates/moraine-duckdb/cpp"))
            .arg(root.join("crates/moraine-duckdb/tests/cpp/s3_credentials.cpp"))
            .arg(root.join("crates/moraine-duckdb/cpp/s3_secret.cpp"))
            .arg("-L")
            .arg(&library)
            .args(["-lduckdb", "-pthread"])
            .arg(format!("-Wl,-rpath,{}", library.display()))
            .arg("-o")
            .arg(&binary),
    )?;
    duckdb::run(&mut Command::new(binary))
}

/// Exercises maintenance retries, rollback, and table isolation on a real
/// catalog.
fn run_maintenance_retry_tests(extension: &Path) -> anyhow::Result<()> {
    let root = duckdb::workspace_root();
    let library = root.join("build/release/src");
    let binary = root.join("target/maintenance-retry-test");
    let compiler = duckdb::cpp_compilers()?.map_or("c++", |compilers| compilers.cxx);
    duckdb::run(
        Command::new(compiler)
            .args(["-std=c++17", "-I"])
            .arg(root.join("duckdb/src/include"))
            .arg(root.join("crates/moraine-duckdb/tests/cpp/maintenance_retry.cpp"))
            .arg("-L")
            .arg(&library)
            .args(["-lduckdb", "-pthread"])
            .arg(format!("-Wl,-rpath,{}", library.display()))
            .arg("-o")
            .arg(&binary),
    )?;
    duckdb::run(Command::new(binary).arg(extension))
}

/// Exercises the classified timer against durable progress in a live attach.
fn run_maintenance_schedule_tests(extension: &Path) -> anyhow::Result<()> {
    let root = duckdb::workspace_root();
    let library = root.join("build/release/src");
    let binary = root.join("target/maintenance-schedule-test");
    let compiler = duckdb::cpp_compilers()?.map_or("c++", |compilers| compilers.cxx);
    duckdb::run(
        Command::new(compiler)
            .args(["-std=c++17", "-I"])
            .arg(root.join("duckdb/src/include"))
            .arg(root.join("crates/moraine-duckdb/tests/cpp/maintenance_schedule.cpp"))
            .arg("-L")
            .arg(&library)
            .args(["-lduckdb", "-pthread"])
            .arg(format!("-Wl,-rpath,{}", library.display()))
            .arg("-o")
            .arg(&binary),
    )?;
    duckdb::run(Command::new(binary).arg(extension))
}

/// Exercises a database torn down on the maintenance thread, under a pass
/// that outlived every host reference to it.
fn run_maintenance_teardown_tests(extension: &Path) -> anyhow::Result<()> {
    let root = duckdb::workspace_root();
    let library = root.join("build/release/src");
    let binary = root.join("target/maintenance-teardown-test");
    let compiler = duckdb::cpp_compilers()?.map_or("c++", |compilers| compilers.cxx);
    duckdb::run(
        Command::new(compiler)
            .args(["-std=c++17", "-I"])
            .arg(root.join("duckdb/src/include"))
            .arg(root.join("crates/moraine-duckdb/tests/cpp/maintenance_teardown.cpp"))
            .arg("-L")
            .arg(&library)
            .args(["-lduckdb", "-pthread"])
            .arg(format!("-Wl,-rpath,{}", library.display()))
            .arg("-o")
            .arg(&binary),
    )?;
    duckdb::run(Command::new(binary).arg(extension))
}

/// Builds and packages the extension without running the suites, and
/// prints the loadable's path last: for a build that links a wrapping crate
/// and runs its own tests against the artifact.
pub fn build_extension() -> anyhow::Result<()> {
    let patched = ducklake_patch::prepare()?;
    let extension = duckdb::build_and_package_extension(&patched)?;
    println!("{}", extension.display());

    Ok(())
}

/// Runs `test/sql/*.test` through DuckDB's own sqllogictest runner, built
/// alongside the extension.
///
/// This is the one harness that gives **several connections over one DuckDB
/// instance**, which the CLI cannot: two overlapping DuckLake transactions
/// against one attached lake are the only way to make DuckLake's commit
/// retry loop run against moraine. The runner loads the extension by path,
/// so it exercises the same artifact the CLI suites do.
fn run_sqllogictests(extension: &Path) -> anyhow::Result<()> {
    let root = duckdb::workspace_root();
    let runner = root.join("build/release/test/unittest");
    ensure!(
        runner.exists(),
        "the sqllogictest runner is missing at {}; `make release` builds it \
         alongside the extension",
        runner.display()
    );

    let extension_dir = root.join("target/duckdb-extensions");
    let output = Command::new(&runner)
        .arg("--test-dir")
        .arg(&root)
        // The runner roots its per-test scratch at the working directory,
        // which is the repository: keep it under `target/` and reap it, or a
        // run leaves stores and data files behind in the tree.
        .arg("--temp-dir-root")
        .arg(root.join("target/duckdb-unittest-tempdir"))
        .args(["--temp-dir-destroy", "always"])
        .arg("test/sql/*")
        .env("MORAINE_DUCKDB_EXT", extension.as_os_str())
        .env("MORAINE_EXTENSION_DIR", extension_dir.as_os_str())
        .output()
        .with_context(|| format!("spawning {}", runner.display()))?;

    print!("{}", String::from_utf8_lossy(&output.stdout));
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    ensure!(output.status.success(), "the sqllogictest suite failed");

    check_sqllogic_summary(
        &String::from_utf8_lossy(&output.stdout),
        sqllogic_files(&root.join("test/sql"))?,
    )
}

/// The sqllogictest files under `dir`: every file whose extension starts
/// with `test`, which is what the runner's `test/sql/*` glob executes.
fn sqllogic_files(dir: &Path) -> anyhow::Result<usize> {
    let mut count = 0;
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension.to_string_lossy().starts_with("test"))
        {
            count += 1;
        }
    }
    ensure!(count > 0, "no sqllogictest files under {}", dir.display());
    Ok(count)
}

/// Fails unless the runner passed exactly `files` test cases and skipped
/// none. A skipped file reports no passing case and no failure, so it would
/// otherwise look like a pass.
fn check_sqllogic_summary(stdout: &str, files: usize) -> anyhow::Result<()> {
    ensure!(
        !stdout.contains(SQLLOGIC_SKIP_SUMMARY),
        "the sqllogictest runner skipped a file. Got:\n{stdout}"
    );
    let cases = stdout
        .lines()
        .find(|line| line.starts_with("All tests passed"))
        .and_then(|line| line.split_once(" test case"))
        .and_then(|(before, _)| before.rsplit(' ').next())
        .and_then(|count| count.parse::<usize>().ok())
        .with_context(|| {
            format!("the sqllogictest runner reported no `All tests passed` line. Got:\n{stdout}")
        })?;
    ensure!(
        cases == files,
        "test/sql holds {files} files but the runner passed {cases} test cases. Got:\n{stdout}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const PASSED: &str = "All tests passed (1812 assertions in 11 test cases)\n";

    /// Every file counts, and a skipped one fails even when the rest passed.
    #[test]
    fn a_sqllogictest_run_must_pass_every_file_and_skip_none() {
        check_sqllogic_summary(PASSED, 11).unwrap();

        let fewer = check_sqllogic_summary(PASSED, 12).unwrap_err();
        assert!(fewer.to_string().contains("12 files"), "{fewer}");

        let skipped = format!("{SQLLOGIC_SKIP_SUMMARY}:\n  MORAINE_DUCKDB_EXT: 1\n{PASSED}");
        check_sqllogic_summary(&skipped, 11).unwrap_err();

        check_sqllogic_summary("test cases: 11 | 11 passed\n", 11).unwrap_err();
    }

    /// Only the runner's own files count toward the expected total.
    #[test]
    fn sqllogictest_files_are_those_the_runner_executes() {
        let dir = std::env::temp_dir().join(format!("xtask-sqllogic-files-{}", std::process::id()));
        let empty = dir.join("empty");
        std::fs::create_dir_all(&empty).unwrap();
        for name in ["a.test", "b.test_slow", "README.md"] {
            std::fs::write(dir.join(name), "").unwrap();
        }

        assert_eq!(sqllogic_files(&dir).unwrap(), 2);
        sqllogic_files(&empty).unwrap_err();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
