//! Validates the MSVC extension's imports and local data persistence.

use std::{fs, path::Path, process::Command};

use anyhow::{Context, ensure};

use crate::duckdb;

/// Checks the built extension with MSVC's import inspector and both CLIs.
pub fn check() -> anyhow::Result<()> {
    ensure!(
        cfg!(windows),
        "check-windows-extension requires Windows MSVC"
    );
    let extension =
        duckdb::workspace_root().join("build/release/extension/moraine/moraine.duckdb_extension");
    let imports = duckdb::command_output(
        Command::new("dumpbin")
            .args(["/dependents"])
            .arg(&extension),
    )?;
    check_imports(&imports)?;
    let built = duckdb::ensure_duckdb_cli()?;
    let released = duckdb::ensure_released_duckdb_cli(duckdb::duckdb_pin(), "windows_amd64")?;
    for cli in [built, released] {
        round_trip(&cli, &extension)?;
    }
    Ok(())
}

fn check_imports(imports: &str) -> anyhow::Result<()> {
    for library in imports.split_whitespace() {
        let name = library.to_ascii_lowercase();
        let dynamic_crt = Path::new(&name)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("dll"))
            && ["vcruntime", "msvcp", "msvcr", "ucrtbase", "api-ms-win-crt-"]
                .iter()
                .any(|prefix| name.starts_with(prefix));
        ensure!(!dynamic_crt, "extension imports the dynamic CRT: {library}");
    }
    Ok(())
}

fn sql_path(path: &Path) -> String {
    path.display()
        .to_string()
        .replace('\\', "/")
        .replace('\'', "''")
}

fn query(cli: &Path, sql: &str) -> anyhow::Result<String> {
    duckdb::command_output(Command::new(cli).args(["-unsigned", "-csv", "-noheader", "-c", sql]))
}

fn has_result(output: &str, expected: &str) -> bool {
    output.lines().any(|line| line.trim() == expected)
}

fn round_trip(cli: &Path, extension: &Path) -> anyhow::Result<()> {
    let root = std::env::temp_dir().join(format!("moraine-windows-smoke-{}", std::process::id()));
    fs::create_dir(&root).context("creating the Windows smoke-test directory")?;
    let attach = format!(
        "LOAD '{}'; ATTACH 'ducklake:moraine:{}' AS lake (DATA_PATH '{}');",
        sql_path(extension),
        sql_path(&root.join("catalog")),
        sql_path(&root.join("data")),
    );
    query(
        cli,
        &format!(
            "{attach} SET ducklake_default_data_inlining_row_limit = 0; \
             CREATE TABLE lake.t AS SELECT i, 'x' || i::VARCHAR AS value FROM range(5000) t(i); \
             DETACH lake;"
        ),
    )?;
    let actual = query(
        cli,
        &format!(
            "{attach} SELECT 'moraine-windows-smoke', count(*), sum(i), max(value) FROM lake.t;"
        ),
    )?;
    ensure!(
        has_result(&actual, "moraine-windows-smoke,5000,12497500,x999"),
        "fresh-process read returned {actual:?}"
    );
    let files = query(
        cli,
        &format!(
            "{attach} SELECT 'moraine-windows-files', count(*) FROM ducklake_list_files('lake', 't');"
        ),
    )?;
    ensure!(
        has_result(&files, "moraine-windows-files,1"),
        "expected one persisted Parquet file, got {files:?}"
    );
    fs::remove_dir_all(&root).context("removing the Windows smoke-test directory")?;
    println!(
        "ok: {} loaded the extension and read persisted local data",
        cli.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn result_rows_allow_diagnostics_but_require_the_exact_data() {
        let expected = "moraine-windows-smoke,5000,12497500,x999";
        let output = format!("WARNING:\r\nslow catalog open\r\n\r\n{expected}\n");
        assert!(has_result(&output, expected));
        assert!(!has_result(
            &output,
            "moraine-windows-smoke,4999,12497500,x999"
        ));
        assert!(!has_result(
            &format!("WARNING: expected {expected}\n"),
            expected
        ));
    }

    #[test]
    fn system_imports_do_not_require_a_dynamic_crt() {
        assert!(check_imports("KERNEL32.dll\nCRYPT32.dll\nWS2_32.dll").is_ok());
    }

    #[test]
    fn dynamic_crt_imports_are_refused_case_insensitively() {
        for library in [
            "VCRUNTIME140.dll",
            "VCRUNTIME140_1.dll",
            "MSVCP140.dll",
            "MSVCRT.dll",
            "ucrtbase.dll",
            "api-ms-win-crt-runtime-l1-1-0.dll",
        ] {
            let imports = format!("Image has the following dependencies:\n    {library}\n");
            assert!(check_imports(&imports).is_err(), "{library}");
        }
    }
}
