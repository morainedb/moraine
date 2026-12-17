//! Shared DuckDB plumbing for xtask commands: downloading and caching the
//! pinned CLI, and building the loadable `.duckdb_extension` through
//! DuckDB's own extension toolchain (`make release`).

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::OnceLock,
};

use anyhow::{Context, bail, ensure};

use crate::ducklake_patch;

/// The DuckDB versions manifest, read once so every consumer sees one
/// copy.
fn duckdb_versions_manifest() -> &'static str {
    static MANIFEST: OnceLock<String> = OnceLock::new();
    MANIFEST.get_or_init(|| {
        fs::read_to_string(workspace_root().join(".github/duckdb-versions")).unwrap_or_default()
    })
}

/// The manifest's content lines, comments and blanks dropped, newest
/// first.
fn manifest_entries() -> impl Iterator<Item = &'static str> {
    duckdb_versions_manifest()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
}

/// Whether `version` names a DuckDB release ref: a `v` and a tag body
/// opening on a digit. No shape beyond that, so a prerelease is a release
/// like any other.
pub fn is_release(version: &str) -> bool {
    version.strip_prefix('v').is_some_and(|body| {
        body.starts_with(|character: char| character.is_ascii_digit())
            && !body.contains(char::is_whitespace)
    })
}

/// Every DuckDB release moraine builds for, newest first, as
/// `.github/duckdb-versions` lists them.
pub fn supported_duckdb_versions() -> Vec<String> {
    manifest_entries()
        .filter_map(|entry| entry.split_whitespace().next())
        .map(str::to_owned)
        .collect()
}

/// The `(submodule path, commit)` pins the primary entry carries — the
/// two submodules the local build compiles against. Empty for any entry
/// but the first: CI checks DuckDB out by tag for those and never touches
/// a submodule.
pub fn primary_submodule_pins() -> Vec<(String, String)> {
    manifest_entries()
        .next()
        .into_iter()
        .flat_map(str::split_whitespace)
        .skip(1)
        .filter_map(|pin| pin.split_once('='))
        .map(|(path, commit)| (path.to_owned(), commit.to_owned()))
        .collect()
}

/// The primary DuckDB pin: the version the `duckdb` and
/// `extension-ci-tools` submodules sit on, that the extension is built
/// against locally, and whose CLI xtask downloads to load the artifact.
/// The first entry of `.github/duckdb-versions`.
///
/// An empty manifest yields an empty string, which every consumer then
/// fails on with its own message — `check-pins` first among them.
pub fn duckdb_pin() -> &'static str {
    manifest_entries()
        .next()
        .and_then(|entry| entry.split_whitespace().next())
        .unwrap_or_default()
}

/// Where DuckDB publishes a release's assets.
const DUCKDB_RELEASE_BASE_URL: &str = "https://github.com/duckdb/duckdb/releases/download";

/// Runs `cmd`, failing with its exact invocation and exit status if it
/// didn't succeed. Stdio is inherited, so the child's own output (e.g.
/// `curl`'s error text) reaches the caller.
pub fn run(cmd: &mut Command) -> anyhow::Result<()> {
    let status = cmd.status().with_context(|| format!("spawning {cmd:?}"))?;
    ensure!(status.success(), "{cmd:?} exited with {status}");
    Ok(())
}

/// The GCC 14 executables used for Linux C++ builds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CppCompilers {
    /// C compiler executable.
    pub c: &'static str,
    /// C++ compiler executable.
    pub cxx: &'static str,
}

fn select_linux_gcc14(mut available: impl FnMut(&str) -> bool) -> Option<CppCompilers> {
    [("gcc-14", "g++-14"), ("gcc14-gcc", "gcc14-g++")]
        .into_iter()
        .find(|(c, cxx)| available(c) && available(cxx))
        .map(|(c, cxx)| CppCompilers { c, cxx })
}

/// Resolves the compiler pair for a DuckDB C++ build.
///
/// Linux uses the same GCC 14 generation as DuckLake's extension pipeline.
/// Other platforms retain their native compiler.
pub fn cpp_compilers() -> anyhow::Result<Option<CppCompilers>> {
    if !cfg!(target_os = "linux") {
        return Ok(None);
    }

    let available = |executable: &str| {
        Command::new(executable)
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    };
    select_linux_gcc14(available).map(Some).context(
        "GCC 14 is required for Linux C++ builds; install `gcc-14 g++-14` (Debian/Ubuntu) or \
         `gcc14 gcc14-c++` (Amazon Linux)",
    )
}

/// Runs one package's `#[ignore]`d test target with `envs` set, echoing
/// both output streams. The run must succeed and report as many passed
/// tests as the harness lists for the same arguments: a filter matching
/// nothing still exits 0 ("0 passed"), which would let a deleted or
/// renamed test pass vacuously.
pub fn run_ignored_suite(
    package: &str,
    test_target: &str,
    release: bool,
    extra_args: &[&str],
    envs: &[(&str, &std::ffi::OsStr)],
) -> anyhow::Result<()> {
    let command = |list: bool| {
        let mut command = Command::new("cargo");
        command.args(["test", "-p", package]);
        if release {
            command.arg("--release");
        }
        command.args(["--test", test_target, "--", "--ignored"]);
        if list {
            command.arg("--list");
        }
        command.args(extra_args);
        for (key, value) in envs {
            command.env(key, value);
        }
        command
    };

    let listing = command(true)
        .output()
        .with_context(|| format!("listing the {test_target} integration tests"))?;
    ensure!(
        listing.status.success(),
        "listing the {test_target} integration tests failed:\n{}",
        String::from_utf8_lossy(&listing.stderr)
    );
    let listed = listed_tests(&String::from_utf8_lossy(&listing.stdout));
    ensure!(
        !listed.is_empty(),
        "{test_target} lists no #[ignore]d test for these arguments; a test may have been \
         deleted, renamed, or its #[ignore] removed"
    );

    let output = command(false)
        .output()
        .with_context(|| format!("spawning the {test_target} integration test"))?;
    // Stdio isn't inherited (unlike `run`), so the summary can be checked
    // below; echo both streams so failures stay visible on the console.
    print!("{}", String::from_utf8_lossy(&output.stdout));
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    ensure!(
        output.status.success(),
        "{test_target} integration test failed"
    );
    check_ran_every_listed(
        test_target,
        listed.len(),
        &String::from_utf8_lossy(&output.stdout),
    )
}

/// The tests a libtest binary lists with `--list`: one `<name>: test` line
/// each.
pub fn listed_tests(list_output: &str) -> Vec<String> {
    list_output
        .lines()
        .filter_map(|line| line.strip_suffix(": test"))
        .map(str::to_owned)
        .collect()
}

/// The passed count on libtest's `test result:` line, if the output has
/// one.
pub fn passed_count(stdout: &str) -> Option<u64> {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("test result:"))
        .and_then(|summary| summary.split_once(" passed"))
        .and_then(|(before, _)| before.rsplit(' ').next())
        .and_then(|count| count.parse().ok())
}

/// Fails unless `stdout` reports exactly `listed` passed tests.
pub fn check_ran_every_listed(
    test_target: &str,
    listed: usize,
    stdout: &str,
) -> anyhow::Result<()> {
    let passed = passed_count(stdout)
        .with_context(|| format!("{test_target} reported no `test result:` line:\n{stdout}"))?;
    ensure!(
        passed == listed as u64,
        "{test_target} listed {listed} tests but {passed} passed; a test was filtered out or \
         skipped. Got:\n{stdout}"
    );
    Ok(())
}

pub fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..")
}

/// Cache root for the downloaded CLI, gitignored (`/target`) and never
/// committed.
///
/// Cache root for `INSTALL ducklake`-style downloaded extensions,
/// gitignored under `target/`.
pub fn extension_install_directory() -> PathBuf {
    workspace_root().join("target/duckdb-extensions")
}

fn cli_binary_name() -> &'static str {
    if cfg!(target_os = "windows") {
        "duckdb.exe"
    } else {
        "duckdb"
    }
}

/// The CLI for the primary pin: the one `make release` builds beside the
/// extension, verified to report the pinned version.
///
/// Built rather than downloaded: the build stamps the pinned version
/// string, which is what decides whether the extension loads at all.
/// Callers build the extension first.
pub fn ensure_duckdb_cli() -> anyhow::Result<PathBuf> {
    let cli = workspace_root()
        .join("build/release")
        .join(cli_binary_name());
    ensure!(
        cli.exists(),
        "the DuckDB {} CLI is missing at {}; it is built alongside the extension, so run \
         `cargo xtask e2e` (or `make release`) first",
        duckdb_pin(),
        cli.display()
    );
    let reported =
        command_output(Command::new(&cli).args(["-csv", "-noheader", "-c", "SELECT version();"]))?;
    ensure!(
        reported.trim() == duckdb_pin(),
        "{} reports DuckDB {}, but .github/duckdb-versions pins {}; rebuild with \
         `cargo xtask e2e`",
        cli.display(),
        reported.trim(),
        duckdb_pin()
    );
    Ok(cli)
}

/// The published CLI for `version` on `platform`, downloaded into
/// `target/duckdb-cli/<version>/<platform>/` and cached there.
///
/// The engine a user loads a published build into. Its reported version is
/// checked on every call, which also stands in for a checksum: DuckDB
/// publishes none alongside its releases.
pub fn ensure_released_duckdb_cli(version: &str, platform: &str) -> anyhow::Result<PathBuf> {
    ensure!(
        supported_duckdb_versions()
            .iter()
            .any(|supported| supported == version),
        "DuckDB {version} is not listed in .github/duckdb-versions, so this repository \
         publishes no build for it"
    );

    let directory = workspace_root()
        .join("target/duckdb-cli")
        .join(version)
        .join(platform);
    let cli = directory.join(cli_binary_name());
    if !cli.exists() {
        unpack_released_duckdb_cli(version, platform, &directory, &cli)?;
    }

    let reported = command_output(Command::new(&cli).args([
        "-csv",
        "-noheader",
        "-c",
        "SELECT version();",
    ]))
    .with_context(|| {
        format!(
            "running the published CLI for {platform}, which only a machine of that platform can do"
        )
    })?;
    ensure!(
        reported.trim() == version,
        "the published CLI at {} reports DuckDB {}, not the {version} it was downloaded for",
        cli.display(),
        reported.trim()
    );
    Ok(cli)
}

/// Downloads the release asset and leaves the CLI at `cli`. The unpack
/// stages elsewhere and renames, so a partial one never looks cached.
fn unpack_released_duckdb_cli(
    version: &str,
    platform: &str,
    directory: &Path,
    cli: &Path,
) -> anyhow::Result<()> {
    fs::create_dir_all(directory).with_context(|| format!("creating {}", directory.display()))?;
    let asset = cli_asset(platform);
    let archive = directory.join(&asset);
    download(
        &format!("{DUCKDB_RELEASE_BASE_URL}/{version}/{asset}"),
        &archive,
    )?;

    let staged = directory.join("staged");
    if staged.exists() {
        fs::remove_dir_all(&staged).with_context(|| format!("clearing {}", staged.display()))?;
    }
    fs::create_dir_all(&staged).with_context(|| format!("creating {}", staged.display()))?;
    run(Command::new("tar")
        .arg("-xzf")
        .arg(&archive)
        .arg("-C")
        .arg(&staged))?;

    let unpacked = staged.join(cli_binary_name());
    ensure!(
        unpacked.exists(),
        "{asset} unpacked without a {} in it",
        cli_binary_name()
    );
    fs::rename(&unpacked, cli).with_context(|| format!("moving the CLI to {}", cli.display()))?;
    let _ = fs::remove_dir_all(&staged);
    let _ = fs::remove_file(&archive);
    make_executable(cli)?;
    Ok(())
}

/// `path` as the content of a DuckDB string literal: forward slashes, which
/// DuckDB takes on every platform, no `\\?\` verbatim prefix, which it does
/// not, and quotes doubled.
pub fn sql_path(path: &Path) -> String {
    let text = path.display().to_string();
    let text = text
        .strip_prefix(r"\\?\UNC\")
        .map(|rest| format!(r"\\{rest}"))
        .or_else(|| text.strip_prefix(r"\\?\").map(str::to_owned))
        .unwrap_or(text);
    text.replace('\\', "/").replace('\'', "''")
}

/// The release asset carrying the CLI for `platform`. DuckDB spells its
/// assets with hyphens where a platform string uses underscores.
fn cli_asset(platform: &str) -> String {
    format!("duckdb-cli-{}.tar.gz", platform.replace('_', "-"))
}

/// Builds the extension through DuckDB's extension toolchain (`make
/// release`) and returns the path to the loadable `.duckdb_extension`. The
/// toolchain statically links DuckDB, links moraine's Rust core and the
/// patched DuckLake, and writes the metadata footer. Requires `ninja` on
/// PATH (the toolchain generator).
pub fn build_and_package_extension(
    bundled: &ducklake_patch::PatchedDuckLake,
) -> anyhow::Result<PathBuf> {
    run_extension_make(bundled, "release")?;
    let artifact =
        workspace_root().join("build/release/extension/moraine/moraine.duckdb_extension");
    ensure!(
        artifact.exists(),
        "`make release` finished but the loadable extension is missing at {}",
        artifact.display()
    );
    Ok(artifact)
}

/// Generates the release compilation database without building the extension.
pub fn configure_extension(bundled: &ducklake_patch::PatchedDuckLake) -> anyhow::Result<()> {
    run_extension_make(bundled, "configure-cpp")
}

fn run_extension_make(
    bundled: &ducklake_patch::PatchedDuckLake,
    target: &str,
) -> anyhow::Result<()> {
    // Stamp the artifact with the pinned DuckDB version explicitly.
    let override_describe = format!("OVERRIDE_GIT_DESCRIBE={}", duckdb_pin());
    // The bundled DuckLake: the prepared checkout instead of a fetch, and
    // its `roaring` dependency through the prepared vcpkg.
    let vcpkg_toolchain = format!(
        "VCPKG_TOOLCHAIN_PATH={}",
        bundled.vcpkg_toolchain().display()
    );
    let compilers = cpp_compilers()?;
    let mut extension_flags = match &compilers {
        Some(compilers) => format!(
            "-DDUCKLAKE_PATCH_SOURCE={} -DCMAKE_C_COMPILER={} -DCMAKE_CXX_COMPILER={}",
            recipe_path(&bundled.source),
            compilers.c,
            compilers.cxx
        ),
        None => format!("-DDUCKLAKE_PATCH_SOURCE={}", recipe_path(&bundled.source)),
    };
    // A wrapping crate's manifest, when a build links one in place of the
    // open core; the cmake tree calls its load hook.
    if let Some(manifest) = std::env::var_os("MORAINE_ENTERPRISE_MANIFEST") {
        let manifest = std::path::absolute(&manifest)
            .with_context(|| format!("resolving {}", Path::new(&manifest).display()))?;
        extension_flags.push_str(" -DMORAINE_ENTERPRISE_MANIFEST=");
        extension_flags.push_str(&recipe_path(&manifest));
    }
    // CMake clears its cache and reconfigures when an existing build tree
    // changes compiler. That internal reconfigure drops the extension-config
    // argument, so run the idempotent Make target again to restore it. A fresh
    // build makes the second invocation a no-op.
    for _ in 0..2 {
        let mut build = Command::new("make");
        build
            .args([target, "GEN=ninja", &override_describe, &vcpkg_toolchain])
            .arg(format!("EXT_FLAGS={extension_flags}"))
            .current_dir(workspace_root());
        if let Some(compilers) = &compilers {
            build.env("CC", compilers.c).env("CXX", compilers.cxx);
        }
        run(&mut build)?;
    }
    Ok(())
}

/// The path as a `make` recipe argument renders it: on Windows a backslash
/// is an escape the recipe's shell eats before `CMake` sees the argument.
fn recipe_path(path: &Path) -> String {
    path.display().to_string().replace('\\', "/")
}

/// Downloads `url` to `dest` via the system `curl`, removing any partial
/// file on failure. Fails with a message naming the URL and hinting at
/// connectivity issues when offline; curl's own diagnostics still reach
/// stderr.
pub fn download(url: &str, dest: &Path) -> anyhow::Result<()> {
    println!("downloading {url}");
    let outcome = Command::new("curl")
        .args(["--fail", "--location", "--show-error", "-o"])
        .arg(dest)
        .arg(url)
        .status();
    match outcome {
        Ok(status) if status.success() => Ok(()),
        Ok(status) => {
            let _ = fs::remove_file(dest);
            bail!(
                "curl exited with {status} downloading {url}; if this machine is offline, \
                 cache the zip at that path manually and rerun"
            )
        }
        Err(e) => {
            let _ = fs::remove_file(dest);
            bail!("failed to run `curl` (required to download the DuckDB CLI): {e}")
        }
    }
}

#[cfg(unix)]
pub fn make_executable(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let mut perms = fs::metadata(path)
        .with_context(|| format!("reading permissions of {}", path.display()))?
        .permissions();
    perms.set_mode(perms.mode() | 0o111);
    fs::set_permissions(path, perms)
        .with_context(|| format!("marking {} executable", path.display()))?;
    Ok(())
}

/// Windows carries no executable bit: a downloaded binary runs as written.
#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)] // Shares the Unix signature so callers stay platform-free.
pub fn make_executable(_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

pub(crate) fn command_output(command: &mut Command) -> anyhow::Result<String> {
    let output = command
        .output()
        .with_context(|| format!("spawning {command:?}"))?;
    ensure!(
        output.status.success(),
        "{command:?} exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    String::from_utf8(output.stdout).context("command output was not UTF-8")
}

pub(crate) fn optional_command_output(command: &mut Command) -> anyhow::Result<Option<String>> {
    let output = command
        .output()
        .with_context(|| format!("spawning {command:?}"))?;
    if !output.status.success() {
        return Ok(None);
    }
    String::from_utf8(output.stdout)
        .map(Some)
        .context("command output was not UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;

    const LISTING: &str = "\
attach::an_attach_reads_the_lake: test
wire_contract::typed_file_filters_preserve_rows: test

2 tests, 0 benchmarks
";

    /// A listing counts one test per `: test` line and nothing else.
    #[test]
    fn a_listing_names_each_test_once() {
        assert_eq!(
            listed_tests(LISTING),
            [
                "attach::an_attach_reads_the_lake",
                "wire_contract::typed_file_filters_preserve_rows"
            ]
        );
        assert!(listed_tests("\n0 tests, 0 benchmarks\n").is_empty());
    }

    /// The passed count comes off the summary line alone.
    #[test]
    fn the_passed_count_comes_from_the_summary_line() {
        let stdout = "test a ... ok\ntest result: ok. 317 passed; 0 failed; 0 ignored; 0 measured; 6 filtered out; finished in 1.0s\n";
        assert_eq!(passed_count(stdout), Some(317));
        assert_eq!(passed_count("running 2 tests\n"), None);
    }

    /// A suite passes only when every listed test ran.
    #[test]
    fn a_suite_that_ran_fewer_tests_than_listed_is_refused() {
        let ran = |passed: u64| {
            format!(
                "test result: ok. {passed} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out\n"
            )
        };
        check_ran_every_listed("ducklake_load", 2, &ran(2)).unwrap();
        let error = check_ran_every_listed("ducklake_load", 2, &ran(1)).unwrap_err();
        assert!(
            error.to_string().contains("listed 2 tests but 1 passed"),
            "{error}"
        );
        check_ran_every_listed("ducklake_load", 2, "running 0 tests\n").unwrap_err();
    }

    /// A platform resolves to the asset a DuckDB release actually carries,
    /// which spells it with hyphens.
    #[test]
    fn a_platform_names_the_published_cli_asset() {
        assert_eq!(cli_asset("linux_arm64"), "duckdb-cli-linux-arm64.tar.gz");
        assert_eq!(cli_asset("osx_amd64"), "duckdb-cli-osx-amd64.tar.gz");
        assert_eq!(
            cli_asset("windows_amd64"),
            "duckdb-cli-windows-amd64.tar.gz"
        );
    }

    /// A Windows path reaches SQL without the verbatim prefix and with the
    /// slashes DuckDB reads everywhere; a quote survives doubled.
    #[test]
    fn a_sql_path_drops_the_verbatim_prefix_and_slashes_forward() {
        assert_eq!(
            sql_path(Path::new(r"\\?\C:\a\moraine\it's.duckdb_extension")),
            "C:/a/moraine/it''s.duckdb_extension"
        );
        assert_eq!(
            sql_path(Path::new(r"\\?\UNC\server\share\x")),
            "//server/share/x"
        );
        assert_eq!(sql_path(Path::new("/tmp/plain")), "/tmp/plain");
    }

    #[test]
    fn linux_compiler_prefers_debian_names() {
        let compilers = select_linux_gcc14(|name| matches!(name, "gcc-14" | "g++-14"));

        assert_eq!(
            compilers,
            Some(CppCompilers {
                c: "gcc-14",
                cxx: "g++-14",
            })
        );
    }

    #[test]
    fn linux_compiler_accepts_amazon_names() {
        let compilers = select_linux_gcc14(|name| matches!(name, "gcc14-gcc" | "gcc14-g++"));

        assert_eq!(
            compilers,
            Some(CppCompilers {
                c: "gcc14-gcc",
                cxx: "gcc14-g++",
            })
        );
    }

    #[test]
    fn linux_compiler_requires_a_complete_pair() {
        assert_eq!(select_linux_gcc14(|name| name == "gcc-14"), None);
    }
}
