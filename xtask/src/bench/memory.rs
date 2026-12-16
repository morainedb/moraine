//! Linux process-memory snapshots taken between timed statements.

use std::{fmt::Write as _, fs, path::PathBuf};

use anyhow::{Context, ensure};
use serde::Serialize;
use serde_json::Value;

use crate::catalog_target::sql_literal;

/// Memory-probe flags for the serial benchmark.
#[derive(Default)]
pub struct Options {
    pub enabled: bool,
    pub cache_memory_mib: Option<u64>,
    pub catalog_files: Option<u64>,
}

impl Options {
    /// Parses a positive cache budget in MiB.
    pub fn set_cache_mib(&mut self, value: &str) -> anyhow::Result<()> {
        let mib: u64 = value.parse().context("parsing --cache-memory-mib")?;
        ensure!(
            mib > 0 && mib.checked_mul(1024 * 1024).is_some(),
            "invalid cache size"
        );
        self.cache_memory_mib = Some(mib);
        Ok(())
    }

    /// Parses the growth workload's file count.
    pub fn set_files(&mut self, value: &str) -> anyhow::Result<()> {
        let files: u64 = value.parse().context("parsing --catalog-files")?;
        ensure!(
            files > 0 && files <= 1_000_000,
            "--catalog-files must be 1..=1000000"
        );
        self.catalog_files = Some(files);
        Ok(())
    }

    /// Refuses unsupported hosts and workloads before building anything.
    pub fn validate(&self, workloads: Option<&Vec<String>>) -> anyhow::Result<()> {
        ensure!(
            !self.enabled || cfg!(target_os = "linux"),
            "--memory requires Linux /proc"
        );
        ensure!(
            self.enabled || (self.cache_memory_mib.is_none() && self.catalog_files.is_none()),
            "--cache-memory-mib and --catalog-files require --memory"
        );
        if self.enabled {
            ensure!(
                workloads.is_some_and(|names| !names.is_empty()
                    && names
                        .iter()
                        .all(|name| matches!(name.as_str(), "data_reads" | "catalog_pressure"))),
                "--memory requires --workloads data_reads and/or catalog_pressure"
            );
            let pressure =
                workloads.is_some_and(|names| names.iter().any(|name| name == "catalog_pressure"));
            ensure!(
                pressure == self.catalog_files.is_some(),
                "catalog_pressure requires --catalog-files and vice versa"
            );
        }
        Ok(())
    }
}

/// One phase boundary: process memory and logical cache counters.
#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub phase: String,
    pub rss_bytes: u64,
    /// Process-lifetime high-water mark, not a per-query peak.
    pub peak_rss_bytes: u64,
    pub catalog_cache_bytes: Option<u64>,
    pub diagnostics: Value,
}

/// Memory observations from one fresh measured process.
#[derive(Debug, Serialize)]
pub struct Run {
    pub workload: String,
    pub backend: String,
    pub repeat: usize,
    pub snapshots: Vec<Snapshot>,
    pub catalog_census: Option<Value>,
}

/// Diagnostic files written by one live CLI and removed after reading.
pub struct Capture {
    directory: PathBuf,
    pid: u32,
    phases: Vec<String>,
    moraine: bool,
}

impl Capture {
    /// Creates an empty diagnostic directory for the measured process.
    pub fn new(pid: u32, moraine: bool) -> anyhow::Result<Self> {
        let directory = std::env::temp_dir().join(format!("moraine-memory-{pid}"));
        fs::create_dir(&directory)?;
        Ok(Self {
            directory,
            pid,
            phases: Vec::new(),
            moraine,
        })
    }

    /// RSS is sampled before diagnostic SQL, with the CLI timer disabled.
    pub fn checkpoint(&mut self, script: &mut String, phase: &str) {
        let index = self.phases.len();
        self.phases.push(phase.to_owned());
        let status = shell_literal(
            &self
                .directory
                .join(format!("{index}.status"))
                .display()
                .to_string(),
        );
        let _ = writeln!(
            script,
            ".timer off\n.shell cat /proc/{}/status > {status}",
            self.pid
        );
        let path = self.directory.join(format!("{index}.json"));
        let cache = if self.moraine {
            ", (SELECT to_json(s) FROM moraine_cache_status() s) AS cache"
        } else {
            ""
        };
        let details = if self.moraine && phase != "before_attach" {
            ", (SELECT to_json(t) FROM moraine_memory_tally('lake') t) AS allocations, \
             (SELECT to_json(t) FROM moraine_cache_tally('lake') t) AS cache_tally, \
             (SELECT to_json(t) FROM moraine_object_store_tally('lake') t) AS requests"
        } else {
            ""
        };
        let _ = writeln!(
            script,
            ".mode json\n.once {}\nSELECT current_setting('memory_limit') AS duckdb_memory_limit, current_setting('threads') AS duckdb_threads{cache}{details};\n.mode csv",
            sql_literal(&path.display().to_string())
        );
        script.push_str(".timer on\n");
    }

    /// Census runs last so its store inspection cannot warm a measured query.
    pub fn finish(&self, script: &mut String) {
        if self.moraine {
            let path = sql_literal(&self.directory.join("census.json").display().to_string());
            let _ = writeln!(
                script,
                ".timer off\n.mode json\n.once {path}\nSELECT * FROM moraine_store_census('lake');\n.mode csv"
            );
        }
    }

    /// Reads all checkpoints, failing on missing or malformed observations.
    pub fn read(&self, workload: &str, backend: &str, repeat: usize) -> anyhow::Result<Run> {
        let snapshots = self
            .phases
            .iter()
            .enumerate()
            .map(|(index, phase)| {
                let status = fs::read_to_string(self.directory.join(format!("{index}.status")))?;
                let (rss_bytes, peak_rss_bytes) = resident_bytes(&status)?;
                let diagnostics = self.json(&format!("{index}.json"))?;
                let catalog_cache_bytes = self
                    .moraine
                    .then(|| catalog_cache_bytes(&diagnostics))
                    .transpose()?;
                Ok(Snapshot {
                    phase: phase.clone(),
                    rss_bytes,
                    peak_rss_bytes,
                    catalog_cache_bytes,
                    diagnostics,
                })
            })
            .collect::<anyhow::Result<_>>()?;
        Ok(Run {
            workload: workload.to_owned(),
            backend: backend.to_owned(),
            repeat,
            snapshots,
            catalog_census: self.moraine.then(|| self.json("census.json")).transpose()?,
        })
    }

    fn json(&self, file: &str) -> anyhow::Result<Value> {
        let bytes = fs::read(self.directory.join(file))?;
        serde_json::from_slice(&bytes).with_context(|| format!("reading memory diagnostic {file}"))
    }
}

impl Drop for Capture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

/// Catalog occupancy excludes the separate scoped-Parquet metadata share.
fn catalog_cache_bytes(diagnostics: &Value) -> anyhow::Result<u64> {
    [
        "metadata_occupancy_bytes",
        "block_occupancy_bytes",
        "lookup_occupancy_bytes",
    ]
    .iter()
    .try_fold(0u64, |sum, key| {
        let bytes = diagnostics[0]["cache"][key]
            .as_u64()
            .with_context(|| format!("missing cache occupancy {key}"))?;
        sum.checked_add(bytes).context("cache occupancy overflow")
    })
}

fn shell_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

fn resident_bytes(status: &str) -> anyhow::Result<(u64, u64)> {
    let read = |name: &str| -> anyhow::Result<u64> {
        let line = status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .with_context(|| format!("missing {name} in process status"))?;
        let mut fields = line.split_whitespace();
        let kib: u64 = fields.next().context("missing memory value")?.parse()?;
        ensure!(fields.next() == Some("kB"), "unexpected units for {name}");
        kib.checked_mul(1024)
            .context("process memory byte count overflow")
    };
    Ok((read("VmRSS:")?, read("VmHWM:")?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires the built DuckDB CLI"]
    fn cli_probes_capture_the_client_without_adding_timed_statements() {
        use std::process::{Command, Stdio};
        let cli = crate::duckdb::ensure_duckdb_cli().unwrap();
        let child = Command::new(cli)
            .args(["-batch", "-csv"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut capture = Capture::new(child.id(), false).unwrap();
        let mut script = ".timer on\nSELECT 1;\n".to_owned();
        capture.checkpoint(&mut script, "before_attach");
        script.push_str("CREATE TABLE allocated AS SELECT i FROM range(100000) t(i);\n");
        capture.checkpoint(&mut script, "query");
        let output = super::super::cli::communicate(child, &script).unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(super::super::timing::parse_run_times(&stdout).len(), 2);
        let run = capture.read("probe", "duckdb", 0).unwrap();
        assert_eq!(run.snapshots.len(), 2);
        assert!(run.snapshots.iter().all(|sample| sample.rss_bytes > 0));
        assert_eq!(run.snapshots[1].phase, "query");
        assert!(
            run.snapshots[1].diagnostics[0]["duckdb_threads"]
                .as_u64()
                .unwrap()
                > 0
        );
    }

    #[test]
    fn occupancy_counts_retained_bytes_not_capacity_or_parquet_metadata() {
        let diagnostics = serde_json::json!([{ "cache": {
            "metadata_capacity_bytes": 10000, "metadata_occupancy_bytes": 10,
            "block_occupancy_bytes": 20, "lookup_occupancy_bytes": 30,
            "parquet_metadata_occupancy_bytes": 40
        }}]);
        assert_eq!(catalog_cache_bytes(&diagnostics).unwrap(), 60);
        assert!(catalog_cache_bytes(&serde_json::json!([])).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn capture_reads_the_requested_process_and_rejects_missing_samples() {
        let mut capture = Capture::new(std::process::id(), false).unwrap();
        let mut script = String::new();
        capture.checkpoint(&mut script, "before_attach");
        assert!(script.contains(&format!("cat /proc/{}/status", std::process::id())));
        assert!(capture.read("data_reads", "duckdb", 0).is_err());
        fs::copy(
            format!("/proc/{}/status", std::process::id()),
            capture.directory.join("0.status"),
        )
        .unwrap();
        fs::write(
            capture.directory.join("0.json"),
            "[{\"duckdb_memory_limit\":\"1 GiB\"}]",
        )
        .unwrap();
        let run = capture.read("data_reads", "duckdb", 0).unwrap();
        assert!(run.snapshots[0].rss_bytes > 0);
        assert!(run.snapshots[0].catalog_cache_bytes.is_none());
        assert!(run.catalog_census.is_none());
        fs::write(capture.directory.join("0.json"), "bad json").unwrap();
        assert!(capture.read("data_reads", "duckdb", 0).is_err());
    }

    #[test]
    fn resident_and_peak_are_read_in_bytes_not_virtual_size() {
        let status = "VmSize:\t99999 kB\nVmHWM:\t1234 kB\nVmRSS:\t123 kB\n";
        assert_eq!(resident_bytes(status).unwrap(), (123 * 1024, 1234 * 1024));
        assert!(resident_bytes("VmRSS: 12 kB\n").is_err());
        assert!(resident_bytes("VmRSS: 12 MB\nVmHWM: 24 kB\n").is_err());
    }
}
