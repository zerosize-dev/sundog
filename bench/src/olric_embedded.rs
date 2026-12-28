//! Embedded Olric as a benchmark target. Olric is a Go library, so the Go
//! program in `bench/olric-embedded` embeds it and runs the operations in its
//! own process. This side draws every operation into a plan file, builds and
//! runs that program, and turns the latencies it writes back into figures the
//! way every other target's are made.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use anyhow::{Context as _, ensure};
use serde::{Deserialize, Serialize};

use crate::report::TargetResult;
use crate::summary::{self, Summary};
use crate::target::Kind;
use crate::workload::{Op, Ops, Workload, Zipf};

/// The helper's Go source.
const SOURCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/olric-embedded");

/// An operation as the plan writes it: the key index doubled, plus one for a
/// write.
#[must_use]
pub fn code(op: Op) -> u64 {
    op.index as u64 * 2 + u64::from(!op.read)
}

/// Every operation the helper runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Plan {
    /// Distinct keys, all loaded before measuring.
    pub keys: u64,
    pub value_bytes: u64,
    /// Concurrent workers.
    pub concurrency: u64,
    /// Each worker's unmeasured operation codes.
    pub warmup: Vec<Vec<u64>>,
    /// Each worker's measured operation codes.
    pub measured: Vec<Vec<u64>>,
}

impl Plan {
    /// The plan of `workload`, from the same streams the runner draws.
    #[must_use]
    pub fn new(workload: &Workload) -> Self {
        let zipf = Arc::new(Zipf::new(workload.keys, workload.zipf_exponent));
        let codes = |streams: Vec<Ops>| {
            streams
                .into_iter()
                .map(|stream| stream.map(code).collect())
                .collect()
        };
        Self {
            keys: workload.keys as u64,
            value_bytes: workload.value_bytes as u64,
            concurrency: workload.concurrency as u64,
            warmup: codes(workload.streams(&zipf, workload.warmup_ops, workload.warmup_seed())),
            measured: codes(workload.streams(&zipf, workload.ops, workload.seed)),
        }
    }
}

/// What the helper measured.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Outcome {
    /// One latency per measured read.
    pub read_nanos: Vec<u64>,
    /// One latency per measured write.
    pub write_nanos: Vec<u64>,
    pub read_misses: u64,
    pub errors: u64,
    /// Wall time of the measured phase.
    pub elapsed_secs: f64,
    /// The Olric and Go versions that ran.
    pub build: String,
}

/// The report row for `outcome`. The row carries no memory figure.
#[must_use]
pub fn result(outcome: &Outcome) -> TargetResult {
    let summarize = |nanos: &[u64]| {
        let mut histogram = summary::histogram();
        for &latency in nanos {
            summary::record(&mut histogram, latency);
        }
        Summary::of(&histogram)
    };
    let reads = summarize(&outcome.read_nanos);
    let writes = summarize(&outcome.write_nanos);
    #[expect(
        clippy::cast_precision_loss,
        reason = "operation counts stay far below 2^52"
    )]
    let ops = (reads.count + writes.count) as f64;
    let throughput = if outcome.elapsed_secs > 0.0 {
        ops / outcome.elapsed_secs
    } else {
        0.0
    };
    let kind = Kind::OlricEmbedded;
    TargetResult {
        target: kind.name().to_string(),
        image: Some(outcome.build.clone()),
        transport: kind.transport().to_string(),
        reads,
        writes,
        throughput_ops_per_s: throughput,
        read_misses: outcome.read_misses,
        errors: outcome.errors,
        bytes_per_entry: None,
        copies: 1,
        error: None,
    }
}

/// Builds the helper, runs `workload` through it and reports what it measured.
/// Blocks until the helper exits.
///
/// # Errors
///
/// Returns an error if the Go toolchain is missing, the helper fails to build
/// or run, or its outcome does not parse.
pub fn run(workload: &Workload) -> anyhow::Result<TargetResult> {
    let scratch = Scratch::create("olric-embedded")?;
    let binary = scratch
        .path
        .join(format!("olric-embedded{}", std::env::consts::EXE_SUFFIX));
    build_helper("go", Path::new(SOURCE), &binary)?;
    let outcome = execute(Command::new(&binary), &Plan::new(workload), &scratch.path)?;
    Ok(result(&outcome))
}

/// A directory only this user can enter, removed with everything in it when
/// dropped.
struct Scratch {
    path: PathBuf,
}

impl Scratch {
    /// A fresh directory under the system's temporary one, named after this
    /// process and `name`.
    fn create(name: &str) -> anyhow::Result<Self> {
        let path = std::env::temp_dir().join(format!("sundog-bench-{}-{name}", std::process::id()));
        // A dead process with the same id can leave the directory behind.
        let _ = std::fs::remove_dir_all(&path);
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(&path)
            .with_context(|| format!("create {}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Builds the helper in `source` into `binary` with the `go` program.
fn build_helper(go: &str, source: &Path, binary: &Path) -> anyhow::Result<()> {
    ensure!(
        source.is_dir(),
        "the olric-embedded helper source {} is missing",
        source.display()
    );
    let output = Command::new(go)
        .arg("build")
        .arg("-o")
        .arg(binary)
        .arg(".")
        .current_dir(source)
        .stdin(Stdio::null())
        .output()
        .with_context(|| {
            format!("run {go} build: olric-embedded needs the Go toolchain on PATH")
        })?;
    ensure!(
        output.status.success(),
        "{go} build of the olric-embedded helper failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(())
}

/// Writes `plan` into `dir`, runs `helper` over it and reads back the
/// outcome.
fn execute(mut helper: Command, plan: &Plan, dir: &Path) -> anyhow::Result<Outcome> {
    let plan_path = dir.join("plan.json");
    let out_path = dir.join("outcome.json");
    std::fs::write(&plan_path, serde_json::to_vec(plan)?)
        .with_context(|| format!("write {}", plan_path.display()))?;
    let output = helper
        .arg("-plan")
        .arg(&plan_path)
        .arg("-out")
        .arg(&out_path)
        .stdin(Stdio::null())
        .output()
        .context("start the olric-embedded helper")?;
    ensure!(
        output.status.success(),
        "the olric-embedded helper failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let text = std::fs::read(&out_path).context("the olric-embedded helper wrote no outcome")?;
    serde_json::from_slice(&text).context("parse the olric-embedded outcome")
}

#[cfg(test)]
mod tests {
    use super::*;

    const OUTCOME: &str = include_str!("../olric-embedded/testdata/outcome.json");

    fn outcome() -> Outcome {
        serde_json::from_str(OUTCOME).expect("the fixture parses")
    }

    fn small_plan() -> Plan {
        Plan {
            keys: 8,
            value_bytes: 4,
            concurrency: 2,
            warmup: vec![vec![0, 6], vec![11]],
            measured: vec![vec![4, 14, 15], vec![2, 0, 1]],
        }
    }

    #[test]
    fn op_codes_match_the_shared_vectors() {
        #[derive(Deserialize)]
        struct Case {
            index: usize,
            read: bool,
            code: u64,
        }
        #[derive(Deserialize)]
        struct Vectors {
            ops: Vec<Case>,
        }
        let vectors: Vectors =
            serde_json::from_str(include_str!("../olric-embedded/testdata/vectors.json"))
                .expect("vectors parse");
        assert!(!vectors.ops.is_empty());
        for case in vectors.ops {
            let op = Op {
                index: case.index,
                read: case.read,
            };
            assert_eq!(code(op), case.code, "{op:?}");
        }
    }

    #[test]
    fn a_plan_serializes_to_the_wire_format() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../olric-embedded/testdata/plan.json"))
                .expect("the fixture parses");
        assert_eq!(
            serde_json::to_value(small_plan()).expect("serialize"),
            fixture
        );
    }

    #[test]
    fn a_plan_carries_the_runners_streams() {
        let workload = Workload {
            keys: 64,
            value_bytes: 12,
            ops: 100,
            warmup_ops: 10,
            concurrency: 3,
            ..Workload::default()
        };
        let plan = Plan::new(&workload);
        assert_eq!((plan.keys, plan.value_bytes, plan.concurrency), (64, 12, 3));
        let zipf = Arc::new(Zipf::new(workload.keys, workload.zipf_exponent));
        let codes = |ops: usize, seed: u64| -> Vec<Vec<u64>> {
            workload
                .streams(&zipf, ops, seed)
                .into_iter()
                .map(|stream| stream.map(code).collect())
                .collect()
        };
        assert_eq!(plan.warmup, codes(10, workload.warmup_seed()));
        assert_eq!(plan.measured, codes(100, workload.seed));
        assert_eq!(plan.warmup.len(), 3);
        assert_eq!(plan.measured.len(), 3);
    }

    #[test]
    fn an_outcome_becomes_a_report_row() {
        let row = result(&outcome());
        assert_eq!(row.target, "olric-embedded");
        assert_eq!(row.transport, Kind::OlricEmbedded.transport());
        assert_eq!(
            row.image.as_deref(),
            Some("github.com/olric-data/olric v0.8.1, go1.26.0")
        );
        assert_eq!((row.reads.count, row.writes.count), (3, 2));
        assert!((row.reads.p50_us - 0.12).abs() < 0.001, "{row:?}");
        assert!((row.writes.max_us - 1.5).abs() < 0.01, "{row:?}");
        assert_eq!((row.read_misses, row.errors), (1, 0));
        assert!((row.throughput_ops_per_s - 20.0).abs() < 1e-9, "{row:?}");
        assert_eq!(row.bytes_per_entry, None);
        assert_eq!(row.copies, 1);
        assert_eq!(row.error, None);
    }

    #[test]
    fn no_elapsed_time_means_no_throughput() {
        let row = result(&Outcome {
            elapsed_secs: 0.0,
            ..outcome()
        });
        assert!(row.throughput_ops_per_s.abs() < f64::EPSILON, "{row:?}");
    }

    #[test]
    fn a_scratch_directory_lasts_as_long_as_its_guard() {
        let scratch = Scratch::create("test-scratch").expect("creates");
        let path = scratch.path.clone();
        std::fs::write(path.join("file"), b"x").expect("writes");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(&path)
                .expect("stats")
                .permissions()
                .mode();
            assert_eq!(mode & 0o077, 0, "{mode:o}");
        }
        drop(scratch);
        assert!(!path.exists());
    }

    #[test]
    fn a_missing_go_program_is_named() {
        let error = build_helper(
            "sundog-bench-no-such-go",
            Path::new(env!("CARGO_MANIFEST_DIR")),
            Path::new("unused"),
        )
        .expect_err("there is no such program");
        assert!(format!("{error:#}").contains("Go toolchain"), "{error:#}");
    }

    #[test]
    fn a_missing_helper_source_is_named() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("no-such-helper-source");
        let error = build_helper("sundog-bench-no-such-go", &source, Path::new("unused"))
            .expect_err("there is no such directory");
        let message = format!("{error:#}");
        assert!(message.contains(&source.display().to_string()), "{message}");
        assert!(!message.contains("Go toolchain"), "{message}");
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_build_is_an_error() {
        let error = build_helper(
            "false",
            Path::new(env!("CARGO_MANIFEST_DIR")),
            Path::new("unused"),
        )
        .expect_err("the build fails");
        assert!(error.to_string().contains("failed"), "{error:#}");
    }

    /// A shell standing in for the helper. The script is read by `sh` and not
    /// executed itself, so another test's fork never finds it open for
    /// writing.
    #[cfg(unix)]
    fn stand_in(dir: &Path, body: &str) -> Command {
        let script = dir.join("helper.sh");
        std::fs::write(&script, format!("#!/bin/sh\n{body}\n")).expect("writes the script");
        let mut command = Command::new("/bin/sh");
        command.arg(script);
        command
    }

    #[cfg(unix)]
    #[test]
    fn the_helpers_outcome_is_read_back() {
        let scratch = Scratch::create("test-execute").expect("creates");
        // $1 is the canned outcome, then -plan PATH -out PATH.
        let mut helper = stand_in(&scratch.path, "test -f \"$3\" && cp \"$1\" \"$5\"");
        helper.arg(Path::new(SOURCE).join("testdata/outcome.json"));
        let read = execute(helper, &small_plan(), &scratch.path).expect("runs");
        assert_eq!(read, outcome());
    }

    #[cfg(unix)]
    #[test]
    fn a_failing_helper_carries_its_stderr() {
        let scratch = Scratch::create("test-failing").expect("creates");
        let helper = stand_in(
            &scratch.path,
            "echo 'olric-embedded: no quorum' >&2\nexit 3",
        );
        let error = execute(helper, &small_plan(), &scratch.path).expect_err("exits 3");
        assert!(
            error.to_string().ends_with("olric-embedded: no quorum"),
            "{error:#}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_silent_helper_wrote_no_outcome() {
        let scratch = Scratch::create("test-silent").expect("creates");
        let helper = stand_in(&scratch.path, "exit 0");
        let error = execute(helper, &small_plan(), &scratch.path).expect_err("no outcome");
        assert!(error.to_string().contains("wrote no outcome"), "{error:#}");
    }
}
