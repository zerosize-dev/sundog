//! Dev-only harness for driving `sundog-testnode` inside real containers,
//! exclusively through the `rightsize` crate, never the docker CLI or
//! `bollard`.
//!
//! `RIGHTSIZE_BACKEND=docker` is required: every sundog node gossips with
//! and dials every other, and rightsize's microsandbox network emulation
//! links a container only to those already running when it starts, one TCP
//! connection at a time per link. Every CI job running `tests/container_*`
//! sets it; see `.github/workflows`.
#![allow(dead_code)]

mod pull_retry;

use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rightsize::{
    Container, ContainerGuard, FollowHandle, MountableFile, Network, Wait, WaitStrategy,
};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

const CONTROL_PORT: u16 = 8080;
/// `sundog-testnode`'s `GET /metrics` port, served once it is built with
/// sundog's `prometheus` feature (see [`build_testnode`]); unused, but
/// harmlessly exposed, on a [`build_previous_testnode`] binary, which is built
/// without that feature. `pub` so a caller can build its own
/// [`rightsize::WaitStrategy`] against it, e.g. [`Wait::for_http`] for a wait
/// that does not require the control port to be up yet.
pub const METRICS_PORT: u16 = 9090;
const READY_LOG: &str = "testnode-ready";
/// Bound on [`Node::crash`]'s wait for the backend to confirm the container
/// process died.
const CRASH_WAIT: Duration = Duration::from_secs(30);

/// Gate for `tests/containers/`: `false` unless `SUNDOG_CONTAINER_TESTS=1`,
/// so a plain `cargo test --workspace` stays hermetic.
#[must_use]
pub fn container_tests_enabled() -> bool {
    std::env::var("SUNDOG_CONTAINER_TESTS").as_deref() == Ok("1")
}

/// The base image of a test node's container where nothing overrides it. Any
/// image works as long as it can run a static musl binary.
const DEFAULT_BASE_IMAGE: &str = "alpine:3.22";

/// Base image for test-node containers. `SUNDOG_TEST_BASE_IMAGE` overrides
/// it: the workflows name a mirror, and a host without registry access names
/// a local image.
fn base_image() -> String {
    std::env::var("SUNDOG_TEST_BASE_IMAGE").unwrap_or_else(|_| DEFAULT_BASE_IMAGE.to_string())
}

/// Builds `sundog-testnode` for the musl target, once per test process, and
/// returns its release binary path. `chitchat` pulls `zstd-sys`, which needs
/// `CC_x86_64_unknown_linux_musl` to point at a musl-capable `cc`. Built with
/// sundog's `spill` and `prometheus` features on, so every container run has
/// both the spill tier (`SUNDOG_TESTNODE_SPILL_DIR` and friends) and a
/// `GET /metrics` endpoint available, whether or not a given test uses them.
/// # Panics
///
/// Panics if the build command cannot be spawned or exits non-zero.
pub fn build_testnode() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let status = Command::new("cargo")
            .args([
                "build",
                "--release",
                "--target",
                "x86_64-unknown-linux-musl",
                "-p",
                "sundog-testnode",
                "--features",
                "spill,prometheus",
            ])
            .env("CC_x86_64_unknown_linux_musl", "musl-gcc")
            .current_dir(workspace_root())
            .status()
            .expect("invariant: cargo is on PATH in every environment this harness runs in");
        assert!(status.success(), "sundog-testnode musl build failed");
        workspace_root().join("target/x86_64-unknown-linux-musl/release/sundog-testnode")
    })
}

/// The release whose test node [`build_previous_testnode`] builds: the one
/// this checkout must interoperate with across a rolling upgrade.
pub const PREVIOUS_RELEASE_TAG: &str = "v0.6.17";

/// The `wire::PROTOCOL_VERSION` that [`PREVIOUS_RELEASE_TAG`] speaks. Tests
/// that depend on what the previous release supports, such as the ownership
/// granularity a mixed cluster ranks at, derive it from this value; moving
/// the tag moves this constant with it, and [`build_previous_testnode`]
/// refuses a value the tag's own `wire.rs` does not declare.
pub const PREVIOUS_RELEASE_PROTOCOL: u16 = 10;

/// The `PROTOCOL_VERSION` that `wire_source`, the text of a release's
/// `sundog/src/wire.rs`, declares; `None` when it declares none.
fn declared_protocol_version(wire_source: &str) -> Option<u16> {
    wire_source.lines().find_map(|line| {
        line.trim()
            .strip_prefix("pub const PROTOCOL_VERSION: u16 = ")?
            .strip_suffix(';')?
            .parse()
            .ok()
    })
}

/// Env var a container test passes via [`Node::spawn_with_env`] to override
/// `ClusterConfig::crdt_retire_after` (`u64` seconds) down from its 24h
/// default to something a test can reasonably wait out, the same override
/// shape as `SUNDOG_TESTNODE_MAX_CAPACITY_BYTES` and friends (this file's
/// module doc names the pattern; `sundog-testnode`'s own crate doc lists
/// every `SUNDOG_TESTNODE_*` knob it currently reads). `sundog-testnode`
/// wires this straight into `ClusterConfig::crdt_retire_after`, the same
/// way `SUNDOG_TESTNODE_AE_PART_MIN_BUCKET` etc. already are.
pub const CRDT_RETIRE_AFTER_SECS_ENV: &str = "SUNDOG_TESTNODE_CRDT_RETIRE_AFTER_SECS";

/// `RUST_LOG` for the distributed/join container tests: `info` broadly,
/// `debug` on the cluster state-machine and `sundog::net` internals a
/// rebalance/state-transfer/AE timeout needs in `eventually_with_logs`'s
/// dump, and `chitchat=warn` to keep gossip chatter out of it.
pub const DISTRIBUTED_RUST_LOG: &str = "info,sundog::cluster::rebalance=debug,\
     sundog::cluster::state_transfer=debug,sundog::cluster::anti_entropy=debug,\
     sundog::net=debug,sundog::ownership=debug,chitchat=warn";

/// Builds the previous release's `sundog-testnode` from its git tag, once per
/// test process, into `target/prev-release/` and returns the musl binary
/// path. The tag is fetched if the clone lacks it, as a shallow CI checkout
/// does.
/// # Panics
///
/// Panics if the tag cannot be fetched or checked out, if the tag declares a
/// protocol other than [`PREVIOUS_RELEASE_PROTOCOL`], or if the build fails.
pub fn build_previous_testnode() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let root = workspace_root();
        let base = root.join("target").join("prev-release");
        let src = base.join(format!("src-{PREVIOUS_RELEASE_TAG}"));
        let target_dir = base.join("target");
        if !src.join("Cargo.toml").exists() {
            let has_tag = Command::new("git")
                .args([
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &format!("refs/tags/{PREVIOUS_RELEASE_TAG}"),
                ])
                .current_dir(&root)
                .status()
                .expect("git runs")
                .success();
            if !has_tag {
                let fetched = Command::new("git")
                    .args([
                        "fetch",
                        "--depth",
                        "1",
                        "origin",
                        "tag",
                        PREVIOUS_RELEASE_TAG,
                    ])
                    .current_dir(&root)
                    .status()
                    .expect("git runs");
                assert!(
                    fetched.success(),
                    "fetching tag {PREVIOUS_RELEASE_TAG} succeeds"
                );
            }
            std::fs::create_dir_all(&base).expect("target/prev-release is creatable");
            // A restored CI cache can leave the directory behind without its
            // worktree metadata or sources; `git worktree add` refuses a
            // path that exists, so clear both before adding.
            if src.exists() {
                std::fs::remove_dir_all(&src).expect("a stale prev-release checkout is removable");
            }
            let _ = Command::new("git")
                .args(["worktree", "prune"])
                .current_dir(&root)
                .status();
            let added = Command::new("git")
                .args(["worktree", "add", "--detach"])
                .arg(&src)
                .arg(PREVIOUS_RELEASE_TAG)
                .current_dir(&root)
                .status()
                .expect("git runs");
            assert!(
                added.success(),
                "checking out {PREVIOUS_RELEASE_TAG} succeeds"
            );
        }
        let wire = std::fs::read_to_string(src.join("sundog/src/wire.rs"))
            .expect("the previous release's wire.rs is readable");
        assert_eq!(
            declared_protocol_version(&wire),
            Some(PREVIOUS_RELEASE_PROTOCOL),
            "PREVIOUS_RELEASE_PROTOCOL is the protocol {PREVIOUS_RELEASE_TAG} declares"
        );
        let status = Command::new("cargo")
            .args([
                "build",
                "--release",
                "--target",
                "x86_64-unknown-linux-musl",
                "-p",
                "sundog-testnode",
                "--target-dir",
            ])
            .arg(&target_dir)
            .env("CC_x86_64_unknown_linux_musl", "musl-gcc")
            .current_dir(&src)
            .status()
            .expect("cargo build of the previous release spawns");
        assert!(status.success(), "the previous release's test node builds");
        target_dir.join("x86_64-unknown-linux-musl/release/sundog-testnode")
    })
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("invariant: sundog/ is a workspace member with a workspace-root parent")
        .to_path_buf()
}

/// One running test-node container plus a control-protocol client bound to
/// its mapped control port.
pub struct Node {
    guard: ContainerGuard,
    control_port: u16,
    metrics_port: u16,
    /// Streams this node's output into its file under [`log_dir`] for as
    /// long as the node lives; dropping it stops the stream.
    _log: Option<FollowHandle>,
}

/// Where every container node's output lands, one file per node:
/// `SUNDOG_CONTAINER_LOG_DIR`, or `target/container-logs` under the
/// workspace. Written as the node runs, so a failed or crashed test leaves
/// its nodes' full logs behind; CI uploads the directory when the container
/// job fails.
fn log_dir() -> PathBuf {
    std::env::var_os("SUNDOG_CONTAINER_LOG_DIR").map_or_else(
        || workspace_root().join("target/container-logs"),
        PathBuf::from,
    )
}

/// The cluster name a test node gossips under: `cluster_name` plus a
/// suffix unique to this test process. Every container also joins Docker's
/// default `bridge` network, whose address space the whole daemon shares,
/// so a same-named cluster left running by an earlier or concurrent run
/// would otherwise reach this one through reused bridge addresses and merge
/// with it. Logs stay under the unsuffixed `cluster_name`.
fn gossip_cluster_name(cluster_name: &str) -> String {
    static RUN_ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let run_id = RUN_ID.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.subsec_nanos());
        format!("{:x}{nanos:x}", std::process::id())
    });
    format!("{cluster_name}-{run_id}")
}

/// Follows `guard`'s output into `<log_dir>/<cluster_name>/<alias>-<n>.log`,
/// `n` counting nodes this process has started, so a restarted alias gets
/// a fresh file. Best effort: a node whose output cannot be followed still
/// runs, and the reason goes to stderr.
async fn follow_into_file(
    guard: &ContainerGuard,
    cluster_name: &str,
    alias: &str,
) -> Option<FollowHandle> {
    static STARTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = STARTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = log_dir().join(cluster_name);
    let path = dir.join(format!("{alias}-{n}.log"));
    let file = std::fs::create_dir_all(&dir).and_then(|()| std::fs::File::create(&path));
    let file = match file {
        Ok(file) => std::sync::Mutex::new(std::io::LineWriter::new(file)),
        Err(error) => {
            eprintln!("cannot write {}: {error}", path.display());
            return None;
        }
    };
    let follow = guard
        .follow_output(move |line| {
            use std::io::Write as _;
            if let Ok(mut file) = file.lock() {
                let _ = writeln!(file, "{}", line.trim_end_matches('\n'));
            }
        })
        .await;
    follow
        .map_err(|error| eprintln!("cannot follow {alias}'s output: {error}"))
        .ok()
}

impl Node {
    /// Starts one `sundog-testnode` container named `alias` on `net`, in
    /// cluster `cluster_name`, seeded from `seeds`. Waits for the
    /// `testnode-ready` log line before returning.
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
    ) -> Node {
        Self::spawn_with_env(net, cluster_name, alias, seeds, &[]).await
    }

    /// [`Node::spawn`] with additional container environment variables, for
    /// `SUNDOG_TESTNODE_AE_PART_MIN_BUCKET`/`SUNDOG_TESTNODE_AE_SKETCH_MIN_BUCKET`
    /// overrides a test needs a node to start with.
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn_with_env(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Node {
        Self::spawn_binary(net, cluster_name, alias, seeds, extra_env, build_testnode()).await
    }

    /// [`Node::spawn`] for a `Mode::Distributed` `"it"`:
    /// `SUNDOG_TESTNODE_MODE=distributed`, plus `SUNDOG_TESTNODE_OWNERS` set
    /// to `owners` when given (absent means the two-owner default).
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn_distributed(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        owners: Option<u8>,
    ) -> Node {
        Self::spawn_distributed_with_env(net, cluster_name, alias, seeds, owners, &[]).await
    }

    /// [`Node::spawn_distributed`] plus extra environment variables layered
    /// on the `Mode::Distributed` defaults.
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn_distributed_with_env(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        owners: Option<u8>,
        extra_env: &[(&str, &str)],
    ) -> Node {
        let owners_str;
        let mut env = vec![("SUNDOG_TESTNODE_MODE", "distributed")];
        if let Some(owners) = owners {
            owners_str = owners.to_string();
            env.push(("SUNDOG_TESTNODE_OWNERS", owners_str.as_str()));
        }
        env.extend_from_slice(extra_env);
        Self::spawn_with_env(net, cluster_name, alias, seeds, &env).await
    }

    /// An observer beside the cluster: this checkout's test node with
    /// `SUNDOG_TESTNODE_ROLE=observer`, seeded from `seeds`. It joins gossip
    /// without a data plane or caches and answers `members` and `share`.
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn_observer(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
    ) -> Node {
        Self::spawn_with_env(
            net,
            cluster_name,
            alias,
            seeds,
            &[("SUNDOG_TESTNODE_ROLE", "observer")],
        )
        .await
    }

    /// [`Node::spawn_with_env`] running `bin` instead of this checkout's
    /// test node: [`build_previous_testnode`] for a mixed-version cluster.
    /// # Panics
    ///
    /// Panics if the container fails to start or never becomes ready.
    pub async fn spawn_binary(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
        bin: &Path,
    ) -> Node {
        Self::spawn_binary_with_wait(net, cluster_name, alias, seeds, extra_env, &[], bin, || {
            Wait::for_log_message(READY_LOG, 1)
        })
        .await
    }

    /// [`Node::spawn_with_env_and_wait`] plus `mounts`, each a
    /// `(host_path, guest_path)` pair bind-mounted read-write into the
    /// container, so a restart sees what the previous container left there.
    /// # Panics
    ///
    /// Panics if the container fails to start or never satisfies `wait`.
    pub async fn spawn_with_env_mounts_and_wait<W: WaitStrategy + 'static>(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
        mounts: &[(&str, &str)],
        wait: impl Fn() -> W,
    ) -> Node {
        Self::spawn_binary_with_wait(
            net,
            cluster_name,
            alias,
            seeds,
            extra_env,
            mounts,
            build_testnode(),
            wait,
        )
        .await
    }

    /// [`Node::spawn_with_env_mounts_and_wait`] running `bin` instead of
    /// this checkout's test node.
    /// # Panics
    ///
    /// Panics if the container fails to start or never satisfies `wait`.
    #[expect(
        clippy::too_many_arguments,
        reason = "a thin wrapper over spawn_binary_with_wait, itself already carrying the \
                  same too-many-arguments allowance for the same reason: every parameter is \
                  independent container-boot context"
    )]
    pub async fn spawn_binary_with_env_mounts_and_wait<W: WaitStrategy + 'static>(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
        mounts: &[(&str, &str)],
        bin: &Path,
        wait: impl Fn() -> W,
    ) -> Node {
        Self::spawn_binary_with_wait(
            net,
            cluster_name,
            alias,
            seeds,
            extra_env,
            mounts,
            bin,
            wait,
        )
        .await
    }

    /// [`Node::spawn_with_env`], but returns as soon as `wait` reports ready
    /// instead of waiting for the `testnode-ready` log line, for a caller
    /// that wants the guard back before the node has finished its cache
    /// warm-up, e.g. to observe `/metrics` the moment it starts serving,
    /// well before a `Mode::Replicated` cache's state transfer runs. A
    /// `Node` returned this way may not have a live control port yet: its
    /// own [`Node::command`] connections fail until `sundog-testnode`'s
    /// listener binds, same as connecting too early to any other port.
    /// # Panics
    ///
    /// Panics if the container fails to start or never satisfies `wait`.
    pub async fn spawn_with_env_and_wait<W: WaitStrategy + 'static>(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
        wait: impl Fn() -> W,
    ) -> Node {
        Self::spawn_binary_with_wait(
            net,
            cluster_name,
            alias,
            seeds,
            extra_env,
            &[],
            build_testnode(),
            wait,
        )
        .await
    }

    /// The actual container-boot logic every `spawn*` constructor shares,
    /// parametrized on the readiness check so [`Node::spawn_with_env_and_wait`]
    /// can substitute its own without duplicating the rest. `wait` builds that
    /// check, once per try: a start that a registry rate limits is tried again,
    /// see [`pull_retry`]. `mounts`, each a `(host_path, guest_path)` pair, is
    /// bind-mounted into the container alongside the test-node binary.
    /// # Panics
    ///
    /// Panics if the container fails to start or never satisfies `wait`.
    #[expect(
        clippy::too_many_arguments,
        reason = "every parameter is independent container-boot context every spawn* \
                  constructor shares; grouping any subset into a struct would only rename the \
                  same eight pieces of state"
    )]
    async fn spawn_binary_with_wait<W: WaitStrategy + 'static>(
        net: &Arc<Network>,
        cluster_name: &str,
        alias: &str,
        seeds: &[&str],
        extra_env: &[(&str, &str)],
        mounts: &[(&str, &str)],
        bin: &Path,
        wait: impl Fn() -> W,
    ) -> Node {
        rightsize_modules::register_default_backends();

        let image = base_image();
        let start = || {
            let mut container = Container::new(&image)
                .with_network(net)
                .with_network_aliases(&[alias])
                .with_exposed_ports(&[CONTROL_PORT, METRICS_PORT])
                .with_copy_file_to_container(
                    MountableFile::for_host_path(&bin.to_string_lossy()),
                    "/sundog-testnode",
                )
                .with_env("SUNDOG_SEEDS", &seeds.join(","))
                .with_command(&["/sundog-testnode", &gossip_cluster_name(cluster_name)]);
            for &(host_path, guest_path) in mounts {
                container = container.with_copy_file_to_container(
                    MountableFile::for_host_path(host_path),
                    guest_path,
                );
            }
            for &(key, value) in extra_env {
                container = container.with_env(key, value);
            }
            container.waiting_for(wait()).start()
        };
        let guard = pull_retry::start_waiting_out_rate_limits(&image, start, tokio::time::sleep)
            .await
            .expect("test-node container starts and becomes ready");

        let control_port = guard
            .get_mapped_port(CONTROL_PORT)
            .expect("invariant: control port was declared via with_exposed_ports");
        let metrics_port = guard
            .get_mapped_port(METRICS_PORT)
            .expect("invariant: metrics port was declared via with_exposed_ports");
        let log = follow_into_file(&guard, cluster_name, alias).await;
        Node {
            guard,
            control_port,
            metrics_port,
            _log: log,
        }
    }

    /// This node's Docker network alias / rightsize-assigned name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.guard.name()
    }

    /// `put k v`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `ok`.
    pub async fn put(&self, key: &str, value: &str) -> Result<(), String> {
        match self.command(&format!("put {key} {value}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(format!("unexpected reply to put: {other}")),
        }
    }

    /// `get k`, returning `Some(value)` on `val <v>` and `None` on `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply matches neither.
    pub async fn get(&self, key: &str) -> Result<Option<String>, String> {
        match self.command(&format!("get {key}")).await? {
            reply if reply == "none" => Ok(None),
            reply => reply
                .strip_prefix("val ")
                .map(str::to_string)
                .map(Some)
                .ok_or(reply),
        }
    }

    /// `fetch k`, returning `Some(value)` on `val <v>` and `None` on `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails, or the reply is `err ...` or
    /// matches neither `val <v>` nor `none`.
    pub async fn fetch(&self, key: &str) -> Result<Option<String>, String> {
        match self.command(&format!("fetch {key}")).await? {
            reply if reply == "none" => Ok(None),
            reply => reply
                .strip_prefix("val ")
                .map(str::to_string)
                .map(Some)
                .ok_or(reply),
        }
    }

    /// `getmany k1,k2,...`, `Cache::get_many` of `keys`: the pairs this
    /// node's own copy holds. A test node of a release before 0.6.16 has no
    /// such command.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `vals ...`.
    pub async fn get_many(&self, keys: &[&str]) -> Result<BTreeMap<String, String>, String> {
        parse_vals(&self.command(&format!("getmany {}", keys.join(","))).await?)
    }

    /// `fetchmany k1,k2,...`, `Cache::fetch_many` of `keys`: the pairs their
    /// owners hold. A test node of a release before 0.6.16 has no such command.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails, or the reply is `err ...` or
    /// not `vals ...`.
    pub async fn fetch_many(&self, keys: &[&str]) -> Result<BTreeMap<String, String>, String> {
        parse_vals(
            &self
                .command(&format!("fetchmany {}", keys.join(",")))
                .await?,
        )
    }

    /// `load k`, reading k through `"it"`'s loader: `Some(value)` on
    /// `val <v>` and `None` on `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails, or the reply is `err ...` or
    /// matches neither `val <v>` nor `none`.
    pub async fn load(&self, key: &str) -> Result<Option<String>, String> {
        match self.command(&format!("load {key}")).await? {
            reply if reply == "none" => Ok(None),
            reply => reply
                .strip_prefix("val ")
                .map(str::to_string)
                .map(Some)
                .ok_or(reply),
        }
    }

    /// `loads`, how many times this node's `"it"` loader has run.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not a number.
    pub async fn loads(&self) -> Result<u64, String> {
        let reply = self.command("loads").await?;
        reply
            .parse()
            .map_err(|_| format!("unexpected reply to loads: {reply}"))
    }

    /// `owners k`, the key's owning node ids in rendezvous score order.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or any id fails to parse.
    pub async fn owners(&self, key: &str) -> Result<Vec<u64>, String> {
        let reply = self.command(&format!("owners {key}")).await?;
        reply
            .split_whitespace()
            .map(|id| {
                id.parse()
                    .map_err(|error| format!("bad owner id {id:?}: {error}"))
            })
            .collect()
    }

    /// `explain k`, why a read of `k` answers what it answers on this node:
    /// the test node's `Cache::explain` of `"it"` as one parsed JSON object.
    /// The reply's fields are documented on `sundog-testnode`'s
    /// `explain_reply` module.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails, or the reply is `err ...` or
    /// not JSON.
    pub async fn explain(&self, key: &str) -> Result<serde_json::Value, String> {
        let reply = self.command(&format!("explain {key}")).await?;
        if !reply.starts_with('{') {
            return Err(reply);
        }
        serde_json::from_str(&reply).map_err(|error| format!("bad explain reply: {error}: {reply}"))
    }

    /// `id`, this node's own `NodeId` as a decimal `u64`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn node_id(&self) -> Result<u64, String> {
        self.command("id")
            .await?
            .parse()
            .map_err(|error| format!("bad id reply: {error}"))
    }

    /// `del k`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `ok`.
    pub async fn del(&self, key: &str) -> Result<(), String> {
        match self.command(&format!("del {key}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(format!("unexpected reply to del: {other}")),
        }
    }

    /// `count`, the node's live-entry count including replicated writes.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn count(&self) -> Result<usize, String> {
        self.command("count")
            .await?
            .parse()
            .map_err(|error| format!("bad count reply: {error}"))
    }

    /// `fill n`, bulk-inserting `k0..kn` locally with no control round trip
    /// per entry.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the node reports an error.
    pub async fn fill(&self, count: u32) -> Result<(), String> {
        match self.command(&format!("fill {count}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(other.to_string()),
        }
    }

    /// `churn n`, running `n` back-to-back insert/remove operations (3:1
    /// mix) on the node's short-TTL `"churn"` cache over a fixed key space.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or an operation fails mid-run.
    pub async fn churn(&self, ops: u32) -> Result<(), String> {
        match self.command(&format!("churn {ops}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(other.to_string()),
        }
    }

    /// `ccount`, the live-entry count of the node's short-TTL `"churn"` cache.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn churn_count(&self) -> Result<usize, String> {
        self.command("ccount")
            .await?
            .parse()
            .map_err(|error| format!("bad ccount reply: {error}"))
    }

    /// `bigfill n bytes`, bulk-inserting `big0..bign` with a deterministic
    /// `bytes`-sized value each.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the node reports an error.
    pub async fn big_fill(&self, count: u32, bytes: usize) -> Result<(), String> {
        match self
            .command(&format!("bigfill {count} {bytes}"))
            .await?
            .as_str()
        {
            "ok" => Ok(()),
            other => Err(other.to_string()),
        }
    }

    /// `bigcheck i bytes`: the node regenerates `bigi`'s expected value and
    /// byte-compares it, replying `ok`, `bad ...`, or `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn big_check(&self, index: u32, bytes: usize) -> Result<String, String> {
        self.command(&format!("bigcheck {index} {bytes}")).await
    }

    /// `bigput bytes`, inserting one `bytes`-sized value under the fixed
    /// large-value key, replying `ok` or `err ...`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn big_put(&self, bytes: usize) -> Result<String, String> {
        self.command(&format!("bigput {bytes}")).await
    }

    /// `bigverify bytes`, content-checking the fixed large-value key the way
    /// [`Node::big_check`] does for `bigi` keys.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn big_verify(&self, bytes: usize) -> Result<String, String> {
        self.command(&format!("bigverify {bytes}")).await
    }

    /// `pnfill n`, bulk-incrementing `pn0..pn(n-1)` by one from this node on
    /// the `"pn"` `PnCounter` cache, no control round trip per entry.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the node reports an error.
    pub async fn pn_fill(&self, count: u32) -> Result<(), String> {
        match self.command(&format!("pnfill {count}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(other.to_string()),
        }
    }

    /// `pncount`, the `"pn"` cache's live-entry count.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn pn_count(&self) -> Result<usize, String> {
        self.command("pncount")
            .await?
            .parse()
            .map_err(|error| format!("bad pncount reply: {error}"))
    }

    /// `pnbytes n`, the summed resident encoded size of `pn0..pn(n-1)` on
    /// this node: the record bytes a cold join or a state transfer carries
    /// for those counters.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn pn_bytes(&self, count: u32) -> Result<u64, String> {
        self.command(&format!("pnbytes {count}"))
            .await?
            .parse()
            .map_err(|error| format!("bad pnbytes reply: {error}"))
    }

    /// `pndump k`, key `k`'s resident counter in its `Debug` form, or
    /// `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn pn_dump(&self, key: &str) -> Result<String, String> {
        self.command(&format!("pndump {key}")).await
    }

    /// `pnget k`, returning `Some(value)` on `val <v>` and `None` on `none`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply matches neither.
    pub async fn pn_get(&self, key: &str) -> Result<Option<i64>, String> {
        match self.command(&format!("pnget {key}")).await? {
            reply if reply == "none" => Ok(None),
            reply => reply
                .strip_prefix("val ")
                .and_then(|value| value.parse::<i64>().ok())
                .map(Some)
                .ok_or(reply),
        }
    }

    /// `osadd k e`, merging an [`sundog::crdt::OrSet::add`] delta tagged
    /// with this node's own current writer identity into key `k` of the
    /// `"os"` cache.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `ok`.
    pub async fn os_add(&self, key: &str, elem: &str) -> Result<(), String> {
        match self.command(&format!("osadd {key} {elem}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(other.to_string()),
        }
    }

    /// `osmembers k`: `None` for a key never written, `Some(members)`,
    /// alphabetically sorted per `sundog-testnode`'s own rendering, for a
    /// key that has been written, `Some(vec![])` included if every element
    /// has since been removed (a written, currently empty set is not the
    /// same as an unwritten key).
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn os_members(&self, key: &str) -> Result<Option<Vec<String>>, String> {
        let reply = self.command(&format!("osmembers {key}")).await?;
        if reply == "none" {
            return Ok(None);
        }
        if reply.is_empty() {
            return Ok(Some(Vec::new()));
        }
        Ok(Some(reply.split_whitespace().map(str::to_string).collect()))
    }

    /// `fwdskew <ahead-ms> k v`: sends every other member a `Mode::Distributed`
    /// forward of `k = v` stamped `ahead` past this node's clock, from a writer
    /// in no member's view, and returns how many members took the connection.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `sent=<n>`.
    pub async fn forward_skewed(
        &self,
        ahead: Duration,
        key: &str,
        value: &str,
    ) -> Result<usize, String> {
        let reply = self
            .command(&format!("fwdskew {} {key} {value}", ahead.as_millis()))
            .await?;
        reply
            .strip_prefix("sent=")
            .and_then(|sent| sent.parse().ok())
            .ok_or_else(|| format!("unexpected reply to fwdskew: {reply}"))
    }

    /// `drop k`, dropping `k`'s local copy with no tombstone and no fan-out,
    /// as if a `Replicate` for it never arrived.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not `ok`.
    pub async fn drop_key(&self, key: &str) -> Result<(), String> {
        match self.command(&format!("drop {key}")).await?.as_str() {
            "ok" => Ok(()),
            other => Err(format!("unexpected reply to drop: {other}")),
        }
    }

    /// `netstats`, this node's total wire frames and bytes sent since start.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply isn't `<frames>
    /// <bytes>`.
    pub async fn netstats(&self) -> Result<(u64, u64), String> {
        let reply = self.command("netstats").await?;
        let (frames, bytes) = reply
            .split_once(' ')
            .ok_or_else(|| format!("bad netstats reply: {reply:?}"))?;
        let frames = frames
            .parse()
            .map_err(|error| format!("bad netstats frames: {error}"))?;
        let bytes = bytes
            .parse()
            .map_err(|error| format!("bad netstats bytes: {error}"))?;
        Ok((frames, bytes))
    }

    /// `peers`, the node's live peer count as membership currently reports it.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is not numeric.
    pub async fn peers(&self) -> Result<usize, String> {
        self.command("peers")
            .await?
            .parse()
            .map_err(|error| format!("bad peers reply: {error}"))
    }

    /// `digest`, this node's order-independent xxh3 digest of `"it"`'s live
    /// content (see `sundog-testnode`'s module docs for the exact formula):
    /// two nodes holding identical content return the same digest, and any
    /// single differing, missing, or extra entry changes it.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply isn't 16 hex digits.
    pub async fn digest(&self) -> Result<u64, String> {
        let reply = self.command("digest").await?;
        u64::from_str_radix(&reply, 16).map_err(|error| format!("bad digest reply: {error}"))
    }

    /// `members`, an observer's per-status member counts:
    /// `live=<n> departing=<n> left=<n> down=<n> anon=<n>`.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails.
    pub async fn members(&self) -> Result<String, String> {
        self.command("members").await
    }

    /// `share <cache> <owners> <node_id>`, an observer's count of the parts
    /// `node_id` owns in `cache` at `owners` owners per part; `None` when
    /// the observer sees no member eligible for that cache.
    /// # Errors
    ///
    /// Returns `Err` if the connection fails or the reply is neither `none`
    /// nor numeric.
    pub async fn share(
        &self,
        cache: &str,
        owners: u8,
        node_id: u64,
    ) -> Result<Option<u64>, String> {
        let reply = self
            .command(&format!("share {cache} {owners} {node_id}"))
            .await?;
        if reply == "none" {
            return Ok(None);
        }
        reply
            .parse()
            .map(Some)
            .map_err(|error| format!("bad share reply {reply:?}: {error}"))
    }

    /// `GET /metrics` on this node's mapped `METRICS_PORT`, returning the raw
    /// Prometheus text-exposition body: `sundog-testnode` built with
    /// sundog's `prometheus` feature serves it via
    /// `ClusterBuilder::prometheus_listen`. A fresh connection per call, like
    /// [`Node::command`].
    /// # Errors
    ///
    /// Returns `Err` if the connection fails, or the response has no
    /// `\r\n\r\n` header/body separator.
    pub async fn metrics(&self) -> Result<String, String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.metrics_port))
            .await
            .map_err(|error| format!("connect to {}: {error}", self.metrics_port))?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .map_err(|error| format!("write: {error}"))?;
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .map_err(|error| format!("read: {error}"))?;
        response
            .split_once("\r\n\r\n")
            .map(|(_, body)| body.to_string())
            .ok_or_else(|| format!("no header/body separator in metrics response: {response:?}"))
    }

    /// This node's captured container logs (stdout/stderr). Never fails: a
    /// backend error is folded into the returned string instead, since the
    /// only caller is already mid-panic over a different failure.
    #[must_use]
    pub async fn logs(&self) -> String {
        self.guard
            .logs()
            .await
            .unwrap_or_else(|error| format!("<failed to fetch logs for {}: {error}>", self.name()))
    }

    /// `crash`: sends the command, waits for the backend to confirm the
    /// container process died, then removes the (already-dead)
    /// container so `name()`'s alias is free for a fresh [`Node::spawn`].
    ///
    /// `ContainerGuard::is_running` only tracks whether this guard's own
    /// `stop()` has run, so it has no way to observe a death this process
    /// didn't itself cause; death is detected the way the backend
    /// itself would notice: `docker exec` against an exited container
    /// fails, so polling `exec` until it errors is that confirmation.
    /// # Errors
    ///
    /// Returns `Err` if the container has not died within
    /// [`CRASH_WAIT`], or if the cleanup `stop()`/remove afterward fails.
    pub async fn crash(self) -> Result<(), String> {
        // The reply is flushed before the process exits, but the connection
        // can still race the exit on a loaded runner, so a failed round trip
        // here is not itself a failure to crash.
        let _ = self.command("crash").await;

        let deadline = tokio::time::Instant::now() + CRASH_WAIT;
        while self.guard.exec(&["true"]).await.is_ok() {
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "{} did not stop within {CRASH_WAIT:?} of crash",
                    self.name()
                ));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        self.stop().await
    }

    /// Sends one control-protocol line and returns its single-line reply,
    /// over a fresh connection per call.
    async fn command(&self, line: &str) -> Result<String, String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.control_port))
            .await
            .map_err(|error| format!("connect to {}: {error}", self.control_port))?;
        stream
            .write_all(format!("{line}\n").as_bytes())
            .await
            .map_err(|error| format!("write: {error}"))?;
        let mut reply = String::new();
        BufReader::new(stream)
            .read_line(&mut reply)
            .await
            .map_err(|error| format!("read: {error}"))?;
        Ok(reply.trim_end().to_string())
    }

    /// Stops and removes the container, ahead of `ContainerGuard`'s own
    /// cleanup so a failure's output stays free of unrelated containers.
    /// # Errors
    ///
    /// Returns `Err` if the backend's stop or remove call fails.
    pub async fn stop(self) -> Result<(), String> {
        self.guard.stop().await.map_err(|error| error.to_string())
    }
}

/// The pairs of a `getmany`/`fetchmany` reply: `vals` alone, or `vals`, a
/// space and `k=v` pairs joined by commas.
/// # Errors
///
/// Returns the reply itself when it has any other shape, an `err ...` reply
/// included.
pub fn parse_vals(reply: &str) -> Result<BTreeMap<String, String>, String> {
    if reply == "vals" {
        return Ok(BTreeMap::new());
    }
    reply
        .strip_prefix("vals ")
        .ok_or_else(|| reply.to_string())?
        .split(',')
        .map(|pair| {
            pair.split_once('=')
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .ok_or_else(|| reply.to_string())
        })
        .collect()
}

/// Polls `cond` on a short fixed cadence until it returns `true`, or panics
/// once `timeout` elapses.
/// # Panics
///
/// Panics if `cond` has not returned `true` by `timeout`.
pub async fn eventually<F, Fut>(timeout: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cond().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition not met within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Substrings [`eventually_with_logs`] drops from a timeout's log dump: a
/// leaked previous test's containers spam these at `warn`, crowding out
/// the capped tail. Counted and reported rather than silently dropped.
const CHITCHAT_MARKERS: [&str; 2] = [
    "addressed to a different cluster",
    "message rejected by peer: wrong cluster",
];

/// [`eventually`], but on a timeout, prints each node's captured logs (last
/// 1500 lines, [`CHITCHAT_MARKERS`] filtered and counted) and its
/// `sundog_`-prefixed Prometheus metrics to stderr before panicking, so CI
/// carries enough tracing to diagnose the failure without reproducing it.
/// # Panics
///
/// Panics if `cond` has not returned `true` by `timeout`.
pub async fn eventually_with_logs<F, Fut>(timeout: Duration, nodes: &[&Node], mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cond().await {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            dump_node_state(nodes).await;
            panic!("condition not met within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// [`eventually_with_logs`] for a wait that can say why it has not held
/// yet: `cond` returns `Ok(())` once the wait is over and `Err(seen)`
/// describing what it saw otherwise. On a timeout the panic names `label`
/// and carries the last `seen`, after the same log and metrics dump.
/// # Panics
///
/// Panics if `cond` has not returned `Ok` by `timeout`.
pub async fn eventually_reporting<F, Fut>(
    label: &str,
    timeout: Duration,
    nodes: &[&Node],
    mut cond: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), String>>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let Err(seen) = cond().await else {
            return;
        };
        if tokio::time::Instant::now() >= deadline {
            dump_node_state(nodes).await;
            panic!("{label}: condition not met within {timeout:?}; last seen: {seen}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Waits until every one of `nodes`, the whole cluster, names the same owners
/// of `key` and each owner would answer a peer for it, and returns those
/// owners in rendezvous order. [`wait_for_peers`] proves neither. A node ranks
/// a peer only once the peer's cache advert arrives, so one asked right after
/// a join can name an owner the key is about to leave. An owner still pulling
/// the key's part declines a load, which then runs on the node that asked and
/// is stored nowhere.
/// # Panics
///
/// Panics if the owners have not settled within 30 seconds.
pub async fn wait_for_settled_owners(nodes: &[&Node], key: &str) -> Vec<u64> {
    let settled = std::cell::RefCell::new(Vec::new());
    eventually_reporting(
        "every node names the same owners of the key and each would answer",
        Duration::from_secs(30),
        nodes,
        || async {
            let mut replies = Vec::new();
            for node in nodes {
                replies.push(node.explain(key).await?);
            }
            let owners = settled_owners(&replies)?;
            settled.replace(owners);
            Ok(())
        },
    )
    .await;
    settled.into_inner()
}

/// The owners `replies` name, one `explain` of a key from every node of the
/// cluster, in rendezvous order.
/// # Errors
///
/// Describes what is unsettled: the nodes name different owners or none, or
/// an owner would decline a peer's request for the key.
pub fn settled_owners(replies: &[serde_json::Value]) -> Result<Vec<u64>, String> {
    let named: Vec<&serde_json::Value> = replies
        .iter()
        .map(|reply| &reply["distributed"]["owners"])
        .collect();
    let owners = named
        .first()
        .and_then(|owners| owners.as_array())
        .filter(|owners| !owners.is_empty() && named.iter().all(|other| *other == named[0]))
        .ok_or_else(|| format!("the nodes name {named:?}"))?;
    owners
        .iter()
        .map(|owner| {
            let serves = replies
                .iter()
                .find(|reply| reply["node"] == *owner)
                .map(|reply| &reply["distributed"]["serves_peers"]);
            if !serves.is_some_and(|serves| serves == "serve" || serves == "miss") {
                return Err(format!("owner {owner} answers a peer with {serves:?}"));
            }
            owner
                .as_str()
                .and_then(|id| u64::from_str_radix(id, 16).ok())
                .ok_or_else(|| format!("bad owner id {owner}"))
        })
        .collect()
}

/// Prints each of `nodes`' captured log tail and `sundog_` metrics to
/// stderr, for the timeout paths of [`eventually_with_logs`] and
/// [`eventually_reporting`].
async fn dump_node_state(nodes: &[&Node]) {
    const TAIL_LINES: usize = 1500;

    for (index, node) in nodes.iter().enumerate() {
        let logs = node.logs().await;
        let mut chitchat_lines = 0usize;
        let kept: Vec<&str> = logs
            .lines()
            .filter(|line| {
                let is_chitchat = CHITCHAT_MARKERS.iter().any(|marker| line.contains(*marker));
                if is_chitchat {
                    chitchat_lines += 1;
                }
                !is_chitchat
            })
            .collect();
        let tail: Vec<&str> = kept.iter().rev().take(TAIL_LINES).copied().collect();
        eprintln!(
            "----- node[{index}] {} (last {} lines) -----",
            node.name(),
            tail.len()
        );
        if chitchat_lines > 0 {
            eprintln!(
                "  ({chitchat_lines} cross-cluster gossip chitchat line(s) filtered out \
                 of this node's log, likely from a previous test's still-running \
                 containers)"
            );
        }
        for line in tail.into_iter().rev() {
            eprintln!("{line}");
        }
        eprintln!("----- node[{index}] {} metrics -----", node.name());
        match node.metrics().await {
            Ok(body) => {
                for line in body.lines() {
                    if line.starts_with("# HELP") || line.starts_with("# TYPE") {
                        continue;
                    }
                    let metric_name = line
                        .split(|c: char| c == '{' || c.is_whitespace())
                        .next()
                        .unwrap_or("");
                    if !metric_name.starts_with("sundog_") || metric_name.ends_with("_bucket") {
                        continue;
                    }
                    eprintln!("{line}");
                }
            }
            Err(error) => eprintln!("{error}"),
        }
    }
}

/// Every `sundog-testnode` binds gossip on this fixed port; a seed string
/// is `<alias>:<GOSSIP_PORT>`, resolved via DNS against the alias.
pub const GOSSIP_PORT: u16 = 7946;

/// A seed string for `alias`, in the `<alias>:<GOSSIP_PORT>` shape every
/// `sundog-testnode` resolves via DNS.
pub fn seed(alias: &str) -> String {
    format!("{alias}:{GOSSIP_PORT}")
}

/// Bound on [`wait_for_peers`]' wait for `Node::peers` to reach the
/// expected count.
const PEER_WAIT: Duration = Duration::from_secs(30);

/// Waits for every one of `nodes` to report `expected` peers.
pub async fn wait_for_peers(nodes: &[&Node], expected: usize) {
    for node in nodes {
        eventually(PEER_WAIT, || async { node.peers().await == Ok(expected) }).await;
    }
}

/// Spawns a 3-node cluster under `cluster_name`: `n1` with no seeds, `n2`
/// seeded on `n1`, `n3` seeded on `n1` and `n2`, then waits for every node
/// to see both peers before returning.
/// # Panics
///
/// Panics if any node fails to start or become ready, or if any node has
/// not converged on 2 peers within [`PEER_WAIT`].
pub async fn spawn_trio(net: &Arc<Network>, cluster_name: &str) -> (Node, Node, Node) {
    let n1 = Node::spawn(net, cluster_name, "n1", &[]).await;
    let n2 = Node::spawn(net, cluster_name, "n2", &[&seed("n1")]).await;
    let n3 = Node::spawn(net, cluster_name, "n3", &[&seed("n1"), &seed("n2")]).await;
    wait_for_peers(&[&n1, &n2, &n3], 2).await;
    (n1, n2, n3)
}

/// A `Vec<Node>` that stops every node it still holds, in a blocking
/// [`Drop`]: a panic-only backstop so a failed test's containers stop
/// gossiping into the next test's network instead of waiting on
/// `rightsize::ContainerGuard`'s own backgrounded teardown.
///
/// A test pushes spawned nodes onto `fleet.0` and, on success, calls
/// [`Fleet::take`] to stop them explicitly; `drop` only acts otherwise.
pub struct Fleet(pub Vec<Node>);

impl Fleet {
    /// Empties the fleet and returns its nodes, for the success path to
    /// stop explicitly, leaving `Fleet::drop` nothing to do.
    pub fn take(&mut self) -> Vec<Node> {
        std::mem::take(&mut self.0)
    }
}

impl Drop for Fleet {
    fn drop(&mut self) {
        let nodes = std::mem::take(&mut self.0);
        if nodes.is_empty() {
            return; // the success path already took them; nothing to stop.
        }
        // `Node::stop` is async, and this `Drop` may run inside a Tokio
        // runtime, where `block_on` would panic rather than nest. A
        // dedicated OS thread with its own runtime joins back instead.
        let spawned = std::thread::Builder::new()
            .name("fleet-panic-stop".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("invariant: a throwaway current-thread runtime always builds");
                runtime.block_on(async move {
                    for node in nodes {
                        let name = node.name().to_string();
                        if let Err(error) = node.stop().await {
                            eprintln!("Fleet::drop: best-effort stop of {name} failed: {error}");
                        }
                    }
                });
            });
        match spawned {
            Ok(handle) => {
                if handle.join().is_err() {
                    eprintln!("Fleet::drop: the panic-stop thread itself panicked");
                }
            }
            Err(error) => {
                eprintln!("Fleet::drop: failed to spawn the panic-stop thread: {error}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lines of `workflow`'s job `job`, empty when it has no such job. The
    /// job ends at the first line that is indented less than a job's body and
    /// is neither blank nor a comment.
    fn job_lines<'a>(workflow: &'a str, job: &str) -> impl Iterator<Item = &'a str> {
        let header = format!("  {job}:");
        workflow
            .lines()
            .skip_while(move |line| *line != header)
            .skip(1)
            .take_while(|line| {
                let text = line.trim_start();
                line.starts_with("    ") || text.is_empty() || text.starts_with('#')
            })
    }

    #[test]
    fn the_declared_protocol_is_read_from_a_wire_source() {
        let source = "//! wire\n\n/// The version.\npub const PROTOCOL_VERSION: u16 = 10;\n\
                      pub const PROTOCOL_FETCH_MANY: u16 = 7;\n";
        assert_eq!(declared_protocol_version(source), Some(10));
        assert_eq!(
            declared_protocol_version("    pub const PROTOCOL_VERSION: u16 = 9;"),
            Some(9)
        );
    }

    #[test]
    fn a_source_that_declares_no_protocol_gives_none() {
        for source in [
            "",
            "pub const PROTOCOL_FETCH_MANY: u16 = 10;",
            "// pub const PROTOCOL_VERSION: u16 = 10;",
            "pub const PROTOCOL_VERSION: u16 = ten;",
            "pub const PROTOCOL_VERSION: u16 = 10",
            "pub const PROTOCOL_VERSION: u16 = 70000;",
        ] {
            assert_eq!(declared_protocol_version(source), None, "{source:?}");
        }
    }

    #[test]
    fn this_checkout_declares_the_protocol_it_speaks() {
        let wire = std::fs::read_to_string(workspace_root().join("sundog/src/wire.rs"))
            .expect("wire.rs is readable");
        assert_eq!(
            declared_protocol_version(&wire),
            Some(sundog::wire::PROTOCOL_VERSION)
        );
    }

    #[test]
    fn job_lines_stop_where_the_next_job_starts() {
        let workflow = "jobs:\n  one:\n    env:\n\n  # about two\n      A: 1\n  two:\n      B: 2\n";
        assert_eq!(
            job_lines(workflow, "one").collect::<Vec<_>>(),
            ["    env:", "", "  # about two", "      A: 1"]
        );
        assert_eq!(
            job_lines(workflow, "two").collect::<Vec<_>>(),
            ["      B: 2"]
        );
        assert_eq!(job_lines(workflow, "three").count(), 0);
    }

    #[test]
    fn every_workflow_that_starts_test_nodes_pulls_the_mirrored_base_image() {
        // The packaged crate ships these tests without the repository's
        // `.github`, so there is no workflow to hold to the default there.
        if !workspace_root().join(".github").exists() {
            return;
        }
        // Matched whole, so a commented-out or step-level entry does not count.
        let line =
            format!("      SUNDOG_TEST_BASE_IMAGE: mirror.gcr.io/library/{DEFAULT_BASE_IMAGE}");
        for (name, job) in [
            ("ci.yml", "containers"),
            ("weekly-chaos.yml", "chaos-fresh-seed"),
        ] {
            let path = workspace_root().join(".github/workflows").join(name);
            let workflow = std::fs::read_to_string(&path).expect("the workflow is readable");
            assert!(
                job_lines(&workflow, job).any(|l| l == line),
                "job `{job}` of {name} lacks `{line}`"
            );
        }
    }
}
