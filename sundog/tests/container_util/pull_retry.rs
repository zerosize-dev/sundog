//! Waits out a registry rate limit when a container start hits one. The
//! container harness and `sundog-bench` compile this one file.
//!
//! rightsize retries a failed pull once, after two seconds, which does not
//! outlast a per-minute quota. Only a rate limit is tried again here: every
//! other start failure returns at once.

// Over the `allow(dead_code)` of `container_util`: only the harness's and the
// bench's container starts call `start_waiting_out_rate_limits`, so a start
// that goes around it fails the build.
#![deny(dead_code)]

use std::fmt::Display;
use std::future::Future;
use std::io::Write;
use std::time::Duration;

/// The wait before each further try of a rate-limited start.
const WAITS: [Duration; 3] = [
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(120),
];

/// What a registry's rate limit reads as, in lower case. A bare `429` is not
/// one of them: a digest or a port can contain it. Nor is a bare `quota
/// exceeded`: a full disk quota reads that way when a layer is unpacked.
const RATE_LIMIT_MARKERS: [&str; 3] = [
    "too many requests",
    "toomanyrequests",
    "quota exceeded for quota metric",
];

/// Whether `error` is an image pull that a registry answered with its rate
/// limit.
#[must_use]
pub fn is_registry_rate_limit(error: &str) -> bool {
    if !error.contains("could not pull image") {
        return false;
    }
    let error = error.to_ascii_lowercase();
    RATE_LIMIT_MARKERS
        .iter()
        .any(|marker| error.contains(marker))
}

/// The wait before the next try once `retries_done` retries are spent, or
/// `None` to give up.
#[must_use]
pub fn wait_before_retry(retries_done: usize) -> Option<Duration> {
    WAITS.get(retries_done).copied()
}

/// Calls `start` until it succeeds, waiting with `sleep` after each registry
/// rate limit for as long as [`wait_before_retry`] allows. Each wait is
/// announced on standard error.
///
/// # Errors
///
/// Returns the error of `start` at once when it is not a registry rate limit,
/// and the last one when the waits are spent.
pub async fn start_waiting_out_rate_limits<T, E, Started, Slept>(
    image: &str,
    start: impl FnMut() -> Started,
    sleep: impl FnMut(Duration) -> Slept,
) -> Result<T, E>
where
    E: Display,
    Started: Future<Output = Result<T, E>>,
    Slept: Future<Output = ()>,
{
    // Not `eprintln!`: the test harness captures that from a passing test,
    // and a job that recovers must still show the rate limit in its log. A
    // write to `std::io::stderr()` is not captured.
    start_logging_to(&mut std::io::stderr(), image, start, sleep).await
}

/// [`start_waiting_out_rate_limits`], announcing each wait on `log`.
async fn start_logging_to<T, E, Started, Slept>(
    log: &mut impl Write,
    image: &str,
    mut start: impl FnMut() -> Started,
    mut sleep: impl FnMut(Duration) -> Slept,
) -> Result<T, E>
where
    E: Display,
    Started: Future<Output = Result<T, E>>,
    Slept: Future<Output = ()>,
{
    let mut retries = 0;
    loop {
        let error = match start().await {
            Ok(started) => return Ok(started),
            Err(error) => error,
        };
        let Some(wait) =
            wait_before_retry(retries).filter(|_| is_registry_rate_limit(&error.to_string()))
        else {
            return Err(error);
        };
        retries += 1;
        let _ = writeln!(
            log,
            "registry rate limit on {image}: retry {retries} in {wait:?}: {error}"
        );
        sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Docker Hub's answer to an anonymous pull from a shared address.
    const HUB_LIMIT: &str = r#"docker could not pull image 'alpine:3.22' (HTTP 500, retried once): {"message":"unknown: failed to resolve reference \"docker.io/library/alpine:3.22\": unexpected status from HEAD request to https://registry-1.docker.io/v2/library/alpine/manifests/3.22: 429 Too Many Requests"}"#;

    /// A pull-through cache's answer once its own upstream quota is spent.
    const MIRROR_QUOTA: &str = "docker could not pull image \
        'mirror.gcr.io/olricio/olricd:latest' (error in the pull stream, retried once): \
        error from registry: Quota exceeded for quota metric 'Read requests to external \
        upstream hosts per organization per host in the US multi-region' and limit 'Read \
        requests to external upstream hosts per organization per host in the US \
        multi-region per minute per host' of service 'artifactregistry.googleapis.com' for \
        consumer 'project_number:342927644502'.";

    /// The registry API's error code, without the HTTP reason phrase.
    const ERROR_CODE: &str = "docker could not pull image 'redis:8' (error in the pull stream, \
        retried once): TOOMANYREQUESTS: You have reached your pull rate limit.";

    #[test]
    fn a_pull_a_registry_rate_limits_is_recognized() {
        for error in [HUB_LIMIT, MIRROR_QUOTA, ERROR_CODE] {
            assert!(is_registry_rate_limit(error), "{error}");
        }
    }

    #[test]
    fn other_failures_are_not_a_rate_limit() {
        for error in [
            "docker could not pull image 'redis:0' (HTTP 404): \
             {\"message\":\"manifest for redis:0 not found: manifest unknown\"}",
            // A digest that contains 429.
            "docker could not pull image 'redis@sha256:a429f' (HTTP 404): manifest unknown",
            "the server on port 42900 answered 429 Too Many Requests",
            // The daemon's own disk, not a registry.
            "docker could not pull image 'redis:8' (error in the pull stream, retried once): \
             failed to register layer: write /usr/bin/redis-server: disk quota exceeded",
            "",
        ] {
            assert!(!is_registry_rate_limit(error), "{error}");
        }
    }

    #[test]
    fn the_waits_double_from_30_seconds_and_stop_after_three() {
        assert_eq!(wait_before_retry(0), Some(Duration::from_secs(30)));
        assert_eq!(wait_before_retry(1), Some(Duration::from_secs(60)));
        assert_eq!(wait_before_retry(2), Some(Duration::from_secs(120)));
        assert_eq!(wait_before_retry(3), None);
    }

    /// Runs the loop over `script`, one result per start, and returns its
    /// result, the number of starts, the waits in order and what it logs.
    /// Nothing sleeps.
    async fn run(
        script: &[Result<u8, &str>],
    ) -> (Result<u8, String>, usize, Vec<Duration>, String) {
        let mut starts = 0;
        let mut waits = Vec::new();
        let mut log = Vec::new();
        let result = start_logging_to(
            &mut log,
            "scripted-test-image",
            || {
                let result = script[starts].map_err(str::to_string);
                starts += 1;
                std::future::ready(result)
            },
            |wait| {
                waits.push(wait);
                std::future::ready(())
            },
        )
        .await;
        (result, starts, waits, String::from_utf8(log).unwrap())
    }

    /// The line logged before retry number `retry`.
    fn line(retry: usize, wait: &str, error: &str) -> String {
        format!("registry rate limit on scripted-test-image: retry {retry} in {wait}: {error}\n")
    }

    #[tokio::test]
    async fn a_start_that_succeeds_runs_once() {
        assert_eq!(run(&[Ok(7)]).await, (Ok(7), 1, Vec::new(), String::new()));
    }

    #[tokio::test]
    async fn a_rate_limited_start_runs_again_after_each_wait() {
        assert_eq!(
            run(&[Err(HUB_LIMIT), Err(MIRROR_QUOTA), Ok(7)]).await,
            (
                Ok(7),
                3,
                vec![Duration::from_secs(30), Duration::from_secs(60)],
                line(1, "30s", HUB_LIMIT) + &line(2, "60s", MIRROR_QUOTA)
            )
        );
    }

    #[tokio::test]
    async fn another_failure_returns_at_once() {
        let error = "docker could not pull image 'redis:0' (HTTP 404): manifest unknown";
        assert_eq!(
            run(&[Err(error), Ok(7)]).await,
            (Err(error.to_string()), 1, Vec::new(), String::new())
        );
    }

    #[tokio::test]
    async fn a_rate_limit_that_outlasts_the_waits_returns_the_last_error() {
        assert_eq!(
            run(&[
                Err(HUB_LIMIT),
                Err(HUB_LIMIT),
                Err(HUB_LIMIT),
                Err(MIRROR_QUOTA),
                Ok(7),
            ])
            .await,
            (
                Err(MIRROR_QUOTA.to_string()),
                4,
                vec![
                    Duration::from_secs(30),
                    Duration::from_secs(60),
                    Duration::from_secs(120)
                ],
                [("30s", 1), ("60s", 2), ("120s", 3)]
                    .map(|(wait, retry)| line(retry, wait, HUB_LIMIT))
                    .concat()
            )
        );
    }
}
