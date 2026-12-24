//! The `getmany` and `fetchmany` commands: many keys of `"it"` read in one call.
//!
//! Both take one argument, the keys joined by commas, and reply `vals`
//! followed by a space and `k=v` pairs joined by commas, sorted by key, for
//! the keys that have a value: `vals` alone when none has one. Keys and
//! values that hold a comma, and keys that hold `=` or a space, have no
//! unambiguous form on this line.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;

use sundog::Cache;

use super::Reply;

/// The keys of a `getmany`/`fetchmany` argument, in the order given; `None`
/// when the argument is missing or holds no key.
pub(crate) fn parse_keys(arg: Option<&str>) -> Option<Vec<String>> {
    let keys: Vec<String> = arg?
        .split(',')
        .filter(|key| !key.is_empty())
        .map(str::to_string)
        .collect();
    (!keys.is_empty()).then_some(keys)
}

/// The reply line for one batch read: `vals ...` as the module documents it,
/// or `err <e>`.
pub(crate) fn batch_reply(result: Result<HashMap<String, String>, impl Display>) -> String {
    match result {
        Ok(values) if values.is_empty() => "vals".to_string(),
        Ok(values) => {
            let pairs: Vec<String> = values
                .into_iter()
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect();
            format!("vals {}", pairs.join(","))
        }
        Err(error) => format!("err {error}"),
    }
}

/// `getmany`/`fetchmany`, `"it"`'s two batch reads.
pub(crate) async fn batch_command(
    cache: &Cache<String, String>,
    command: &str,
    arg: Option<&str>,
) -> Reply {
    let Some(keys) = parse_keys(arg) else {
        return Reply::Line(format!("err {command} needs keys"));
    };
    Reply::Line(match command {
        // fetchmany k1,k2,... -> vals k=v,... | err <e>, `Cache::fetch_many`.
        "fetchmany" => batch_reply(cache.fetch_many(keys).await),
        // getmany k1,k2,... -> vals k=v,..., `Cache::get_many`.
        _ => batch_reply(Ok::<_, std::convert::Infallible>(
            cache.get_many(keys).await,
        )),
    })
}
