//! The `getmany` and `fetchmany` commands: their argument, their reply line and their dispatch.

use std::collections::HashMap;

use super::*;
use crate::batch_reads::{batch_reply, parse_keys};

#[test]
fn parse_keys_splits_on_commas_and_needs_a_key() {
    assert_eq!(
        parse_keys(Some("b,a,b")),
        Some(vec!["b".to_string(), "a".to_string(), "b".to_string()])
    );
    assert_eq!(parse_keys(Some(",a,")), Some(vec!["a".to_string()]));
    assert_eq!(parse_keys(Some(",")), None);
    assert_eq!(parse_keys(None), None);
}

#[test]
fn batch_reply_sorts_the_pairs_and_reports_an_error() {
    let values: HashMap<String, String> = [("c", "3"), ("a", "1"), ("b", "2")]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    assert_eq!(batch_reply(Ok::<_, String>(values)), "vals a=1,b=2,c=3");
    assert_eq!(batch_reply(Ok::<_, String>(HashMap::new())), "vals");
    assert_eq!(batch_reply(Err("boom")), "err boom");
}

/// Writes `c`, `a` and `b` to `node`, deletes `b`, and checks `command`'s
/// replies over them.
async fn assert_batch_command(node: &TestNode, command: &str) {
    for line in ["put c 3", "put a 1", "put b 2", "del b"] {
        assert_eq!(reply_line(node.dispatch(line).await), "ok", "{line}");
    }
    for (keys, reply) in [
        ("c,a", "vals a=1,c=3"),
        ("c,missing,b,a", "vals a=1,c=3"),
        ("a,a,c,a", "vals a=1,c=3"),
        ("missing,b", "vals"),
    ] {
        assert_eq!(
            reply_line(node.dispatch(&format!("{command} {keys}")).await),
            reply,
            "{command} {keys}"
        );
    }
    for line in [command.to_string(), format!("{command} ,")] {
        assert_eq!(
            reply_line(node.dispatch(&line).await),
            format!("err {command} needs keys"),
            "{line:?}"
        );
    }
}

#[tokio::test]
async fn dispatch_through_test_node_getmany_returns_the_keys_that_have_a_value() {
    let node = test_node("testnode-dispatch-getmany").await;
    assert_batch_command(&node, "getmany").await;
    node.cluster.clone().shutdown().await;
}

#[tokio::test]
async fn dispatch_through_test_node_fetchmany_returns_the_keys_that_have_a_value() {
    let node = test_node("testnode-dispatch-fetchmany").await;
    assert_batch_command(&node, "fetchmany").await;
    node.cluster.clone().shutdown().await;
}
