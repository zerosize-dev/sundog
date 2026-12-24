//! The batch read scenarios: `get_many` and `fetch_many` across a
//! distributed cluster, and the harness's reading of their replies.

use crate::container_util::{
    Fleet, Node, eventually_reporting, parse_vals, seed, wait_for_peers, wait_for_settled_owners,
};
use crate::distributed::collect_node_ids;
use crate::support::CONVERGE_WAIT;
use rightsize::Network;
use std::collections::BTreeMap;
use std::sync::Arc;

#[test]
fn a_batch_reply_reads_as_its_pairs_and_anything_else_as_an_error() {
    let pairs = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|&(key, value)| (key.to_string(), value.to_string()))
            .collect()
    };
    assert_eq!(parse_vals("vals"), Ok(pairs(&[])));
    assert_eq!(
        parse_vals("vals a=1,b=2"),
        Ok(pairs(&[("a", "1"), ("b", "2")]))
    );
    assert_eq!(parse_vals("vals a=x=y"), Ok(pairs(&[("a", "x=y")])));
    for reply in [
        "err fetchmany needs keys",
        "err unknown command \"getmany\"",
        "vals a",
        "valsa=1",
        "none",
        "",
    ] {
        assert_eq!(parse_vals(reply), Err(reply.to_string()), "{reply:?}");
    }
}

/// Waits until every node's `get_many` over `asked` is the pairs of
/// `expected` whose key it owns, per `owned`, one key list per node.
async fn wait_for_owned_copies(
    nodes: &[&Node],
    owned: &[Vec<String>],
    asked: &[&str],
    expected: &BTreeMap<String, String>,
) {
    eventually_reporting(
        "every node's get_many is exactly the pairs it owns",
        CONVERGE_WAIT,
        nodes,
        || async {
            for (node, owned) in nodes.iter().zip(owned) {
                let want: BTreeMap<String, String> = owned
                    .iter()
                    .filter_map(|key| Some((key.clone(), expected.get(key)?.clone())))
                    .collect();
                let got = node.get_many(asked).await?;
                if got != want {
                    return Err(format!("{}: got {got:?}, want {want:?}", node.name()));
                }
            }
            Ok(())
        },
    )
    .await;
}

/// Three nodes under two-owner `Mode::Distributed`, keys written through all
/// three: every node's `fetch_many` returns exactly the written pairs, never
/// written and deleted keys left out, and every node's `get_many` returns
/// exactly the pairs of the keys it owns.
#[tokio::test]
async fn distributed_batch_reads_return_exactly_the_live_pairs_of_the_keys_asked() {
    const CLUSTER: &str = "dist-batch-cluster";
    const KEYS: usize = 60;
    const DELETED: usize = 7;

    require_containers!();

    let net = Arc::new(Network::new_network());
    let mut fleet = Fleet(Vec::with_capacity(3));
    for (alias, seeds) in [
        ("n1", vec![]),
        ("n2", vec![seed("n1")]),
        ("n3", vec![seed("n1"), seed("n2")]),
    ] {
        let seeds: Vec<&str> = seeds.iter().map(String::as_str).collect();
        fleet
            .0
            .push(Node::spawn_distributed(&net, CLUSTER, alias, &seeds, Some(2)).await);
    }
    let nodes: Vec<&Node> = fleet.0.iter().collect();
    wait_for_peers(&nodes, 2).await;
    let ids = collect_node_ids(&nodes).await;

    let keys: Vec<String> = (0..KEYS).map(|i| format!("batch{i}")).collect();
    let mut owned = vec![Vec::new(); nodes.len()];
    for key in &keys {
        // Settled before the write, so no copy lands on a node about to
        // lose the part.
        wait_for_settled_owners(&nodes, key).await;
        for ((node, id), owned) in nodes.iter().zip(&ids).zip(&mut owned) {
            let owners = node.owners(key).await.expect("owners answers");
            assert_eq!(owners.len(), 2, "{key} has two owners");
            if owners.contains(id) {
                owned.push(key.clone());
            }
        }
    }
    for (node, owned) in nodes.iter().zip(&owned) {
        assert!(
            !owned.is_empty() && owned.len() < KEYS,
            "{} owns some of the keys and not all: {}",
            node.name(),
            owned.len()
        );
    }

    let mut expected = BTreeMap::new();
    for (i, key) in keys.iter().enumerate() {
        let value = format!("value{i}");
        nodes[i % nodes.len()]
            .put(key, &value)
            .await
            .expect("a write is taken");
        expected.insert(key.clone(), value);
    }
    let asked: Vec<&str> = keys
        .iter()
        .map(String::as_str)
        .chain(["absent0", "absent1", "absent2"])
        .collect();

    wait_for_owned_copies(&nodes, &owned, &asked, &expected).await;
    for node in &nodes {
        assert_eq!(
            node.fetch_many(&asked).await,
            Ok(expected.clone()),
            "fetchmany on {}",
            node.name()
        );
    }

    let deleted = &keys[DELETED];
    nodes[0].del(deleted).await.expect("the delete is taken");
    expected.remove(deleted);
    wait_for_owned_copies(&nodes, &owned, &asked, &expected).await;
    for node in &nodes {
        assert_eq!(
            node.fetch_many(&asked).await,
            Ok(expected.clone()),
            "fetchmany on {} after the delete",
            node.name()
        );
    }

    for node in fleet.take() {
        node.stop().await.expect("node stops");
    }
    net.close().await.expect("network closes");
}
