//! Cooperative turns: the budget's accounting, the run-size rule, and that
//! `in_turns` and `TurnBudget::spend` let another task run between turns.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::task::JoinHandle;

use crate::cluster::turns::{TURN_RECORDS, TurnBudget, in_turns, run_fills_turn};

/// A task that bumps `ticks` and yields, forever: each tick is a turn the
/// runtime gave to a task other than the one under test.
pub(super) fn spawn_probe(ticks: &Arc<AtomicUsize>) -> JoinHandle<()> {
    let ticks = Arc::clone(ticks);
    tokio::spawn(async move {
        loop {
            ticks.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
        }
    })
}

#[test]
fn a_turn_is_spent_once_its_records_are_charged_and_a_full_one_follows() {
    let mut budget = TurnBudget::new();
    assert!(!budget.charge(TURN_RECORDS - 1));
    assert!(budget.charge(1));
    assert!(!budget.charge(TURN_RECORDS - 1));
    assert!(budget.charge(1));
}

#[test]
fn one_charge_past_a_turn_spends_it_and_carries_nothing_over() {
    let mut budget = TurnBudget::new();
    assert!(budget.charge(3 * TURN_RECORDS));
    assert!(!budget.charge(TURN_RECORDS - 1));
    assert!(budget.charge(1));
}

#[test]
fn a_zero_charge_never_spends_a_turn() {
    let mut budget = TurnBudget::new();
    assert!(!budget.charge(0));
    assert!(!budget.charge(TURN_RECORDS - 1));
    assert!(!budget.charge(0));
    assert!(budget.charge(1));
}

#[test]
fn a_run_fills_a_turn_from_turn_records_on() {
    assert!(!run_fills_turn(0));
    assert!(!run_fills_turn(TURN_RECORDS - 1));
    assert!(run_fills_turn(TURN_RECORDS));
    assert!(run_fills_turn(TURN_RECORDS + 1));
}

#[tokio::test]
async fn in_turns_hands_every_item_over_in_order_at_most_a_turn_at_a_time() {
    let items: Vec<usize> = (0..2 * TURN_RECORDS + 5).collect();
    let mut turns: Vec<Vec<usize>> = Vec::new();
    in_turns(items.clone(), |turn| {
        turns.push(turn);
        async {}
    })
    .await;
    let sizes: Vec<usize> = turns.iter().map(Vec::len).collect();
    assert_eq!(sizes, [TURN_RECORDS, TURN_RECORDS, 5]);
    assert_eq!(turns.concat(), items);
}

#[tokio::test]
async fn in_turns_makes_no_call_for_no_items() {
    let mut calls = 0usize;
    in_turns(Vec::<u8>::new(), |_| {
        calls += 1;
        async {}
    })
    .await;
    assert_eq!(calls, 0);
}

/// On the current-thread runtime the probe runs only while the caller is
/// parked or yielded, so a tick between two calls is a yield between turns,
/// and no tick after the last call means no yield after the last turn.
#[tokio::test]
async fn in_turns_yields_between_turns_and_not_after_the_last() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let seen = Mutex::new(Vec::new());
    in_turns((0..3 * TURN_RECORDS).collect::<Vec<usize>>(), |_| {
        seen.lock()
            .expect("fixture mutex is never poisoned")
            .push(ticks.load(Ordering::Relaxed));
        async {}
    })
    .await;
    let after = ticks.load(Ordering::Relaxed);
    probe.abort();
    let seen = seen.into_inner().expect("fixture mutex is never poisoned");
    assert_eq!(seen.len(), 3, "{seen:?}");
    assert!(seen.windows(2).all(|pair| pair[0] < pair[1]), "{seen:?}");
    assert_eq!(
        after, seen[2],
        "a yield after the last turn: {seen:?} then {after}"
    );
}

#[tokio::test]
async fn spend_yields_only_once_the_turn_is_spent() {
    let ticks = Arc::new(AtomicUsize::new(0));
    let probe = spawn_probe(&ticks);
    let mut budget = TurnBudget::new();
    let before = ticks.load(Ordering::Relaxed);
    budget.spend(TURN_RECORDS - 1).await;
    let unspent = ticks.load(Ordering::Relaxed);
    budget.spend(1).await;
    let spent = ticks.load(Ordering::Relaxed);
    probe.abort();
    assert_eq!(unspent, before, "spend yielded inside a turn");
    assert!(spent > unspent, "spend did not yield at the end of a turn");
}
