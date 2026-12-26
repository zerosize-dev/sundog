//! Constructors shared by the store's test modules: `engine`, `crdt::pn_counter`,
//! and `crdt::or_set` each built their own `hlc`/`wid` before this module
//! existed; `pn_counter` and `or_set` now share the ones here.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::hlc::Hlc;
use crate::node::NodeId;
use crate::store::crdt::WriterId;

/// An [`Hlc`] at `wall_ms`/`logical`, node fixed to `1`.
pub(crate) fn hlc(wall_ms: u64, logical: u32) -> Hlc {
    Hlc {
        wall_ms,
        logical,
        node: NodeId::from(1),
    }
}

/// A [`WriterId`] for `node` at `incarnation`.
pub(crate) fn wid(node: u64, incarnation: u64) -> WriterId {
    WriterId::new(NodeId::from(node), incarnation)
}

/// A metric's name and `cache` label.
type GaugeKey = (String, Option<String>);

/// A recorder that keeps the last value of each gauge and the total of each
/// counter, read without clearing them, which `DebuggingRecorder`'s snapshot
/// does. Series that differ only in labels other than `cache` share an entry.
#[derive(Clone, Default)]
pub(crate) struct Gauges(Arc<Mutex<HashMap<GaugeKey, f64>>>);

struct StoredGauge {
    key: GaugeKey,
    values: Gauges,
}

impl metrics::GaugeFn for StoredGauge {
    fn increment(&self, value: f64) {
        *self
            .values
            .0
            .lock()
            .expect("lock")
            .entry(self.key.clone())
            .or_default() += value;
    }

    fn decrement(&self, value: f64) {
        self.increment(-value);
    }

    fn set(&self, value: f64) {
        self.values
            .0
            .lock()
            .expect("lock")
            .insert(self.key.clone(), value);
    }
}

/// Apart from [`StoredGauge`], whose `increment` a shared type would make
/// ambiguous.
struct StoredCounter {
    key: GaugeKey,
    values: Gauges,
}

/// `value` as an `f64`, saturating at `u32::MAX`.
fn counter_value(value: u64) -> f64 {
    f64::from(u32::try_from(value).unwrap_or(u32::MAX))
}

impl metrics::CounterFn for StoredCounter {
    fn increment(&self, value: u64) {
        *self
            .values
            .0
            .lock()
            .expect("lock")
            .entry(self.key.clone())
            .or_default() += counter_value(value);
    }

    fn absolute(&self, value: u64) {
        let mut values = self.values.0.lock().expect("lock");
        let total = values.entry(self.key.clone()).or_default();
        *total = total.max(counter_value(value));
    }
}

/// `key`'s name and `cache` label.
fn name_and_cache(key: &metrics::Key) -> GaugeKey {
    let cache = key
        .labels()
        .find(|label| label.key() == "cache")
        .map(|label| label.value().to_owned());
    (key.name().to_owned(), cache)
}

impl metrics::Recorder for Gauges {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        let key = name_and_cache(key);
        // A registered counter reads 0, not absent.
        self.0.lock().expect("lock").entry(key.clone()).or_default();
        metrics::Counter::from_arc(Arc::new(StoredCounter {
            key,
            values: self.clone(),
        }))
    }

    fn register_gauge(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::from_arc(Arc::new(StoredGauge {
            key: name_and_cache(key),
            values: self.clone(),
        }))
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

impl Gauges {
    /// The last value of the gauge, or the total of the counter, `name`,
    /// `cache`-labelled when `cache` is set.
    pub(crate) fn get(&self, name: &str, cache: Option<&str>) -> Option<f64> {
        self.0
            .lock()
            .expect("lock")
            .get(&(name.to_owned(), cache.map(str::to_owned)))
            .copied()
    }
}
