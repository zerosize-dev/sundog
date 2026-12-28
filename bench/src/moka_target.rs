//! moka as a benchmark target: one `sync::Cache` in this process. The cache
//! has no capacity bound, as the sundog bench caches have none, so every
//! loaded key stays and no read measures eviction.

use anyhow::ensure;
use moka::sync::Cache;

pub struct MokaTarget {
    cache: Cache<String, Vec<u8>>,
}

#[derive(Clone)]
pub struct MokaClient {
    cache: Cache<String, Vec<u8>>,
}

impl MokaTarget {
    /// An empty, unbounded cache.
    #[must_use]
    pub fn start() -> Self {
        Self {
            cache: Cache::builder().build(),
        }
    }

    #[must_use]
    pub fn client(&self) -> MokaClient {
        MokaClient {
            cache: self.cache.clone(),
        }
    }

    /// Applies moka's pending writes, so memory is read after its own
    /// bookkeeping of a load of `keys` entries is done.
    ///
    /// # Errors
    ///
    /// Returns an error if the cache then holds any other number of entries.
    pub fn settle(&self, keys: usize) -> anyhow::Result<()> {
        self.cache.run_pending_tasks();
        let held = self.cache.entry_count();
        ensure!(held == keys as u64, "moka holds {held} of {keys} entries");
        Ok(())
    }
}

impl MokaClient {
    /// Reads `key`, cloning the value out, and returns whether it was a hit.
    #[must_use]
    pub fn get(&self, key: &String) -> bool {
        self.cache.get(key).is_some()
    }

    /// Writes `key`.
    pub fn set(&self, key: String, value: Vec<u8>) {
        self.cache.insert(key, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_misses_until_the_key_is_written() {
        let client = MokaTarget::start().client();
        let key = "k".to_string();
        assert!(!client.get(&key));
        client.set(key.clone(), vec![1, 2]);
        assert!(client.get(&key));
    }

    #[test]
    fn a_second_write_replaces_the_value() {
        let target = MokaTarget::start();
        let client = target.client();
        client.set("k".into(), vec![1]);
        client.set("k".into(), vec![2]);
        assert_eq!(target.cache.get("k"), Some(vec![2]));
        target.settle(1).expect("one entry");
    }

    #[test]
    fn settle_accepts_exactly_the_loaded_keys() {
        let target = MokaTarget::start();
        let client = target.client();
        for i in 0..1_000 {
            client.set(crate::workload::key(i), vec![0]);
        }
        target.settle(1_000).expect("every key is held");
    }

    #[test]
    fn settle_refuses_another_count() {
        let target = MokaTarget::start();
        target.client().set("k".into(), vec![1]);
        let error = target.settle(2).expect_err("one entry is not two");
        assert_eq!(error.to_string(), "moka holds 1 of 2 entries");
    }
}
