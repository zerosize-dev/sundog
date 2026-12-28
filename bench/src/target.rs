//! Every system `sundog-bench` measures, behind one interface.

use crate::moka_target::{MokaClient, MokaTarget};
use crate::servers::{Server, ServerClient, ServerTarget};
use crate::sundog_target::{SundogClient, SundogMode, SundogTarget};

/// A system `sundog-bench` measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Sundog(SundogMode),
    Moka,
    OlricEmbedded,
    Server(Server),
}

/// A system whose operations the Rust runner issues itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Driven {
    Sundog(SundogMode),
    Moka,
    Server(Server),
}

impl Kind {
    /// Every target in report order.
    pub const ALL: [Kind; 10] = [
        Kind::Sundog(SundogMode::Local),
        Kind::Sundog(SundogMode::Replicated),
        Kind::Sundog(SundogMode::Distributed),
        Kind::Moka,
        Kind::OlricEmbedded,
        Kind::Server(Server::Redis),
        Kind::Server(Server::Valkey),
        Kind::Server(Server::Dragonfly),
        Kind::Server(Server::Olric),
        Kind::Server(Server::Hazelcast),
    ];

    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Kind::Sundog(SundogMode::Local) => "sundog-local",
            Kind::Sundog(SundogMode::Replicated) => "sundog-replicated",
            Kind::Sundog(SundogMode::Distributed) => "sundog-distributed",
            Kind::Moka => "moka",
            Kind::OlricEmbedded => "olric-embedded",
            Kind::Server(Server::Redis) => "redis",
            Kind::Server(Server::Valkey) => "valkey",
            Kind::Server(Server::Dragonfly) => "dragonfly",
            Kind::Server(Server::Olric) => "olric",
            Kind::Server(Server::Hazelcast) => "hazelcast",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Kind> {
        Kind::ALL.into_iter().find(|kind| kind.name() == name)
    }

    /// How a worker reaches this target, for the report.
    #[must_use]
    pub fn transport(self) -> &'static str {
        match self {
            Kind::Sundog(SundogMode::Local | SundogMode::Replicated) => {
                "in-process; reads never leave the process"
            }
            Kind::Sundog(SundogMode::Distributed) => {
                "in-process; a read of a key this node does not own is one loopback round trip"
            }
            Kind::Moka => "in-process",
            Kind::OlricEmbedded => "in-process, in a Go program that embeds Olric",
            Kind::Server(_) => "loopback TCP to the container's published port",
        }
    }

    /// What the runner drives for this kind; `None` for embedded Olric, which
    /// runs its operations in its own program.
    #[must_use]
    pub fn driven(self) -> Option<Driven> {
        match self {
            Kind::Sundog(mode) => Some(Driven::Sundog(mode)),
            Kind::Moka => Some(Driven::Moka),
            Kind::OlricEmbedded => None,
            Kind::Server(server) => Some(Driven::Server(server)),
        }
    }
}

pub enum Target {
    Sundog(SundogTarget),
    Moka(MokaTarget),
    Server(Box<ServerTarget>),
}

pub enum Client {
    Sundog(SundogClient),
    Moka(MokaClient),
    Server(ServerClient),
}

impl Target {
    /// Starts `driven`.
    ///
    /// # Errors
    ///
    /// Returns an error if the target fails to start.
    pub async fn start(driven: Driven) -> anyhow::Result<Target> {
        Ok(match driven {
            Driven::Sundog(mode) => Target::Sundog(SundogTarget::start(mode).await?),
            Driven::Moka => Target::Moka(MokaTarget::start()),
            Driven::Server(server) => Target::Server(Box::new(ServerTarget::start(server).await?)),
        })
    }

    /// One client for one worker.
    ///
    /// # Errors
    ///
    /// Returns an error if a server connection fails.
    pub async fn client(&self) -> anyhow::Result<Client> {
        Ok(match self {
            Target::Sundog(target) => Client::Sundog(target.client()),
            Target::Moka(target) => Client::Moka(target.client()),
            Target::Server(target) => Client::Server(target.client().await?),
        })
    }

    /// Bytes attributed to this target's data right now, where it reports
    /// any.
    ///
    /// # Errors
    ///
    /// Returns an error if a server fails the memory query.
    pub async fn memory_used(&self) -> anyhow::Result<Option<u64>> {
        match self {
            // An in-process cache's memory is what this process holds from
            // jemalloc.
            Target::Sundog(_) | Target::Moka(_) => Ok(crate::sundog_target::allocated_bytes()),
            Target::Server(target) => target.memory_used().await,
        }
    }

    /// How many copies of each entry the memory figure covers.
    #[must_use]
    pub fn copies(&self) -> u64 {
        match self {
            Target::Sundog(target) => target.copies(),
            Target::Moka(_) | Target::Server(_) => 1,
        }
    }

    /// Waits until a load of `keys` entries has landed.
    ///
    /// # Errors
    ///
    /// Returns an error if a sundog cluster does not settle, or moka does not
    /// hold every key.
    pub async fn settle(&self, keys: usize) -> anyhow::Result<()> {
        match self {
            Target::Sundog(target) => target.settle(keys).await,
            Target::Moka(target) => target.settle(keys),
            Target::Server(_) => Ok(()),
        }
    }

    #[must_use]
    pub fn image(&self) -> Option<String> {
        match self {
            Target::Sundog(_) | Target::Moka(_) => None,
            Target::Server(target) => Some(target.image().to_string()),
        }
    }

    pub async fn shutdown(self) {
        match self {
            Target::Sundog(target) => target.shutdown().await,
            Target::Moka(target) => drop(target),
            Target::Server(target) => (*target).shutdown().await,
        }
    }
}

impl Client {
    /// Reads `key`, returning whether it was a hit.
    ///
    /// # Errors
    ///
    /// Returns an error if the target fails the read.
    pub async fn get(&mut self, key: &String) -> anyhow::Result<bool> {
        match self {
            Client::Sundog(client) => client.get(key).await,
            Client::Moka(client) => Ok(client.get(key)),
            Client::Server(client) => client.get(key).await,
        }
    }

    /// Writes `key`.
    ///
    /// # Errors
    ///
    /// Returns an error if the target fails the write.
    pub async fn set(&mut self, key: String, value: Vec<u8>) -> anyhow::Result<()> {
        match self {
            Client::Sundog(client) => client.set(key, value).await,
            Client::Moka(client) => {
                client.set(key, value);
                Ok(())
            }
            Client::Server(client) => client.set(&key, &value).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_kind_round_trips_through_its_name() {
        for kind in Kind::ALL {
            assert_eq!(Kind::parse(kind.name()), Some(kind));
            let transport = kind.transport();
            assert!(!transport.is_empty(), "{transport:?}");
        }
        assert_eq!(Kind::parse("memcached"), None);
    }

    #[test]
    fn targets_come_in_report_order() {
        assert_eq!(
            Kind::ALL.map(Kind::name),
            [
                "sundog-local",
                "sundog-replicated",
                "sundog-distributed",
                "moka",
                "olric-embedded",
                "redis",
                "valkey",
                "dragonfly",
                "olric",
                "hazelcast",
            ]
        );
    }

    #[test]
    fn the_embedded_caches_say_how_they_are_reached() {
        assert_eq!(Kind::Moka.transport(), "in-process");
        assert_eq!(
            Kind::OlricEmbedded.transport(),
            "in-process, in a Go program that embeds Olric"
        );
    }

    #[test]
    fn every_kind_but_embedded_olric_is_driven_from_here() {
        assert_eq!(Kind::Moka.driven(), Some(Driven::Moka));
        assert_eq!(Kind::OlricEmbedded.driven(), None);
        assert_eq!(
            Kind::Sundog(SundogMode::Local).driven(),
            Some(Driven::Sundog(SundogMode::Local))
        );
        assert_eq!(
            Kind::Server(Server::Redis).driven(),
            Some(Driven::Server(Server::Redis))
        );
        let undriven = Kind::ALL.into_iter().filter(|k| k.driven().is_none());
        assert_eq!(undriven.collect::<Vec<_>>(), [Kind::OlricEmbedded]);
    }

    #[tokio::test]
    async fn a_moka_target_reads_back_what_its_client_writes() {
        let target = Target::start(Driven::Moka).await.expect("moka starts");
        let mut client = target.client().await.expect("a client");
        let key = "k".to_string();
        assert!(!client.get(&key).await.expect("reads"));
        client.set(key.clone(), vec![1]).await.expect("writes");
        assert!(client.get(&key).await.expect("reads"));
        target.settle(1).await.expect("one entry settles");
        assert_eq!(target.copies(), 1);
        assert_eq!(target.image(), None);
        #[cfg(not(target_env = "msvc"))]
        assert!(target.memory_used().await.expect("memory reads").is_some());
        target.shutdown().await;
    }
}
