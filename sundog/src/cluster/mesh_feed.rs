//! Opens the mesh's lane to a peer before anyone can see that peer.
//!
//! The mesh drops a send to a peer it has no lane for, and a fetch from it
//! fails. Membership publishes from the gossip thread, so a caller that reads
//! a new peer off [`Cluster::peers`](super::Cluster::peers), or an ownership
//! view built from it, can run before any task that would open the lane. So
//! [`MeshFeed::publish`] runs inside the publish itself, ahead of every watch
//! it writes.

use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::runtime::Handle;

use crate::membership::Peer;
use crate::net::Mesh;

/// Hands every live set to the mesh, one at a time and in order.
pub(super) struct MeshFeed {
    /// The runtime the peers' writer tasks run on. The gossip thread's own
    /// runtime must not run them.
    runtime: Handle,
    state: Mutex<State>,
}

enum State {
    /// The mesh does not exist yet: it needs the incarnation membership
    /// starts with. Holds the newest live set.
    Waiting(Vec<Peer>),
    Feeding(Mesh),
}

impl MeshFeed {
    /// A feed with no mesh yet, whose writer tasks run on the current
    /// runtime.
    pub(super) fn new() -> Self {
        Self {
            runtime: Handle::current(),
            state: Mutex::new(State::Waiting(Vec::new())),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Makes `live` the mesh's peers, or keeps it for [`MeshFeed::attach`].
    /// Callable from any thread.
    pub(super) fn publish(&self, live: &[Peer]) {
        match &mut *self.state() {
            State::Waiting(newest) => *newest = live.to_vec(),
            State::Feeding(mesh) => {
                let _on_runtime = self.runtime.enter();
                mesh.update_peers(live.to_vec());
            }
        }
    }

    /// Gives `mesh` the newest live set, and every later one as it is
    /// published.
    pub(super) fn attach(&self, mesh: Mesh) {
        let mut state = self.state();
        if let State::Waiting(newest) = &mut *state {
            let _on_runtime = self.runtime.enter();
            mesh.update_peers(std::mem::take(newest));
        }
        *state = State::Feeding(mesh);
    }
}

#[cfg(all(test, not(feature = "sim")))]
mod tests;
