use std::{collections::BTreeSet, net::IpAddr};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub async fn discover_nodes(host: &str) -> Result<BTreeSet<IpAddr>> {
    let addresses = tokio::net::lookup_host((host, 0)).await.map_err(|err| {
        Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb/node-discovery",
            err.to_string(),
        )
    })?;
    Ok(addresses.map(|addr| addr.ip()).collect())
}

pub fn preferred(database: Uuid, nodes: &BTreeSet<IpAddr>) -> Option<IpAddr> {
    nodes.iter().copied().max_by_key(|address| {
        let mut hash = Sha256::new();
        hash.update(database.as_bytes());
        match address {
            IpAddr::V4(ip) => {
                hash.update([4]);
                hash.update(ip.octets());
            }
            IpAddr::V6(ip) => {
                hash.update([6]);
                hash.update(ip.octets());
            }
        }
        (hash.finalize(), *address)
    })
}

/// Names the node that should hold a database's writer role. The journal (seal
/// and lease records) still decides who actually writes: an assignment only
/// picks the candidate, and a change makes the old holder append
/// `WriterRelease` and the new holder seal.
pub trait WriterAssignment: Send + Sync {
    fn preferred(&self, database: Uuid) -> Option<IpAddr>;

    /// False while the assignment has no view of the cluster (no live node is
    /// known). A writer then keeps its role rather than releasing it for an
    /// unknown successor.
    fn is_known(&self) -> bool {
        true
    }
}

/// Server Multi's assignment: rendezvous hashing over the live nodes.
pub type Rendezvous = BTreeSet<IpAddr>;

impl WriterAssignment for Rendezvous {
    fn preferred(&self, database: Uuid) -> Option<IpAddr> {
        preferred(database, self)
    }

    fn is_known(&self) -> bool {
        !self.is_empty()
    }
}

/// An assignment resolved for one database, small enough to cross the write
/// pipeline's channel.
#[derive(Clone, Copy, Debug)]
pub struct Assigned {
    pub preferred: Option<IpAddr>,
    pub known: bool,
}

impl Assigned {
    pub fn resolve(assignment: &dyn WriterAssignment, database: Uuid) -> Self {
        Self { preferred: assignment.preferred(database), known: assignment.is_known() }
    }
}

impl WriterAssignment for Assigned {
    fn preferred(&self, _: Uuid) -> Option<IpAddr> {
        self.preferred
    }

    fn is_known(&self) -> bool {
        self.known
    }
}
