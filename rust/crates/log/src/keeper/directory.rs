//! Keeper placement with the register port's typed discovery failures.
//!
//! A refresh walks each configured zone's hint trie only through children its parents name.
//! A zone whose root or named child is missing, denied or undecodable fails the whole refresh; it never reads as empty.

use std::{io, num::NonZeroUsize, sync::Arc};

use logkeeper::{HintDiscovery, Log, MemberLookup, Objects, RegisterError, TrieCache, keeper_set_ranked, node_hints};
use logkeeper_contract::effects::WallClock;
use logkeeper_contract::{CellId, KeeperId, Zone};
use tokio::sync::Mutex;

/// Passive directory for one node. The same refresh supplies placement and teaches
/// the transport new addresses, only after all zone reads succeed.
pub struct KeeperDirectory {
    wall: Arc<dyn WallClock>,
    objects: Arc<dyn Objects>,
    cell: CellId,
    zones: Vec<Zone>,
    buckets: NonZeroUsize,
    discovery: Arc<HintDiscovery>,
    tries: Mutex<TrieCache>,
}

impl KeeperDirectory {
    pub fn new(
        objects: Arc<dyn Objects>, cell: CellId, mut zones: Vec<Zone>, buckets: NonZeroUsize,
        wall: Arc<dyn WallClock>, seed: impl IntoIterator<Item = (KeeperId, String)>,
    ) -> io::Result<Self> {
        if zones.is_empty() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "hint discovery requires at least one configured zone"));
        }
        zones.sort();
        zones.dedup();
        let lookup = MemberLookup::new(objects.clone(), cell.clone(), zones.clone());
        let discovery = Arc::new(HintDiscovery::new(seed, lookup));
        Ok(Self { wall, objects, cell, zones, buckets, discovery, tries: Mutex::default() })
    }

    pub fn discovery(&self) -> &Arc<HintDiscovery> {
        &self.discovery
    }

    pub async fn refresh(&self, log: &Log) -> Result<usize, RegisterError> {
        let mut current = self.tries.lock().await;
        let now = u64::try_from(self.wall.now().as_millis()).unwrap_or(0);
        let mut tries = current.clone();
        let hints = node_hints(self.objects.as_ref(), self.cell.as_str(), &self.zones, log.node(),
            self.buckets.get(), &mut tries, now).await?;
        *current = tries;
        self.discovery.learn(hints.iter().filter(|ranked| ranked.hint.live(now)).map(|ranked| ranked.hint.clone()));
        log.set_keepers(keeper_set_ranked(&hints, now));
        Ok(hints.iter().filter(|ranked| ranked.hint.eligible(now)).count())
    }
}
