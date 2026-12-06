use std::{collections::{BTreeMap, BTreeSet, HashMap}, sync::Arc};

use logkeeper_contract::{AdvanceStream, KeeperId};
use logkeeper_proto::{BucketSummary, HintBucket, KeeperHint, hint_members_key};
use rtdb_store::{Tag, TaggedRead, directory::RegisterObjects};
use rtdb_value::error::Result;

use super::KEEPER_HINTS_EVERY;

#[derive(Default)]
pub(super) struct KeeperMembership {
    snapshot: tokio::sync::Mutex<KeeperSnapshot>,
}

#[derive(Default)]
struct KeeperSnapshot {
    observed_at: Option<u64>,
    expiries: BTreeSet<(u64, KeeperId)>,
    buckets: BTreeMap<String, (Tag, Arc<BucketSummary>)>,
    live: Vec<KeeperId>,
    owners: HashMap<AdvanceStream, Vec<KeeperId>>,
}

impl KeeperMembership {
    pub(super) async fn owners(
        &self, store: &RegisterObjects, discovery: &logkeeper::HintDiscovery, cell: &str,
        zones: &rtdb_log::keeper::Zones, now: u64, stream: &AdvanceStream,
    ) -> Result<Vec<KeeperId>> {
        let mut held = self.current(store, discovery, cell, zones, now).await?;
        let KeeperSnapshot { live, owners, .. } = &mut *held;
        Ok(owners.entry(stream.clone()).or_insert_with(|| stream.owners(live)).clone())
    }

    #[cfg(test)]
    pub(super) async fn live(
        &self, store: &RegisterObjects, discovery: &logkeeper::HintDiscovery, cell: &str,
        zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<Vec<KeeperId>> {
        Ok(self.current(store, discovery, cell, zones, now).await?.live.clone())
    }

    async fn current(
        &self, store: &RegisterObjects, discovery: &logkeeper::HintDiscovery, cell: &str,
        zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<tokio::sync::MutexGuard<'_, KeeperSnapshot>> {
        let mut held = self.snapshot.lock().await;
        if held.observed_at.is_none_or(|observed| now < observed || now - observed >= KEEPER_HINTS_EVERY.as_millis() as u64) {
            let (buckets, hints) = held.refresh(store, cell, zones).await?;
            let live: Vec<_> = hints.values().filter(|hint| hint.live(now)).map(|hint| hint.keeper).collect();
            held.expiries = hints.values().filter(|hint| hint.live(now))
                .map(|hint| (hint.expires_at_ms, hint.keeper)).collect();
            discovery.learn(hints.into_values().filter(|hint| hint.live(now)));
            if held.live != live {
                held.owners.clear();
                held.live = live;
            }
            held.buckets = buckets;
            held.observed_at = Some(now);
        } else if held.expiries.first().is_some_and(|(expiry, _)| *expiry <= now) {
            let mut departed = BTreeSet::new();
            while held.expiries.first().is_some_and(|(expiry, _)| *expiry <= now) {
                departed.insert(held.expiries.pop_first().expect("due membership expiry").1);
            }
            held.live.retain(|keeper| !departed.contains(keeper));
            held.owners.clear();
        }
        Ok(held)
    }
}

impl KeeperSnapshot {
    async fn refresh(
        &self, store: &RegisterObjects, cell: &str, zones: &rtdb_log::keeper::Zones,
    ) -> Result<(BTreeMap<String, (Tag, Arc<BucketSummary>)>, BTreeMap<u128, KeeperHint>)> {
        let unavailable = || rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/keeper-hints",
            "A pool watch could not read the keeper directory");
        let mut buckets = BTreeMap::new();
        let mut members = BTreeMap::new();
        for zone in zones.names() {
            let mut visit = vec![HintBucket::ROOT];
            while let Some(bucket) = visit.pop() {
                let key = hint_members_key(cell, zone, bucket);
                let held = match self.buckets.get(&key) {
                    Some(previous) => match store.read_tagged(&key, &previous.0).await? {
                        TaggedRead::Unchanged => Some(previous.clone()),
                        TaggedRead::Changed(bytes, tag) => Some((tag, Arc::new(BucketSummary::decode(&bytes).ok_or_else(unavailable)?))),
                        TaggedRead::Missing => None,
                    },
                    None => store.get_tagged(&key).await?.map(|(bytes, tag)| {
                        Ok::<_, rtdb_value::error::Anomaly>((tag, Arc::new(BucketSummary::decode(&bytes).ok_or_else(unavailable)?)))
                    }).transpose()?,
                };
                let Some((tag, summary)) = held else {
                    if bucket == HintBucket::ROOT { continue; }
                    return Err(unavailable());
                };
                match summary.as_ref() {
                    BucketSummary::Split { depth } if *depth == bucket.depth() => {
                        visit.push(bucket.child(false).ok_or_else(unavailable)?);
                        visit.push(bucket.child(true).ok_or_else(unavailable)?);
                    }
                    BucketSummary::Leaf(leaf) => {
                        members.extend(leaf.hints.iter().cloned().map(|hint| (hint.keeper.0, hint)));
                    }
                    _ => return Err(unavailable()),
                }
                buckets.insert(key, (tag, summary));
            }
        }
        Ok((buckets, members))
    }
}
