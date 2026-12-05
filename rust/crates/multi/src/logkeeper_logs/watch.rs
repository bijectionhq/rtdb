use std::{collections::BTreeMap, sync::Arc};

use logkeeper_contract::Scope;
use logkeeper_proto::{BucketSummary, HintBucket, KeeperHint, hint_members_key};
use rtdb_cell::pool_watch::{KeeperWatchCursor, KeeperWatchEntry, KeeperWatchError, KeeperWatchInterval, KeeperWatchPage, PoolKeeperId};
use rtdb_store::{Tag, TaggedRead, directory::RegisterObjects};
use {rtdb_value::error::Result, rtdb_types::feed_key::FeedInterval};

use super::KEEPER_HINTS_EVERY;

#[derive(Default)]
pub(super) struct KeeperMembership {
    snapshot: tokio::sync::Mutex<KeeperSnapshot>,
}

#[derive(Default)]
struct KeeperSnapshot {
    observed_at: Option<u64>,
    buckets: BTreeMap<String, (Tag, Arc<BucketSummary>)>,
    members: BTreeMap<u128, KeeperHint>,
}

impl KeeperMembership {
    pub(super) async fn live(
        &self, store: &RegisterObjects, discovery: &logkeeper::HintDiscovery, cell: &str,
        zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<Vec<PoolKeeperId>> {
        let mut held = self.snapshot.lock().await;
        if held.observed_at.is_none_or(|observed| now < observed || now - observed >= KEEPER_HINTS_EVERY.as_millis() as u64) {
            let refreshed = held.refresh(store, cell, zones, now).await?;
            discovery.learn(refreshed.members.values().filter(|hint| hint.live(now)).cloned());
            *held = refreshed;
        }
        Ok(held.members.values().filter(|hint| hint.live(now)).map(|hint| hint.keeper).collect())
    }
}

impl KeeperSnapshot {
    async fn refresh(
        &self, store: &RegisterObjects, cell: &str, zones: &rtdb_log::keeper::Zones, now: u64,
    ) -> Result<Self> {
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
        Ok(Self { observed_at: Some(now), buckets, members })
    }
}

pub(super) async fn advances(
    log: &dyn logkeeper_contract::PoolFeed, scope: &Scope, keeper: PoolKeeperId,
    intervals: &[KeeperWatchInterval], limit: usize,
) -> std::result::Result<Vec<KeeperWatchPage>, KeeperWatchError> {
    use logkeeper_contract::{AdvanceCursor, AdvanceInterval, FeedKey, FeedKeyRange, Refusal};
    let invalid = || KeeperWatchError::Refused(Refusal::InvalidBasis);
    let range = |interval: &FeedInterval| -> std::result::Result<FeedKeyRange, KeeperWatchError> {
        let start = FeedKey::new(interval.start.clone()).ok_or_else(invalid)?;
        let end = interval.end.as_ref().map(|end| FeedKey::new(end.clone()).ok_or_else(invalid)).transpose()?;
        Ok(FeedKeyRange { start, end })
    };
    let intervals = intervals.iter().map(|interval| {
        let cursor = interval.cursor.as_ref().map(|(covered, cursor)| -> std::result::Result<AdvanceCursor, KeeperWatchError> {
            Ok(AdvanceCursor {
                generation: cursor.generation,
                sequence: cursor.sequence, scope: scope.clone(), range: range(covered)?,
            })
        }).transpose()?;
        Ok(AdvanceInterval { range: range(&interval.range)?, cursor })
    }).collect::<std::result::Result<Vec<_>, KeeperWatchError>>()?;
    let advances = log.advances(keeper, scope, &intervals, limit).await.map_err(|error| match error {
        Refusal::CursorExpired { interval, floor }
            if floor.scope == *scope && intervals.get(interval as usize).is_some_and(|request| request.range == floor.range) =>
        {
            KeeperWatchError::Retired {
                interval: FeedInterval {
                    start: floor.range.start.as_bytes().to_vec(),
                    end: floor.range.end.as_ref().map(|end| end.as_bytes().to_vec()),
                },
                floor: KeeperWatchCursor { generation: floor.generation, sequence: floor.sequence },
            }
        }
        Refusal::CursorExpired { .. } => KeeperWatchError::Refused(Refusal::Corrupted),
        error => KeeperWatchError::Refused(error),
    })?;
    Ok(advances.pages.into_iter().map(|page| KeeperWatchPage {
        entries: page.entries.into_iter().map(|entry| KeeperWatchEntry {
            encoded_bytes: entry.genesis.bytes().len() + entry.feed_key.as_bytes().len() + logkeeper_contract::BATCH_SEAL_BYTES,
            sequence: entry.sequence, feed_key: entry.feed_key.into(), genesis: entry.genesis, seal: entry.seal,
        }).collect(),
        next: KeeperWatchCursor { generation: page.next.generation, sequence: page.next.sequence },
    }).collect())
}

pub(super) async fn keeper_tail(
    log: &dyn logkeeper_contract::PoolFeed, scope: &Scope, keeper: PoolKeeperId,
) -> logkeeper_contract::ReadResult<KeeperWatchCursor> {
    use logkeeper_contract::{AdvanceInterval, FeedKey, FeedKeyRange, Refusal};

    // The scope sequence is the next cursor of an empty page. RTDB birth keys are nonempty,
    // so the interval containing only the empty key reaches the tail without fetching any records.
    let range = FeedKeyRange {
        start: FeedKey::default(),
        end: Some(FeedKey::new(bytes::Bytes::from_static(&[0])).ok_or(Refusal::InvalidBasis)?),
    };
    let mut probe = AdvanceInterval { range, cursor: None };
    for _ in 0..3 {
        match log.advances(keeper, scope, std::slice::from_ref(&probe), 1).await {
            Ok(advances) => {
                let [page] = advances.pages.as_slice() else { return Err(Refusal::Corrupted); };
                if !page.entries.is_empty() { return Err(Refusal::Corrupted); }
                return Ok(KeeperWatchCursor { generation: page.next.generation, sequence: page.next.sequence });
            }
            Err(Refusal::CursorExpired { interval: 0, floor }) if floor.scope == *scope && floor.range == probe.range => {
                probe.cursor = Some(floor);
            }
            Err(error) => return Err(error),
        }
    }
    Err(Refusal::Busy)
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{AdvanceInterval, AdvancePage, Advances, BoxFuture, CellId, PoolFeed, PoolId, ReadResult, Refusal};

    struct RetainedKeeper;

    impl PoolFeed for RetainedKeeper {
        fn advances<'a>(
            &'a self, _: PoolKeeperId, scope: &'a Scope, intervals: &'a [AdvanceInterval], limit: usize,
        ) -> BoxFuture<'a, ReadResult<Advances>> {
            Box::pin(async move {
                assert_eq!(limit, 1);
                assert_eq!(intervals.len(), 1);
                let probe = &intervals[0];
                assert_eq!(probe.range.start.as_bytes(), b"");
                assert_eq!(probe.range.end.as_ref().unwrap().as_bytes(), &[0]);
                let Some(mut next) = probe.cursor.clone() else {
                    return Err(Refusal::CursorExpired { interval: 0, floor: logkeeper_contract::AdvanceCursor {
                        generation: 23, sequence: 45, scope: scope.clone(), range: probe.range.clone(),
                    } });
                };
                assert_eq!(next.sequence, 45);
                assert_eq!(next.generation, 23);
                assert_eq!(&next.scope, scope);
                next.sequence = 900;
                Ok(Advances { pages: vec![AdvancePage { entries: Vec::new(), next }] })
            })
        }
    }

    #[tokio::test]
    async fn feed_position_probes_the_current_keeper_tail_after_retention() {
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let cursor = keeper_tail(&RetainedKeeper, &scope, PoolKeeperId(1)).await.unwrap();
        assert_eq!((cursor.generation, cursor.sequence), (23, 900));
    }

    #[tokio::test]
    async fn keeper_gaps_identify_only_the_refused_interval() {
        struct GapKeeper;
        impl PoolFeed for GapKeeper {
            fn advances<'a>(
                &'a self, _: PoolKeeperId, scope: &'a Scope, intervals: &'a [AdvanceInterval], _: usize,
            ) -> BoxFuture<'a, ReadResult<Advances>> {
                Box::pin(async move {
                    Err(Refusal::CursorExpired {
                        interval: 1,
                        floor: logkeeper_contract::AdvanceCursor {
                            generation: 52, sequence: 91, scope: scope.clone(), range: intervals[1].range.clone(),
                        },
                    })
                })
            }
        }
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let requested = [
            KeeperWatchInterval { range: FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) }, cursor: None },
            KeeperWatchInterval { range: FeedInterval { start: b"x".to_vec(), end: Some(b"y".to_vec()) }, cursor: None },
        ];
        let result = advances(&GapKeeper, &scope, PoolKeeperId(1), &requested, 64).await;
        let Err(KeeperWatchError::Retired { interval, floor }) = result else { panic!("expected an interval gap") };
        assert_eq!(interval, requested[1].range);
        assert_eq!((floor.generation, floor.sequence), (52, 91));
    }
}
