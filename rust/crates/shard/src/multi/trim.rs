//! X9 evidence is read by the coordinator from the retained decision frames and
//! the participants' durable streams. F1 uses Home's published root inventory.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord, XactOutcome}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::{CommittedFrame, ShardDatabases, StreamTail, own_tail};

// The placed holder slots enter X9 and P-TRIM atomically under X.19.
#[allow(dead_code)]
pub(super) mod holders;

/// The greatest evidence a participant's own durable stream and published root
/// provide. The same own-log read backs participant reads and this check, which
/// needs its version without folding any row values.
async fn participant_frontier(
    databases: &dyn ShardDatabases, home: &HeadState, home_tail: &dyn StreamTail, shard: ShardId,
) -> Result<Version> {
    if shard == ShardId::HOME {
        let checkpoint = home.cut().basis.version();
        let frames = home_tail.tail(shard, checkpoint, Version(u64::MAX)).await?;
        return Ok(frames.last().map_or(checkpoint, |frame| frame.version));
    }

    let placement = home.meta.shard_placement();
    let merged = placement.merged_streams().map(|(_, stream)| stream)
        .filter(|stream| stream.shard() == shard && stream.ended().is_some())
        .map(|stream| Version(stream.place().saturating_sub(1))).max();
    let Some(stream) = placement.stream_of(shard) else {
        return merged.ok_or_else(|| Anomaly::from_code(
            crate::errors::SHARD_EXACT_ROOT_MISSING, "Home's followed head gives the Xact participant no durable stream",
        ));
    };
    // Stream registration identifies the reader. A loss successor can be named
    // above the version it recovered, so that name gives no durable frontier.
    let checkpoint = home.catalog().shard_roots().iter().find(|root| root.shard == shard)
        .map_or(Version(0), |root| root.frontier);
    let checkpoint = checkpoint.max(merged.unwrap_or(Version(0)));
    let log = databases.reader(stream.database()).await?;
    let frames = own_tail(log.as_ref(), shard, checkpoint, Version(u64::MAX)).await?;
    Ok(frames.last().map_or(checkpoint, |frame| frame.version))
}

pub(crate) async fn local_xact_floor(
    coordinator: ShardId, frames: &[CommittedFrame], databases: &dyn ShardDatabases,
    home: &HeadState, home_tail: &dyn StreamTail,
) -> Result<Option<Version>> {
    let decisions = coordinator_decisions(coordinator, frames);
    let participants: BTreeSet<_> = decisions.values().flatten().copied().collect();
    let heads: BTreeMap<_, _> = futures::future::try_join_all(participants.into_iter().map(|shard| async move {
        participant_frontier(databases, home, home_tail, shard).await.map(|head| (shard, head))
    })).await?.into_iter().collect();
    Ok(oldest_uncovered(&decisions, &heads))
}

/// X9-E (R87 X.19): a coordinator keeps each decision until every holder's terminal is durable, whatever the outcome and
/// even for an empty share, since every reserved holder writes one at its slot. A global's read-only owner writes nothing
/// (it holds no reserved slot), so only a global keeps the read-only exception.
fn coordinator_decisions(coordinator: ShardId, frames: &[CommittedFrame]) -> BTreeMap<Version, BTreeSet<ShardId>> {
    frames.iter().filter_map(|frame| match &frame.record {
        Record::Shard(record @ ShardRecord::Xact { v, coordinator: owner, outcome, writes, .. }) if *owner == coordinator => {
            let global = super::home::global::global_share(record).is_ok_and(|at| at.is_some());
            Some((
                Version(*v),
                writes.iter()
                    .filter(|share| share.shard != coordinator
                        && (!global || matches!(outcome, XactOutcome::Refuse | XactOutcome::Void) || !share.payload.is_empty()))
                    .map(|share| share.shard)
                    .collect(),
            ))
        }
        _ => None,
    }).collect()
}

fn oldest_uncovered(
    decisions: &BTreeMap<Version, BTreeSet<ShardId>>, heads: &BTreeMap<ShardId, Version>,
) -> Option<Version> {
    decisions.iter().find(|(version, participants)| {
        participants.iter().any(|shard| heads.get(shard).is_none_or(|head| head < *version))
    }).map(|(version, _)| *version)
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::Lsn;
    use rtdb_format::log_record::shard::Share;

    use super::*;

    #[test]
    fn xact_void_keeps_each_named_participant_obligation() {
        let coordinator = ShardId(1);
        let holder = ShardId(2);
        let frame = CommittedFrame::record(Version(18), Lsn(12), Record::Shard(ShardRecord::Xact {
            v: 10, transaction: [0; 32], coordinator, outcome: XactOutcome::Void, scoped: None,
            writes: [coordinator, holder].into_iter()
                .map(|shard| Share { hold: None, shard, payload: Vec::new(), sections: Vec::new() }).collect(),
        }));
        let obligations = coordinator_decisions(coordinator, &[frame]);
        assert_eq!(obligations, BTreeMap::from([(Version(10), BTreeSet::from([holder]))]));
        assert_eq!(oldest_uncovered(&obligations, &BTreeMap::new()), Some(Version(10)));
    }

    #[test]
    fn local_xact_floor_keeps_every_holder_terminal_including_an_empty_commit_share() {
        let coordinator = ShardId(1);
        let writer = ShardId(2);
        let reader = ShardId(3);
        let decision = |v, outcome, writes| CommittedFrame {
            version: Version(v + 1), lsn: Lsn(v + 1), sections: Default::default(),
            record: Record::Shard(ShardRecord::Xact {
                v, transaction: [0; 32], coordinator, outcome, writes, scoped: None,
            }),
        };
        let frames = [
            decision(10, XactOutcome::Commit, vec![
                Share { hold: None, shard: coordinator, payload: vec![1], sections: Vec::new() },
                Share { hold: None, shard: writer, payload: vec![2], sections: Vec::new() },
                Share { hold: None, shard: reader, payload: vec![], sections: Vec::new() },
            ]),
            decision(20, XactOutcome::Refuse, vec![
                Share { hold: None, shard: coordinator, payload: vec![], sections: Vec::new() },
                Share { hold: None, shard: reader, payload: vec![], sections: Vec::new() },
            ]),
        ];
        let obligations = coordinator_decisions(coordinator, &frames);
        // R87 X.19, X9-E: the reader's empty share is still a reserved holder's terminal the decision must outlive.
        assert_eq!(obligations, BTreeMap::from([
            (Version(10), BTreeSet::from([writer, reader])),
            (Version(20), BTreeSet::from([reader])),
        ]));
        let mut heads = BTreeMap::new();
        assert_eq!(oldest_uncovered(&obligations, &heads), Some(Version(10)));
        heads.insert(writer, Version(10));
        assert_eq!(oldest_uncovered(&obligations, &heads), Some(Version(10)), "the empty-share holder's terminal is owed");
        heads.insert(reader, Version(20));
        assert_eq!(oldest_uncovered(&obligations, &heads), None);
    }

    #[test]
    fn local_xact_floor_counts_empty_refuse_shares_and_all_participant_heads() {
        let coordinator = ShardId(1);
        let (first, second) = (ShardId(2), ShardId(3));
        let refusal = |v, participants: &[ShardId]| CommittedFrame {
            version: Version(v + 1), lsn: Lsn(v + 1), sections: Default::default(),
            record: Record::Shard(ShardRecord::Xact {
                v, transaction: [0; 32], coordinator, outcome: XactOutcome::Refuse,
                writes: participants.iter().map(|&shard| Share { hold: None, shard, payload: vec![], sections: Vec::new() }).collect(), scoped: None,
            }),
        };
        let frames = [refusal(10, &[coordinator, first, second]), refusal(20, &[coordinator, first])];
        let obligations = coordinator_decisions(coordinator, &frames);
        let mut heads = BTreeMap::from([(first, Version(19)), (second, Version(9))]);
        assert_eq!(oldest_uncovered(&obligations, &heads), Some(Version(10)));
        heads.insert(second, Version(10));
        assert_eq!(oldest_uncovered(&obligations, &heads), Some(Version(20)));
        heads.insert(first, Version(20));
        assert_eq!(oldest_uncovered(&obligations, &heads), None);
        heads.remove(&second);
        assert_eq!(oldest_uncovered(&obligations, &heads), Some(Version(10)));
    }
}
