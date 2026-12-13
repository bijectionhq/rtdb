//! X9 evidence is read by the coordinator from the retained decision frames and
//! the participants' durable streams. F1 uses Home's published root inventory.

use crate::HeadPlacement as _;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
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
/// even for an empty share, since every holder writes one at its reserved slot. A mixed global is no exception: its every
/// owner is a reserved holder of Home's take and writes its terminal (X.28 Z11, matrix column G), so every share but the
/// coordinator's own is retained for.
fn coordinator_decisions(coordinator: ShardId, frames: &[CommittedFrame]) -> BTreeMap<Version, BTreeSet<ShardId>> {
    frames.iter().filter_map(|frame| match &frame.record {
        Record::Shard(ShardRecord::Xact { v, coordinator: owner, writes, .. }) if *owner == coordinator => Some((
            Version(*v),
            writes.iter().filter(|share| share.shard != coordinator).map(|share| share.shard).collect(),
        )),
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
    use rtdb_shard_proof::record::{HolderSlots, Share, ShareKind, XactOutcome};

    use super::*;

    /// One share of an `Xact` at `v` coordinated by `coordinator` (R87 X.37.1): the coordinator's is its Coordinator share,
    /// every other a Holder at slots around `v`.
    fn share(v: u64, coordinator: ShardId, shard: ShardId, payload: Vec<u8>) -> Share {
        let kind = if shard == coordinator {
            ShareKind::Coordinator
        } else {
            ShareKind::Holder(HolderSlots { held_at: Version(v - 1), terminal_at: Version(v + 2) })
        };
        Share { kind, hold: None, shard, payload, sections: Vec::new() }
    }

    #[test]
    fn xact_void_keeps_each_named_participant_obligation() {
        let coordinator = ShardId(1);
        let holder = ShardId(2);
        let frame = CommittedFrame::record(Version(18), Lsn(12), Record::Shard(ShardRecord::Xact {
            v: 10, transaction: [0; 32], coordinator, outcome: XactOutcome::Void, scoped: None,
            writes: [coordinator, holder].into_iter()
                .map(|shard| share(10, coordinator, shard, Vec::new())).collect(),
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
                share(10, coordinator, coordinator, vec![1]),
                share(10, coordinator, writer, vec![2]),
                share(10, coordinator, reader, vec![]),
            ]),
            decision(20, XactOutcome::Refuse, vec![
                share(20, coordinator, coordinator, vec![]),
                share(20, coordinator, reader, vec![]),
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
                writes: participants.iter().map(|&shard| share(v, coordinator, shard, vec![])).collect(), scoped: None,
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
