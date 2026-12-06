//! Exact reads at a past version across shards (SHARD-v1 §4, §8): each shard's state at `v` is its newest root whose
//! frontier is at or below `v` ([`exact_read_root`]) plus its stream's suffix through `v`, which home's multiplexed
//! log holds and [`StreamIndexes`] finds, with home's global records over the same versions (V6). The plan names log
//! positions only, so any pool node that reads home's log can serve it; no writer is asked.
//!
//! At N = 1 the plan is home's alone: its root and its one stream's suffix, today's exact read.

use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_fold_persisted::{meta::place_effect, pages::{ShardRoot, exact_read_root}};
use rtdb_tx::{replay::StreamIndexes, transact::{Effect, TransactState, TransactionRecord}};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::Version};

use super::port::{CommittedFrame, GlobalRecord, SHARD_UNSUPPORTED};
use super::topology::{StreamTail, global_records};

/// The code of the refusal of an exact read at a version below every root a shard has listed: an older root of roots
/// names the root it starts from.
pub const SHARD_EXACT_ROOT_MISSING: &str = "rtdb.shard/exact-root-missing";

/// One shard's part of an exact read at a version: where it starts and the log positions it adds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExactShard {
    pub shard: ShardId,
    /// The root it starts from; `None` for home, which starts from the root of roots itself.
    pub root: Option<ShardRoot>,
    /// The version the root covers.
    pub frontier: Version,
    /// The frames of its own stream, and of home's (whose global records it applies), with versions in
    /// `(frontier, v]`, in log order.
    pub suffix: Vec<(Lsn, Version)>,
}

/// Plans an exact read at `v` of `shards`: home from its own root, covering `home_frontier`, and every other shard from
/// its newest root among `candidates` (the shard roots of every kept root of roots) whose frontier is at or below `v`.
/// Refuses [`SHARD_EXACT_ROOT_MISSING`] for a shard none of whose roots serves `v`.
pub fn plan_exact(
    home_frontier: Version, candidates: &[ShardRoot], shards: &BTreeSet<ShardId>, indexes: &StreamIndexes, v: Version,
) -> Result<Vec<ExactShard>> {
    let suffix = |shard: ShardId, frontier: Version| -> Vec<(Lsn, Version)> {
        let mut suffix: Vec<(Lsn, Version)> = [shard, ShardId::HOME].into_iter().collect::<BTreeSet<_>>().into_iter()
            .filter_map(|stream| indexes.stream(stream.0))
            .flat_map(|stream| stream.frames_in(frontier, v).iter().copied())
            .collect();
        suffix.sort_unstable();
        suffix
    };
    shards.iter().map(|&shard| {
        if shard == ShardId::HOME {
            if home_frontier > v {
                return Err(missing(shard, v));
            }
            return Ok(ExactShard { shard, root: None, frontier: home_frontier, suffix: suffix(shard, home_frontier) });
        }
        let root = exact_read_root(candidates.iter().filter(|root| root.shard == shard), v).ok_or_else(|| missing(shard, v))?;
        Ok(ExactShard { shard, root: Some(root.clone()), frontier: root.frontier, suffix: suffix(shard, root.frontier) })
    }).collect()
}

fn missing(shard: ShardId, v: Version) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, SHARD_EXACT_ROOT_MISSING, "No root of the shard covers only versions at or below the read's")
        .with_context("shard", shard.0.into())
        .with_context("version", v.0.into())
}

/// The frames one shard's exact read at `v` adds to its root: its own stream's committed frames and home's global
/// records with versions in `(part.frontier, v]`, read from home's log.
pub async fn exact_suffix(log: &dyn StreamTail, part: &ExactShard, v: Version) -> Result<(Vec<CommittedFrame>, Vec<GlobalRecord>)> {
    if part.shard == ShardId::HOME {
        return Ok((log.tail(ShardId::HOME, part.frontier, v).await?, Vec::new()));
    }
    Ok((log.tail(part.shard, part.frontier, v).await?, global_records(log, part.frontier, v).await?))
}

/// Folds one shard's suffix into `state`, its state opened at the part's root: every transaction of its stream, and,
/// interleaved by version, the global records it applies before any later version (V6): a `Place`, and metadata
/// effects that address no table. Home's own frames fold whole. A `Restored` in the suffix is refused
/// [`SHARD_UNSUPPORTED`]: an exact read past a restore starts from a root at or above it.
pub fn fold_exact(state: &mut TransactState, frames: &[CommittedFrame], globals: &[GlobalRecord], v: Version) -> Result<()> {
    let mut globals = globals.iter().filter(|global| global.version <= v).peekable();
    for frame in frames.iter().filter(|frame| frame.version <= v) {
        while let Some(global) = globals.next_if(|global| global.version < frame.version) {
            fold_global(state, global)?;
        }
        match &frame.record {
            Record::Tx { payload, .. } => { state.apply(frame.version.0, TransactionRecord::decode(payload)?)?; }
            // A timed write's terminal on the shard's own stream (SHARD-v1 §5).
            Record::Settle { tx } => { state.apply(frame.version.0, TransactionRecord::Settle { tx: tx.0 })?; }
            Record::Refuse { tx } => { state.apply(frame.version.0, TransactionRecord::Refuse { tx: tx.0 })?; }
            Record::Shard(ShardRecord::Place { .. }) => {
                fold_global(state, &GlobalRecord { version: frame.version, record: frame.record.clone() })?;
            }
            Record::Restored { .. } => return Err(past_restore()),
            _ => {}
        }
    }
    for global in globals {
        fold_global(state, global)?;
    }
    Ok(())
}

fn fold_global(state: &mut TransactState, global: &GlobalRecord) -> Result<()> {
    match &global.record {
        Record::Shard(ShardRecord::Place { places, shard, epoch }) => state.fold_control(place_effect(places, *shard, *epoch, global.version.0)),
        Record::Restored { .. } => Err(past_restore()),
        Record::Tx { payload, .. } => {
            if let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? {
                let time = tx.receipt().system_time;
                for effect in tx.effects() {
                    if let Effect::Meta(change) = effect
                        && change.addressed_table().is_none()
                    {
                        state.fold_global(change.clone(), time)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn past_restore() -> Anomaly {
    Anomaly::unsupported(SHARD_UNSUPPORTED, "An exact read past a restore starts from a root at or above it")
}
