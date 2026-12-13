//! Multiplexed replay admission and retained placement coordinates.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::ShardRecord};
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::Entry;
use rtdb_value::{coord::Version, error::Result};

use super::{Committed, SHARD_FRAME_STALE, TransactionRecord};

impl Committed {
    /// Reads the log as home's log of a database of shards (SHARD-v2 §2): a node runs this only for a database
    /// configured with more than one shard. Every frame's version is then read from its own header, and a frame of
    /// another stream is refused ([`SHARD_FRAME_STALE`]). Called before any frame is applied; at N = 1 nothing calls it
    /// and every frame stays at the stream's one offset.
    pub fn read_sharded(&mut self) {
        self.sharded = true;
    }

    /// Reads the log as home's log of a database of shards when the state it opened from is one (SHARD-v1 §8): its root
    /// lists other shards' roots, or its placement map names a shard's own database. A root of one stream leaves the
    /// replay aligned, as it always was.
    pub fn read_sharded_if_placed(&mut self) {
        let head = self.transactions.head();
        if !head.catalog().shard_roots().is_empty() || head.meta.shard_placement().own_streams().next().is_some() {
            self.read_sharded();
        }
    }

    /// Turns an aligned home replay into one of a database of shards, at the first frame only such a log holds
    /// (SHARD-v1 §0, §9, [`only_shards_hold`]): a split's `Place` or `Adopted`, a cross-shard record, or one of `Prepare`,
    /// `Stream` or `Mark`. A replay that opened on the log before its database ran shards, a follower's or a
    /// writer's catching up, meets them in its tail. Every frame applied so far sat at the one aligned offset, so each
    /// is recorded on home's stream at the version that offset gave it, and the replay goes on as one opened over a
    /// database of shards would.
    pub(super) fn begin_sharded(&mut self) -> Result<()> {
        let count = u64::try_from(self.records.len()).unwrap_or(u64::MAX);
        let first = self.head.0.saturating_add(1).saturating_sub(count).max(1);
        let stream = self.stream;
        for at in first..=self.head.0 {
            self.home.push_frame(Lsn(at), &stream)?;
        }
        self.read_sharded();
        Ok(())
    }

    /// The retained Control stream's last address for a writer on the same seat.
    pub fn control_tail(&self) -> Option<(Version, u32)> { self.control.last().map(|(_, address)| *address) }
}

/// Whether `record` is one of the cross-shard protocol's (SHARD-v2 §4), which only a multi-stream database holds.
pub(super) fn cross_shard(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. })
}

/// Whether `entry` is a frame only home's log of a database of shards holds: another shard's (refused when read), a
/// split's `Place` or `Adopted`, which no database of one shard writes (§8), a cross-shard record (§6), or one of the
/// global records of a shard's database (§9, V7).
pub(super) fn only_shards_hold(entry: &Entry<Record>) -> bool {
    entry.coordinates.stream != FrameStream::Home
        || matches!(&entry.record, Record::Shard(record)
            if matches!(record, ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) || cross_shard(record) || stage_2(record))
}

/// Whether `record` is one of the global records of a shard's own database (SHARD-v1 §9, V7), which only home's log of a
/// database of shards holds.
pub(super) fn stage_2(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. })
        || scope_control(record)
}

/// Whether `record` is the scoped erase's control record (SHARD-v2 §5.1), which only home's log of a database of shards
/// holds.
fn scope_control(record: &ShardRecord) -> bool {
    matches!(record, ShardRecord::ScopedGrant { .. } | ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }
        | ShardRecord::OwnerSegment { .. } | ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. })
}

/// What an adopted giver frame at `held` folds, and at which version: a transaction at its own, a cross-shard share at
/// the decision's `v`, whose frame's version says whether a root holds it; nothing for any other record.
pub(super) fn adopted_frame(
    held: Version, record: &Record, sections: &rtdb_history::Entry,
) -> Result<Option<(Version, Version, TransactionRecord)>> {
    if let Some(transaction) = TransactionRecord::from_entry(sections)? {
        // A copied entry lacks the original issuer's authenticated log scope.
        transaction.check_escrow_replay_scope(None)?;
        return Ok(Some((held, held, transaction)));
    }
    Ok(match record {
        Record::Shard(record) => match record.share_of() {
            Some((v, share)) => Some((held, Version(v), crate::log_entry::share_transaction(share)?)),
            None => None,
        },
        _ => None,
    })
}
