//! Reads of a database written across shards (SHARD-v1 §4): the shards a read touches answer at one version `v_r`,
//! each part at its own last batch at or below it, and the read unions their rows. At one shard none of this runs.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{error::{Anomaly, Kind, RouteRefusal, Result}, id::TableRef, coord::Version, coord::Cut as Basis};
use rtdb_fold_persisted::read::{AdmittedRead, AdmittedShards, NonEmpty};
use super::read_selector::{ReadPoint, ReadSelector};
use rtdb_value::coord::TimedCut as Cut;

pub use rtdb_writer::shard::{FreshRead, SHARD_CROSS_SHARD, SHARD_INCOMPLETE, ShardHead, ShardReads};

use super::{DatabaseHandle, read_capture::{CapturedHead, DatabaseRead, admit_cut, exact}, read_files::DatabaseFiles};

impl DatabaseHandle {
    /// The readers of each shard of a database this node writes across several; `None` at one shard, whose reads take
    /// today's path, and where this node writes nothing.
    pub async fn shard_reads(&self) -> Result<Option<ShardReads>> {
        match self.writes.shard_reads().await {
            Err(error) if error.is(&Kind::Route(RouteRefusal::NoWriter)) => Ok(None),
            reply => reply,
        }
    }
}

/// One shard's part of a read across shards: the head it published and the cut it reads at.
#[derive(Clone, Debug)]
pub struct ShardCut {
    pub shard: ShardId,
    pub head: CapturedHead,
    pub cut: Cut,
}

/// The cuts of a read across shards, before it loads its tables.
#[derive(Clone, Debug)]
pub struct ShardCuts {
    /// The read's version `v_r`, at the latest system time any part reads at.
    pub cut: Cut,
    /// In shard order, home's first where the read touches home.
    pub parts: Vec<ShardCut>,
}

impl ShardCuts {
    /// The part whose head the read answers its catalog from: home's where it touches home, else its first. [`select`]
    /// never returns cuts without a part.
    pub fn primary(&self) -> Option<&ShardCut> {
        self.parts.first()
    }

    /// The read of every part with those of `tables` it holds resident: a table home created after a shard split off
    /// is not in that shard's catalog, and has no rows there.
    pub async fn read(&self, tables: &[TableRef]) -> Result<DatabaseRead> {
        let placement = self.primary().map(|part| part.head.shard_placement().clone()).unwrap_or_default();
        let mut parts = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            parts.push((part.shard, part.head.read(part.cut, &part.held(tables)).await?));
        }
        DatabaseRead::sharded(self.cut, placement, parts)
    }

    /// The read across every part admitted for its statements to open (SHARD-v1 §4, Pass J D4): `v_r` stays the
    /// version this selection fixed, each part at its own cut, the catalog answered by the primary part.
    pub fn admitted(&self) -> Result<AdmittedRead> {
        let placement = self.primary().map(|part| part.head.shard_placement().clone()).unwrap_or_default();
        let parts = self.parts.iter()
            .map(|part| Ok((part.shard, admit_cut(&part.head, part.cut)?)))
            .collect::<Result<Vec<_>>>()?;
        let parts = NonEmpty::try_from_vec(parts)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part"))?;
        Ok(AdmittedRead::Shards(AdmittedShards::new(self.cut, placement, parts)))
    }
}

impl ShardCut {
    fn held(&self, tables: &[TableRef]) -> Vec<TableRef> {
        tables.iter().filter(|table| self.head.contains_table(table)).cloned().collect()
    }
}

/// The cut of each of `shards` at the version `at` selects (SHARD-v1 §4): a fresh read across them at `v_r`
/// ([`ShardReads::fresh`]), `AtLeast` and `Exactly` waiting until every shard is complete through their basis; an
/// `Exactly` read at its basis, and an `AsOf` read at the last version at or below its time that none of the shards
/// passed. Each part reads at its own last batch at or below the version, refused `rtdb/history-window` below its floor.
///
/// No version a client sees is an idle marker's (SHARD-v1 §13 A7): a floor or an `Exact` basis that is a marker's is mapped
/// down to the last real version below it, the head answers at a real version, and the cut's system time is that of the
/// last version every shard it touches has a frame of its stream at or above, a marker's included, which is the last one a
/// follower can prove them complete through.
pub async fn select(reads: &ShardReads, shards: &BTreeSet<ShardId>, storage: &DatabaseFiles, selector: ReadSelector) -> Result<ShardCuts> {
    let selector = real_selector(selector, |version| reads.real_below(version));
    let provable = reads.provable_through(shards).0;
    let basis = selector.required_version();
    let fresh = reads.fresh(shards, basis).await?;
    let heads: Vec<(ShardId, CapturedHead)> = fresh.heads.into_iter()
        .map(|part| (part.shard, CapturedHead::from(part.head))).collect();
    let version = match selector.point {
        ReadPoint::Exact(basis) => basis.position(),
        ReadPoint::AsOf(time) => {
            let mut latest = 0;
            for (_, head) in &heads {
                let pos = storage.batch_at(head, time).await?;
                latest = latest.max(head.surviving_position_at(pos, time));
            }
            latest.min(fresh.version.0)
        }
        ReadPoint::Head | ReadPoint::Linearizable => fresh.version.0,
    };
    cuts_at(heads, storage, version, provable, selector).await
}

/// One shard as a follower folded it from home's multiplexed log: its head, and the last version of its own stream the
/// follower read, a marker frame's included.
#[derive(Clone, Debug)]
pub struct FollowerPart {
    pub shard: ShardId,
    pub head: CapturedHead,
    pub streamed: u64,
    /// The last real version below each recent marker frame, the same for every part of one read.
    pub markers: std::sync::Arc<rtdb_tx::replay::MarkerMap>,
}

impl FollowerPart {
    /// The version this shard is complete through, from the log alone (V5): a shard is complete through `v` iff its
    /// stream holds a frame at or above `v`, since home appends a stream's frames only above its last and a lower
    /// version granted and never written is a hole. A follower sees no grant, so the sequencer's `last_grant` reaches
    /// it only as a frame: an idle shard's writer covers its grants with a marker frame within a bounded delay
    /// (`ShardWriter::mark_idle`), and its stream's last version is then at or above every version it was granted.
    pub fn complete_through(&self) -> u64 { self.head.cut().basis.position().max(self.streamed) }
}

/// The cuts of a read across shards from heads a follower folded from home's multiplexed log (SHARD-v1 §4), home's
/// first. Each shard is complete through the last version of its stream the follower read
/// ([`FollowerPart::complete_through`]), and the read through the lowest of them, `v_c`: `Latest` and `AtLeast` answer
/// at `v_c`, `Exactly` at its basis, and `AsOf` at the last version at or below its time and `v_c`. A basis above `v_c`
/// is refused [`SHARD_INCOMPLETE`] (Busy) until the follower has read a frame at or above it on every touched shard,
/// which an idle shard's marker gives within a bounded delay; a linearizable read is the writer's.
///
/// No version a client sees is an idle marker's (SHARD-v1 §13 A7): a marker frame proves a shard complete through its
/// version, and names no state of its own. The follower maps `complete`, the selector's floor and an `Exact` basis down
/// to the last real (non-marker) version at or below each, so a basis that is a marker's answers at the last real
/// version below it, and a head answers at a real version, never at the marker an idle shard's stream ends in. Every
/// shard is proven complete through the version it answers at, so its system time is provable.
pub async fn complete_cuts(parts: Vec<FollowerPart>, storage: &DatabaseFiles, selector: ReadSelector) -> Result<ShardCuts> {
    let markers = parts.first().map(|part| std::sync::Arc::clone(&part.markers)).unwrap_or_default();
    let complete = parts.iter().map(FollowerPart::complete_through).min()
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards touches no shard"))?;
    let complete = markers.real(Version(complete)).0;
    let selector = real_selector(selector, |version| markers.real(version));
    let heads: Vec<(ShardId, CapturedHead)> = parts.into_iter().map(|part| (part.shard, part.head)).collect();
    if selector.is_linearizable() {
        return Err(Anomaly::from_code(crate::errors::FOLLOWER_SOURCE, "A linearizable read is the writer's"));
    }
    if selector.required_version().is_some_and(|version| version.0 > complete) {
        return Err(incomplete(complete));
    }
    let version = match selector.point {
        ReadPoint::Linearizable => unreachable!(),
        ReadPoint::Head => complete,
        ReadPoint::Exact(basis) => basis.position(),
        ReadPoint::AsOf(time) => {
            let mut latest = 0;
            for (_, head) in &heads {
                let pos = storage.batch_at(head, time).await?;
                latest = latest.max(head.surviving_position_at(pos, time));
            }
            latest.min(complete)
        }
    };
    cuts_at(heads, storage, version, complete, selector).await
}

/// `selector` with its floor and `Exact` basis mapped by `real` to the last real version at or below each: no version a
/// client sees is a marker's (SHARD-v1 §13 A7).
fn real_selector(selector: ReadSelector, real: impl Fn(Version) -> Version) -> ReadSelector {
    let down = |basis: Basis| Basis::new(basis.database_id(), real(Version(basis.position())).0);
    ReadSelector {
        floor: selector.floor.map(down),
        point: match selector.point {
            ReadPoint::Exact(basis) => ReadPoint::Exact(down(basis)),
            point => point,
        },
        cap: selector.cap,
    }
}

fn incomplete(complete: u64) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A shard the read touches is not yet folded through the read's basis here")
        .with_context("complete-through", complete.into())
}

/// Each of `heads` at its own last batch at or below `version`, refused `rtdb/history-window` below its floor. The cut's
/// system time is reported only as far as a follower can prove every shard complete: through `provable`, so a `version`
/// above it reports the time of the last version at or below `provable`, which no shard can still change.
async fn cuts_at(
    heads: Vec<(ShardId, CapturedHead)>, storage: &DatabaseFiles, version: u64, provable: u64, selector: ReadSelector,
) -> Result<ShardCuts> {
    let mut parts = Vec::with_capacity(heads.len());
    let check_undone = matches!(selector.point, ReadPoint::Exact(_) | ReadPoint::AsOf(_));
    for (shard, head) in heads {
        if check_undone {
            head.check_not_undone(version)?;
        }
        let current = head.cut();
        let cut = if current.basis.position() <= version { current }
            else { exact(&head, storage, Basis::new(current.basis.database_id(), version)).await? };
        rtdb_fold_persisted::read::within_floor(cut, head.history_floor())?;
        if let Some(cap) = selector.cap {
            rtdb_fold_persisted::read::within_floor(Cut { basis: cut.basis, system_time: cap }, head.history_floor())?;
        }
        parts.push(ShardCut { shard, head, cut });
    }
    // `fresh` answers in shard order, so home's part, shard 0, is first where the read touches home.
    let first = parts.first().map(|part| part.cut)
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards touches no shard"))?;
    for required in [selector.floor, selector.exact_basis()].into_iter().flatten() {
        if required.database_id() != first.basis.database_id() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
        }
    }
    if let Some(floor) = selector.floor && floor.position() > version {
        return Err(rtdb_fold_persisted::persisted::basis_ahead());
    }
    let system_time = if provable >= version {
        parts.iter().map(|part| part.cut.system_time).max().unwrap_or(first.system_time)
    } else {
        let mut latest = None;
        for part in &parts {
            let cut = if part.cut.basis.position() <= provable { part.cut }
                else { exact(&part.head, storage, Basis::new(part.cut.basis.database_id(), provable)).await? };
            latest = latest.max(Some(cut.system_time));
        }
        latest.unwrap_or(first.system_time)
    };
    Ok(ShardCuts { cut: Cut { basis: Basis::new(first.basis.database_id(), version), system_time }, parts })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marker_basis_maps_down_while_a_park_or_lease_beacon_version_is_a_real_one() {
        let basis = |position| Basis::new([1; 16], position);
        // 10 and 11 are idle markers above the real version 9, a park (or lease) beacon, a real and visible frame.
        let markers = rtdb_tx::replay::MarkerMap::new([(Version(10), Version(9)), (Version(11), Version(9))]);
        let down = |selector| real_selector(selector, |version| markers.real(version));
        assert_eq!(down(ReadSelector::exact(basis(11))).exact_basis(), Some(basis(9)), "an Exact marker basis reads at the real version below");
        assert_eq!(down(ReadSelector::at_least(basis(10))).floor, Some(basis(9)), "a marker floor is the real version below");
        assert_eq!(down(ReadSelector::exact(basis(9))).exact_basis(), Some(basis(9)), "the park beacon's version is real and visible");
        assert_eq!(down(ReadSelector::latest()), ReadSelector::latest());
        assert_eq!(markers.real(Version(11)), Version(9));
    }
}
