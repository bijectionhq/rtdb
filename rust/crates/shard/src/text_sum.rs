//! The anchor's sample of a place several shards own (SHARD-v2 R57 §3.1).
//!
//! Only the owner of `Place::anchor_cell` holds a shared place's published text history, and it advances it only from the sum
//! of every owner's exact partial at one pinned cut: each owner of the place at the cut must be pinned there, complete by V5′
//! (`ShardReads::pin_cut`), and the owners' answers must tile the place's cell space
//! ([`require_cut_tiling`]). A sum that is not complete at the cut is never used: the sample refuses
//! [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE), retryably, and the anchor samples again. No owner recounts its rows here:
//! each partial is the one its pinned head holds.

use std::collections::BTreeMap;

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{section::SectionKey, text::epochs::{OwnerPartial, PartitionDelta, PlaceEpochs, TextLabel, sum_partials}};
use rtdb_value::{coord::{TimedCut, Version}, error::{Anomaly, Result}, id::Place};

use super::pinned::PinnedCut;
use super::tiling::require_cut_tiling;

/// The exact sum, by label, of every owner's partial of `place` (named `name` under `key`'s table) at the pinned cut `cut`, as
/// the reader's map `reader` names its owners there. Refused [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE), retryably,
/// where an owner at the cut is not pinned in `cut` or the owners' answers do not tile the place.
pub fn owner_text_sum(
    reader: &ShardPlacement, cut: &PinnedCut, key: &SectionKey, name: &[u8], place: Place,
) -> Result<BTreeMap<TextLabel, PartitionDelta>> {
    let owners = reader.owner_shards_at(place, cut.version().0)?;
    let mut partials = Vec::new();
    for shard in owners {
        let part = cut.part(shard).ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "An owner of the place is not pinned at the sample cut, so its partial is missing from the sum"))?;
        for (_, set) in part.head().meta.text_partials(key, name) {
            partials.push(OwnerPartial::of_whole(set)?);
        }
    }
    require_cut_tiling(reader, cut, place)?;
    sum_partials(&partials)
}

/// The anchor `own`'s publication of `place` at the pinned cut `cut` (SHARD-v2 R57 §3.1): `history` advanced from the complete
/// owner sum there by [`PlaceEpochs::publish_sum`], at `sample`, the cut's version and time. A shard that does not own the
/// place's anchor cell at the cut is refused [`SHARD_STALE`](rtdb_writer::errors::SHARD_STALE): it holds no history to advance.
pub fn anchor_publication(
    reader: &ShardPlacement, own: ShardId, cut: &PinnedCut, sample: TimedCut, floor: Version,
    key: &SectionKey, name: &[u8], place: Place, history: &PlaceEpochs,
) -> Result<PlaceEpochs> {
    if sample.basis.version() != cut.version() {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A sample is published at the pinned cut it summed"));
    }
    if reader.owner_at(place.anchor_cell(), cut.version().0)?.shard != own {
        return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_STALE,
            "Only the owner of a place's anchor cell advances its published text history"));
    }
    let sum = owner_text_sum(reader, cut, key, name, place)?;
    history.publish_sum(sample, floor, sum)
}
