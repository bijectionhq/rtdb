//! The anchor's sample of a place several shards own (SHARD-v2 R57 §3.1).
//!
//! Only the owner of `Place::anchor_cell` holds a shared place's published text history, and it advances it only from the sum
//! of every owner's exact partial at one pinned cut: each owner of the place at the cut must be pinned there, complete by V5′
//! (`ShardReads::pin_cut`), and the owners' answers must tile the place's cell space
//! ([`require_cut_tiling`]). A sum that is not complete at the cut is never used: the sample refuses
//! [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE), retryably, and the anchor samples again. No owner recounts its rows here:
//! each partial is the one its pinned head holds.

use std::collections::BTreeMap;

use rtdb_fold_persisted::history::{DbHead, HistoryCorrection, ShardPlacement, TextSamplePublished};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{section::SectionKey, text::epochs::{PartitionDelta, TextLabel, sum_partials}};
use rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, id::Place};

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
        partials.extend(part.head().meta.text_partials(key, name)?.into_iter().map(|(_, partial)| partial));
    }
    require_cut_tiling(reader, cut, place)?;
    sum_partials(partials.iter().map(|partial| partial.as_ref()))
}

/// The signed historical corrections every owner of `place` owes the anchor at the pinned cut `cut` (SHARD-v2 R57 §3.1, R51):
/// what each owner's pinned head holds owed of the place, in one list. A correction shown by several heads (a partial that
/// changed hands carries its owner's corrections with it) is one (decision, owner), so the anchor's record names it once.
pub fn owner_text_corrections(
    reader: &ShardPlacement, cut: &PinnedCut, key: &SectionKey, name: &[u8], place: Place,
) -> Result<Vec<HistoryCorrection>> {
    let mut owed = BTreeMap::new();
    for shard in reader.owner_shards_at(place, cut.version().0)? {
        let Some(part) = cut.part(shard) else {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "An owner of the place is not pinned at the sample cut, so its owed corrections are missing"));
        };
        for correction in part.head().meta.owed_text_corrections(key, name) {
            owed.insert((correction.decision, correction.owner), correction);
        }
    }
    Ok(owed.into_values().collect())
}

/// Whether `record`, the anchor's sample of a place, is due (SHARD-v2 R57 §3.1): it applies a signed correction an owner owes, or
/// its sum differs from the live counts the published history holds, so the sample folds drift in. A sample that does neither
/// changes no live count and no published value, and appends nothing: the anchor's tick keeps no record per tick of an idle place.
pub fn sample_due(meta: &DbHead, record: &TextSamplePublished) -> bool {
    !record.corrections.is_empty()
        || meta.text_epochs(&record.key, &record.place).is_some_and(|history| history.drifts_from(&record.sum))
}

/// The anchor `own`'s sample of `place` at the pinned cut `cut` (SHARD-v2 R57 §3.1): the record of the history `meta` holds
/// advanced from the complete owner sum there ([`DbHead::text_sample`]), at `sample`, the cut's version and time. A shard that
/// does not own the place's anchor cell at the cut is refused [`SHARD_STALE`](rtdb_writer::errors::SHARD_STALE): it is no
/// publisher. The record, appended to the anchor's stream and folded, is the publication ([`crate::ShardWriter::publish_text_sample`]).
#[allow(clippy::too_many_arguments)]
pub fn anchor_sample(
    reader: &ShardPlacement, own: ShardId, cut: &PinnedCut, sample: TimedCut, meta: &DbHead,
    key: &SectionKey, name: &[u8], place: Place,
) -> Result<TextSamplePublished> {
    if sample.basis.version() != cut.version() {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A sample is published at the pinned cut it summed"));
    }
    if reader.owner_at(place.anchor_cell(), cut.version().0)?.shard != own {
        return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_STALE,
            "Only the owner of a place's anchor cell advances its published text history"));
    }
    let sum = owner_text_sum(reader, cut, key, name, place)?;
    // The owners' signed corrections of the samples published before their erases reach the anchor here, with the sum: it
    // applies each once per (decision, owner), and the record that applies it is the ledger's entry.
    let owed = owner_text_corrections(reader, cut, key, name, place)?;
    meta.text_sample(key, name, sample, sum, owed)
}
