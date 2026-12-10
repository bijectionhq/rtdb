//! A sealed read witness whose footprint spans places on several owners, judged under one pinned cut (SHARD-v2 ix-guard,
//! R26).
//!
//! The unsharded evaluator reads one head. A witness over places on several shards reads one part per owner instead:
//!
//! - **Routing by cut.** Each place is the owner's part only where its sole owner at the cut (`sole_owner_at(place, cut)`) is that shard: the shard
//!   that owned the place at the pinned cut, never the one that owns it now. A commit on a place another shard owns at the
//!   cut is that owner's to report, so a place that moved after the cut is neither dropped nor counted twice.
//! - **One cut.** Every owner's part is read from the head the [`PinnedCut`] published for it, so every part reads the
//!   one version `v`. A part that holds frames above `v` leaves them out.
//! - **One matcher.** The parts' signed commits are merged by version and the footprint's one matcher judges them
//!   ([`rtdb_tx::transact::judge_witness_parts`]): a statistic that combines several owners' places is seen whole, and the
//!   witness is invalidated when any owner's part changed it.
//!
//! At N = 1 the cut is home's single part, which owns every place, and the answer is the unsharded evaluator's.

use std::sync::Mutex;

use rtdb_tx::transact::{LiveWitness, judge_witness_parts, witness_part};
use rtdb_index::witness::WitnessEvidence;
use rtdb_typed::{filter::WitnessSelection, summary_witness::SummaryWitness};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Place, TableRef}, labels::ReaderScope};

use super::index_read::SectionSource;
use super::pinned::PinnedCut;
use super::read::ShardReads;

impl ShardReads {
    /// Judges `witness`, minted at or below `cut`'s version, under that one pinned cut: each owner's part is read at the
    /// head the cut published for it over the places it owns at the cut (`locate` places the witness's typed place names under its table,
    /// as [`ShardReads::ranked_cut`] does), and the parts are judged together. Answers [`LiveWitness::Invalidated`] when
    /// any owner's part changed what the witness read, and [`LiveWitness::Stable`] with the earliest row expiry
    /// otherwise; a witness this cut cannot judge (minted above it, or no longer retained) is refused as an invalid read
    /// witness, as the unsharded evaluator refuses it.
    pub async fn live_witness(
        &self, cut: &PinnedCut, source: &SectionSource, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, scope: &ReaderScope,
        locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync),
    ) -> Result<LiveWitness> {
        // A cut whose lease at home lapsed is never read: what its parts held may have been trimmed.
        cut.require_held()?;
        // Row expiry is judged at the cut's one time, as a ranked read judges it (SHARD-v2 R36), not at a caller's instant.
        let now = cut.time(source).await?;
        let table = witness.selection().predicate().table.table_ref();
        let version: Version = cut.version();
        let refused: Mutex<Option<Anomaly>> = Mutex::new(None);
        let mut parts = Vec::new();
        for part in cut.parts() {
            let shard = part.shard();
            // R57-L2: a witness over a place several shards own observes each owner's partial; until then it is refused
            // `PLACE_SPLIT` where the place is split.
            let owns = |place: &[u8]| match self.placement.require_sole_owner_at(locate(&table, place), version.0) {
                Ok(owner) => owner.shard == shard,
                Err(error) => {
                    // The place's owner cannot be named at the cut: the part keeps it and the read is refused below, so
                    // a part never silently drops a place.
                    refused.lock().expect("the refusal lock is not poisoned").get_or_insert(error);
                    true
                }
            };
            parts.push(witness_part(part.head(), source.storage(), witness, scope, now, &owns).await?);
        }
        if let Some(error) = refused.into_inner().expect("the refusal lock is not poisoned") {
            return Err(error);
        }
        judge_witness_parts(witness, parts, version, now)
    }
}
