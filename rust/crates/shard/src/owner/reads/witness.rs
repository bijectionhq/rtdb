//! A sealed read witness whose footprint spans places on several owners, judged under one pinned cut (SHARD-v2 ix-guard,
//! R26, R41, R43).
//!
//! The unsharded evaluator reads one head. A witness over places on several shards reads one part per owner instead:
//!
//! - **Routing by cut, per table.** Each place is the owner's part only where its sole owner at the cut (`sole_owner_at(place, cut)`) is that shard: the shard
//!   that owned the place at the pinned cut, never the one that owns it now. A commit on a place another shard owns at the
//!   cut is that owner's to report, so a place that moved after the cut is neither dropped nor counted twice. The data
//!   places are routed under the data table and the membership group under the table of its section (R43), so a witness
//!   whose membership lies in another table, on another owner, reads both.
//! - **One cut.** Every owner's part is read from the head the [`PinnedCut`] published for it
//!   ([`ShardReads::pin_cut_for_witness`] holds the data owners and the membership owner on that one cut, the membership owner
//!   even where the data result is empty), so every part reads the one version `v`. A part that holds frames above `v` leaves
//!   them out.
//! - **One matcher.** The parts' signed commits are merged by version and the footprint's one matcher judges them once
//!   ([`rtdb_tx::transact::judge_witness_parts`]): a statistic that combines several owners' places is seen whole, and the
//!   witness is invalidated when any owner's part changed it.
//! - **The witness's own cut is checked first.** It lies at or above the authoritative retention floor, and its time is at or
//!   below the version line's time at the pinned cut (the line's time never moves back).
//! - **Every owner of every place answers.** The owners the cut holds tile each place's cell space at the cut
//!   ([`crate::tiling`], R57 §4); an owner left out refuses the read `incomplete`.
//!
//! The same collection, in `Use::Unchanged`, is the ordered guard's: [`ordered_witness_part`].
//!
//! At N = 1 the cut is home's single part, which owns every place, and the answer is the unsharded evaluator's.

use crate::HeadPlacement as _;
use std::{collections::BTreeSet, sync::{Arc, Mutex}};

use crate::shard_placement::ShardPlacement;
use rtdb_fold_persisted::{head::HeadState};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::witness::WitnessEvidence;
use rtdb_tx::transact::{LiveWitness, Use, WitnessPart, judge_witness_parts, witness_part_for_tables};
use rtdb_typed::{filter::WitnessSelection, summary_witness::SummaryWitness};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Place, TableRef}, labels::ReaderScope, timestamp::Timestamp};

use super::index_read::SectionSource;
use super::pinned::PinnedCut;
use crate::owner::reads::fresh::ShardReads;
use crate::placement::tiling::{Answer, require_tiling};

/// Where a witness's named places lie: `locate` places a table's place name, as [`ShardReads::ranked_cut`] does.
pub(crate) type Locate<'a> = &'a (dyn Fn(&TableRef, &[u8]) -> Place + Sync);

/// The places a witness reads that name one: its data places under the data table, and the membership group under the table of
/// its section. A witness that names no data place reads the whole table, which no place stands for.
pub(crate) fn named_places(witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, locate: Locate<'_>) -> BTreeSet<Place> {
    let predicate = witness.selection().predicate();
    let data = predicate.table.table_ref();
    let mut places: BTreeSet<Place> = predicate.places.iter().map(|name| locate(&data, name)).collect();
    for membership in witness.footprint().memberships() {
        places.insert(locate(&membership.section.table, &membership.place));
    }
    places
}

/// One owner's part of an ordered witnessed guard (SHARD-v2 R43): `head` read in `Use::Unchanged` over the places `shard` owns
/// at the decision's predecessor `before` by `placement`, each routed under its own table. A read-only membership owner is a part
/// like any other, and an owner whose evidence is missing or retired is an error here, never an empty part. The writer collects
/// every owner's part, then judges them all once ([`rtdb_tx::transact::judge_unchanged_witness_parts`]).
pub(crate) async fn ordered_witness_part(
    placement: &ShardPlacement, shard: ShardId, head: &HeadState, buffers: &Arc<BufferPool>,
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, scope: &ReaderScope, before: Version, locate: Locate<'_>,
) -> Result<WitnessPart> {
    let refused = Mutex::new(None);
    let owns = owns_at(placement, shard, head, before, locate, &refused);
    let part = witness_part_for_tables(head, buffers, witness, scope, Use::Unchanged, &owns).await?;
    drop(owns);
    match refused.into_inner().expect("the refusal lock is not poisoned") {
        Some(error) => Err(error),
        None => Ok(part),
    }
}

/// Whether `shard` is the part of a place of a table at the cut `version` (SHARD-v2 R57 §3). Asked of a place name alone, whether it
/// owns a cell of the place there: a place several shards own is observed at each of them, as a partial, and the owners' answers
/// tile its cell space ([`ShardReads::require_cut_tiles`]). Asked of a row's key as well, whether it owns the row's cell there, so
/// each owner reports only its own rows. A place whose owners cannot be named (below the placement trail) is kept by the part
/// and recorded in `refused`, so a part never silently drops a place and the read is refused after the parts.
pub(crate) fn owns_at<'a>(
    placement: &'a ShardPlacement, shard: ShardId, head: &'a HeadState, version: Version, locate: Locate<'a>,
    refused: &'a Mutex<Option<Anomaly>>,
) -> impl Fn(&TableRef, &[u8], Option<&[u8]>) -> bool + Send + Sync + 'a {
    move |table: &TableRef, name: &[u8], row: Option<&[u8]>| {
        let place = locate(table, name);
        let decided = match row {
            None => placement.owner_shards_at(place, version.0).map(|owners| owners.contains(&shard)),
            Some(key) => {
                let cell = rtdb_tx::typed::placer::cell_in(head.snapshot().lineage_keys(), table, place, key);
                placement.owner_at(cell, version.0).map(|owner| owner.shard == shard)
            }
        };
        decided.unwrap_or_else(|error| {
            refused.lock().expect("the refusal lock is not poisoned").get_or_insert(error);
            true
        })
    }
}

impl ShardReads {
    /// Judges `witness`, minted at or below `cut`'s version, under that one pinned cut: each owner's part is read at the
    /// head the cut published for it over the places it owns at the cut, each routed under its own table (`locate` places the
    /// witness's typed place names under their table, as [`ShardReads::ranked_cut`] does), and the parts are judged together
    /// once. Answers [`LiveWitness::Invalidated`] when any owner's part changed what the witness read, and
    /// [`LiveWitness::Stable`] with the earliest row expiry otherwise; a witness this cut cannot judge (minted above it, below the
    /// retention floor, or no longer retained) is refused as an invalid read witness, as the unsharded evaluator refuses it.
    pub async fn live_witness(
        &self, cut: &PinnedCut, source: &SectionSource, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, scope: &ReaderScope,
        locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync),
    ) -> Result<LiveWitness> {
        self.live_witness_at(cut, source, witness, scope, locate, Timestamp::MIN).await
    }

    /// [`Self::live_witness`] with the clock boundary `clock` admitted beside the cut's line time (R86): row expiry is judged at
    /// the later of the two, one instant for every owner, so a contributor whose only change is its expiry at a time no newer commit
    /// has advanced the pinned line to is still seen across owners. A clock below the cut's time changes nothing; a later one can
    /// only expose more expiries, each of which the judge walks as its own boundary, so it never makes a changed witness stable.
    pub async fn live_witness_at(
        &self, cut: &PinnedCut, source: &SectionSource, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, scope: &ReaderScope,
        locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync), clock: Timestamp,
    ) -> Result<LiveWitness> {
        // A cut whose lease at home lapsed is never read: what its parts held may have been trimmed.
        cut.require_held()?;
        // Row expiry is judged at the cut's one time (SHARD-v2 R36), or at the admitted clock boundary where it is later (R86).
        let now = cut.time(source).await?.max(clock);
        let version: Version = cut.version();
        self.require_witness_cut(cut, source, witness).await?;
        self.require_cut_tiles(cut, &named_places(witness, locate))?;
        let refused = Mutex::new(None);
        let mut parts = Vec::new();
        for part in cut.parts() {
            let shard = part.shard();
            let owns = owns_at(&self.placement, shard, part.head(), version, locate, &refused);
            parts.push(witness_part_for_tables(part.head(), source.storage(), witness, scope, Use::Live, &owns).await?);
        }
        if let Some(error) = refused.into_inner().expect("the refusal lock is not poisoned") {
            return Err(error);
        }
        judge_witness_parts(witness, parts, version, now)
    }

    /// Refuses `incomplete` a cut that leaves an owner of a named place out (SHARD-v2 R57 §4): the owners the cut holds name the cells
    /// they own at its version, each by the placement map of its own pinned head ([`Answer::at_cut`]), judged against
    /// `owners_at` at the pinned cut, and together they must tile each place's cell space with no gap and no overlap.
    fn require_cut_tiles(&self, cut: &PinnedCut, places: &BTreeSet<Place>) -> Result<()> {
        let at = cut.version();
        let answers = cut.parts()
            .map(|part| Answer::at_cut(&self.placement, part.head().meta.shard_placement(), part.shard(), at))
            .collect::<Result<Vec<_>>>()?;
        for place in places {
            match place.cells() {
                Some(window) => require_tiling(&self.placement, at, &window, &answers)?,
                None if cut.part(ShardId::HOME).is_none() => {
                    return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The cut leaves out home, which owns a place the witness reads"));
                }
                None => {}
            }
        }
        Ok(())
    }
}
