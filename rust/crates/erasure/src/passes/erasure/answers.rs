//! What closes an erase pass before it settles: the recorded answers of every database in its scope, and the scope
//! itself.
//!
//! An answer admitted at or after a home's purge fence opened a fresh mask that already held the erase, since the pass
//! takes its positions from the published mark, so it records nothing the erase closes
//! (Lean `RTDB.Erase.Answers.late_answer_is_clean`). The walk retires every earlier one the erase reaches.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_reclaim_ledger::{collection::CollectionRecords, held_answers::HeldAnswers};
use rtdb_typed::recorded_answer::{AnswerErasure, RecordedAnswer};
use rtdb_value::{coord::TimedCut, error::Result, timestamp::Timestamp};
use uuid::Uuid;

use super::{plan::{Erased, Member, SourceCuts}, walks::Joins};
use crate::{passes::collector::Collector, progress::{EraseProgress, EraseProgressRecords, Walk}};

/// The finished walk of every held-answer home in an erase's scope, with every database that joined the scope since the
/// pass read it proved clean.
/// Only [`Collector::close_scope`] forms one, and only it can form the record that settles the erase's store surfaces.
pub(super) struct ScopeClosed(());

impl ScopeClosed {
    pub(super) fn settled(
        self, at_micros: Option<i64>, family_mask_digest: Option<[u8; 32]>, answers: BTreeSet<[u8; 16]>,
    ) -> EraseProgress {
        EraseProgress::Settled { at_micros, family_mask_digest, answers }
    }
}

/// What the recorded answer `body`, held by `database` at `position`, says that it read. `None` where it does not say, so
/// that the purge retires it: the body matches its name, so no later read of it says more, and losing an answer only ends
/// a read lease, while refusing the walk would keep every erase of the family open for ever.
fn readable_evidence(database: Uuid, position: u64, body: &[u8]) -> Option<(TimedCut, AnswerErasure)> {
    match RecordedAnswer::recorded_erasure_for_purge(body) {
        Ok(Some((cut, erasure))) if cut.basis.position() == position => Some((cut, erasure)),
        Ok(None) => None,
        Ok(Some(_)) | Err(_) => {
            tracing::warn!(%database, position, "Retiring a recorded answer that does not decode, or that names another cut than its address");
            None
        }
    }
}

impl Collector {
    /// Retires every recorded answer of `scope` that `erased` reaches, then reads the scope again. `None` where a
    /// database joined it whose birth root `walks` does not prove: the pass has not walked it, so the next one must.
    /// A joined database that is proven is recorded so, and holds up no pass.
    ///
    /// The last read comes after every retained root was walked. A fork born later starts from a root its parent has
    /// held since that walk, which the walk patched, or from a root published after it under the mark, and an owed root says
    /// where that ends
    /// (Lean `RTDB.Erase.ForkScope.late_birth_is_patched`). A joined database recorded no answer that needs retiring:
    /// it was born under the mark, so each of its answers opened a mask that held the erase.
    ///
    /// The scope is wider than `members`: a lost predecessor whose roots are released has no image, yet its answers
    /// stay until its disposal settles. No image orders such a home's versions against the erase, so all of its answers
    /// go. Losing one only ends a read lease.
    pub(super) async fn close_scope(
        &self, progress: &EraseProgressRecords<'_>, scope: &[Uuid], members: &[Member], source_cuts: &SourceCuts, erased: &Erased<'_>,
        walks: &mut BTreeMap<Uuid, BTreeSet<Walk>>,
    ) -> Result<Option<ScopeClosed>> {
        let store = self.storage.store();
        let imaged: BTreeSet<Uuid> = members.iter().map(|member| member.database).collect();
        for database in scope.iter().copied().collect::<BTreeSet<_>>() {
            let imaged = imaged.contains(&database);
            // The disposal of an issuer without an image empties its home, and a hold on a lost one can still keep it.
            if !imaged && database == erased.issuer { continue; }
            // A settled disposal listed this home empty, below a floor no later answer passes.
            if !imaged && CollectionRecords::new(store.as_ref()).disposal_settled(database).await?.is_some() { continue; }
            HeldAnswers::new(self.storage.store().ephemeral_custody(), database, self.storage.object_names(database).await?)
                .purge_matching(self.storage.store(), self.storage.object_retirement(), |address, body| {
                    // Retire unrecognised bytes, including orphan parts and manifests.
                    if !RecordedAnswer::is_recorded_body(body) { return Ok(true); }
                    if !imaged { return Ok(true); }
                    let Some((cut, erasure)) = readable_evidence(database, address.position, body) else { return Ok(true); };
                    let source = source_cuts.bind(rtdb_value::coord::SpaceId::catalog(cut.basis.database))?;
                    let subjects = source.subjects(erased.subjects);
                    Ok(erasure.intersects(
                        |unit| erased.closed_units.contains(&unit.0),
                        |table, version| subjects.slot(
                            table, rtdb_value::id::Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal,
                        ).is_some(),
                    ))
                }).await?;
        }
        let joins = Joins::since(&self.storage, erased.issuer, erased.position, scope).await?;
        self.record_joins(progress, erased, &joins, walks).await?;
        Ok(joins.unproven.is_empty().then_some(ScopeClosed(())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_that_does_not_decode_has_no_evidence_and_refuses_no_walk() {
        let body = b"rtdb.held-answer\x04";
        assert!(RecordedAnswer::is_recorded_body(body) && RecordedAnswer::recorded_erasure_for_purge(body).is_err());
        assert!(readable_evidence(Uuid::nil(), 7, body).is_none());
    }
}
