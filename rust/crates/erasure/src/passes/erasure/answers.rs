//! What closes an erase pass before it settles: the recorded answers of every database in its scope, and the scope
//! itself.
//!
//! An answer admitted at or after a home's purge fence opened a fresh mask that already held the erase, since the pass
//! takes its positions from the published mark, so it records nothing the erase closes
//! (Lean `RTDB.Erase.Answers.late_answer_is_clean`). The walk retires every earlier one the erase reaches.

use std::collections::BTreeSet;

use rtdb_reclaim_ledger::{collection::CollectionRecords, held_answers::HeldAnswers};
use rtdb_typed::recorded_answer::RecordedAnswer;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use super::plan::{ErasePlan, Erased, Member, SourceCuts};
use crate::{passes::collector::Collector, progress::EraseProgress};

/// The finished walk of every held-answer home in an erase's scope, with the scope unchanged since the pass read it.
/// Only [`Collector::close_scope`] forms one, and only it can form the record that settles the erase's store surfaces.
pub(super) struct ScopeClosed(());

impl ScopeClosed {
    pub(super) fn settled(self, at_micros: Option<i64>, family_mask_digest: Option<[u8; 32]>) -> EraseProgress {
        EraseProgress::Settled { at_micros, family_mask_digest }
    }
}

impl Collector {
    /// Retires every recorded answer of `scope` that `erased` reaches, then reads the scope again. `None` where a
    /// database joined it after the pass read it: the pass has not walked that database, so the next one must.
    ///
    /// The last read comes after every retained root was walked. A fork born later starts from a root its parent has
    /// held since that walk, which the walk patched, or from a root published after it under the mark
    /// (Lean `RTDB.Erase.ForkScope.late_birth_is_patched`).
    ///
    /// The scope is wider than `members`: a lost predecessor whose roots are released has no image, yet its answers
    /// stay until its disposal settles. No image orders such a home's versions against the erase, so all of its answers
    /// go. Losing one only ends a read lease.
    pub(super) async fn close_scope(
        &self, scope: &[Uuid], members: &[Member], source_cuts: &SourceCuts, erased: &Erased<'_>,
    ) -> Result<Option<ScopeClosed>> {
        let store = self.storage.store();
        let imaged: BTreeSet<Uuid> = members.iter().map(|member| member.database).collect();
        for database in scope.iter().copied().collect::<BTreeSet<_>>() {
            let imaged = imaged.contains(&database);
            // A settled disposal listed this home empty, below a floor no later answer passes.
            if !imaged && CollectionRecords::new(store.as_ref()).disposal_settled(database).await?.is_some() { continue; }
            HeldAnswers::new(self.storage.store().ephemeral_custody(), database)
                .purge_matching(self.storage.store(), self.storage.object_retirement(), |address, body| {
                    // Retire unrecognised bytes, including orphan parts and manifests.
                    if !RecordedAnswer::is_recorded_body(body) { return Ok(true); }
                    if !imaged { return Ok(true); }
                    let Some((cut, erasure)) = RecordedAnswer::recorded_erasure_for_purge(body)? else { return Ok(true); };
                    if cut.basis.position() != address.position {
                        use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
                        return Err(AnswerReadToken::invalid());
                    }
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
        let unchanged = ErasePlan::over(&self.storage).scope(erased.issuer).await? == scope;
        Ok(unchanged.then_some(ScopeClosed(())))
    }
}
