//! What closes an erase pass before it settles: the recorded answers of every database in its scope, and the scope
//! itself.
//!
//! An answer admitted at or after a home's purge fence opened a fresh mask that already held the erase, since the pass
//! takes its positions from the published mark, so it records nothing the erase closes
//! (Lean `RTDB.Erase.Answers.late_answer_is_clean`). The walk retires every earlier one the erase reaches.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_reclaim_ledger::{collection::CollectionRecords, held_answers::HeldAnswers};
use rtdb_read::query_witness::{is_recorded_body, recorded_erasure, AnswerErasure};
use rtdb_storage_encoding::coord::TimedCut;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use super::{plan::{Erased, Member, SourceCuts}, walks::Joins};
use crate::{passes::collector::Collector, progress::{EraseProgress, EraseProgressRecords, Walk}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retirement;
use retirement::Home;

/// The finished walk of every held-answer home in an erase's scope, with every database that joined the scope since the
/// pass read it proved clean.
/// Only [`Collector::close_scope`] forms one, and only it can form the record that settles the erase's store surfaces.
pub(super) struct ScopeClosed(());

impl ScopeClosed {
    pub(super) fn settled(
        self, at_micros: i64, family_mask_digest: Option<[u8; 32]>, answers: BTreeSet<[u8; 16]>,
    ) -> EraseProgress {
        EraseProgress::Settled { at_micros, family_mask_digest, answers }
    }
}

/// What the recorded answer `body`, held by `database` at `position`, says that it read. `None` where it does not say, so
/// that the purge retires it: the body matches its name, so no later read of it says more, and losing an answer only ends
/// a read lease, while refusing the walk would keep every erase of the family open for ever.
fn readable_evidence(database: Uuid, position: u64, body: &[u8]) -> Option<(TimedCut, AnswerErasure)> {
    let decoded = recorded_erasure(body).map(|pair| (pair.0.basis.position(), pair));
    let evidence = retirement::evidence_at(decoded, position);
    if evidence.is_none() {
        tracing::warn!(%database, position, "Retiring a recorded answer that does not decode, or that names another cut than its address");
    }
    evidence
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
        let imaged: BTreeSet<Uuid> = members.iter().map(|member| member.database).collect();
        for database in scope.iter().copied().collect::<BTreeSet<_>>() {
            let home = retirement::home(imaged.contains(&database), database == erased.issuer);
            let Some(imaged) = self.answer_home(database, home).await? else { continue };
            self.retire_home_answers(database, imaged, source_cuts, erased).await?;
        }
        let joins = Joins::since(&self.storage, erased.issuer, erased.position, scope).await?;
        self.record_joins(progress, erased, &joins, walks).await?;
        Ok(retirement::complete(joins.unproven.len()).then_some(ScopeClosed(())))
    }

    async fn retire_home_answers(&self, database: Uuid, imaged: bool, source_cuts: &SourceCuts, erased: &Erased<'_>) -> Result<()> {
        HeldAnswers::new(self.storage.store().ephemeral_custody(), database, self.storage.object_names(database).await?)
            .purge_matching(self.storage.store(), self.storage.object_retirement(), |address, body| {
                retirement::retire(imaged, is_recorded_body(body), || {
                    let (cut, erasure) = readable_evidence(database, address.position, body)?;
                    Some(source_cuts.bind(rtdb_storage_encoding::coord::SpaceId::catalog(cut.basis.database)).map(|source| {
                        let subjects = source.subjects(erased.subjects);
                        erasure.intersects(
                            |unit| erased.closed_units.contains(&unit.0),
                            |table, version| subjects.slot(
                                table, rtdb_storage_encoding::id::Iid(version.iid), Timestamp(version.system_from), version.version, version.ordinal,
                            ).is_some(),
                        )
                    }))
                })
            }).await?;
        Ok(())
    }

    async fn answer_home(&self, database: Uuid, home: Home) -> Result<Option<bool>> {
        match home {
            Home::IssuerDisposal => Ok(None),
            Home::CheckDisposal => {
                let records = CollectionRecords::new(self.storage.store().as_ref());
                Ok(records.disposal_settled(database).await?.is_none().then_some(false))
            }
            Home::Imaged => Ok(Some(true)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_that_does_not_decode_has_no_evidence_and_refuses_no_walk() {
        let body = b"rtdb.held-answer\x04";
        assert!(is_recorded_body(body) && recorded_erasure(body).is_err());
        assert!(readable_evidence(Uuid::nil(), 7, body).is_none());
    }
}
