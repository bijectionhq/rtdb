//! Storage projection for the reclamation kernel's disposal decision.

use super::{Reclamation, coverage::StoredGenerations, lineage};
use rtdb_blob::key::ObjectKey;
use rtdb_fold_persisted::catalog::{database_id, page_directory};
use rtdb_log::{ended::{EndKind, LogEnded}, lost_end::LostEnd};
use rtdb_reclaim::{
    CheckedEnding, DisposalAdmission, DisposalEvidence, DisposalObservation, DisposalRead,
    DisposalVerdict, LineageEvidence, RecordedEnding, UnreadEvidence, Witness, disposal_verdict,
};
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::DisposalEnd};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[derive(Clone, Copy)]
pub(in crate::passes) enum Ending {
    Terminal(LogEnded),
    Loss { lost: LostEnd, successor_ended: Option<LogEnded> },
    Recorded,
}

struct Reader<'a, 'storage> {
    reclamation: &'a Reclamation<'storage>,
    ending: Ending,
}

pub(in crate::passes) async fn verdict(
    reclamation: &Reclamation<'_>, database: Uuid, ending: Ending,
) -> Result<DisposalVerdict> {
    let reader = Reader { reclamation, ending };
    Ok(disposal_verdict(&DisposalEvidence::read(database, &reader).await?))
}

fn recorded(end: DisposalEnd) -> RecordedEnding {
    match end {
        DisposalEnd::Dropped { end } => RecordedEnding::Terminal { end },
        DisposalEnd::UnsealedFork { end } => RecordedEnding::UnsealedFork { end },
        DisposalEnd::Unborn => RecordedEnding::Unborn,
        DisposalEnd::DeclaredLoss => RecordedEnding::DeclaredLoss,
    }
}

fn terminal(ended: LogEnded, manifest: &lineage::Lineage) -> Result<CheckedEnding> {
    let db = ended.db();
    let end = ended.end().0;
    match ended.kind() {
        EndKind::Dropped => Ok(CheckedEnding::dropped(db, end, ended.retain_until())),
        EndKind::Unborn => Ok(CheckedEnding::unborn(db)),
        EndKind::UnsealedFork => manifest.born_of
            .filter(|parent| matches!(parent.birth, lineage::Birth::Fork { .. } | lineage::Birth::BitemporalFork { .. }))
            .and_then(|parent| CheckedEnding::unsealed_fork(db, end, parent.source_through))
            .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::NOT_ENDED,
                "UnsealedFork end must match the cut recorded by its fork birth")),
    }
}

impl DisposalRead for Reader<'_, '_> {
    async fn observe_disposal(&self, database: Uuid) -> Result<DisposalObservation> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let tombstones = records.tombstones(database).await?;
        let retirement = records.final_retirement(database).await?;
        if let Ending::Terminal(ended) = self.ending {
            let expected = match ended.kind() {
                EndKind::Dropped => DisposalEnd::Dropped { end: ended.end().0 },
                EndKind::UnsealedFork => DisposalEnd::UnsealedFork { end: ended.end().0 },
                EndKind::Unborn => DisposalEnd::Unborn,
            };
            if ended.db() != database || retirement.as_ref().is_some_and(|r| r.ending != expected)
                || tombstones.iter().any(|t| t.ending() != expected)
            {
                return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST,
                    "The stored disposal admission differs from the selected ending"));
            }
        }
        // A writer announces itself before checking these storage fences. After a fence,
        // scan for the earlier attempts before sampling anything their last transfer can
        // change. An empty inventory sampled before a successful payment could be stale.
        let has_fork_staging_writers = self.reclamation.fork_uploads_in_flight(database).await?;
        let manifest = lineage::lineage(store, database).await?;
        let admission = if let Some(tombstone) = tombstones.first() {
            if tombstones.iter().any(|other| other.ending() != tombstone.ending() || other.parent() != tombstone.parent())
                || retirement.as_ref().is_some_and(|record| record.ending != tombstone.ending())
            {
                return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST,
                    "The stored disposal admission records disagree"));
            }
            DisposalAdmission::Tombstoned(recorded(tombstone.ending()))
        } else if let Some(retirement) = retirement {
            DisposalAdmission::Retired(recorded(retirement.ending))
        } else {
            let checked = match self.ending {
                Ending::Terminal(ended) if ended.db() == database => terminal(ended, &manifest)?,
                Ending::Loss { lost, .. } if lost.db() == database => {
                    CheckedEnding::lost(database, lost.end(), Some(lost.successor()))
                        .ok_or_else(|| Anomaly::from_code(crate::errors::LOST_ENDING, "LostEnd must name a successor"))?
                }
                _ => return Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database has no checked disposal ending")),
            };
            DisposalAdmission::Pending(checked)
        };
        let generations = StoredGenerations::read(store, storage.domain_name(), database).await?;
        let coverage = match (&admission, self.ending) {
            (DisposalAdmission::Pending(_), Ending::Loss { lost, .. }) =>
                generations.through_loss(lost.durable(), lost.end()),
            (DisposalAdmission::Pending(ending), Ending::Terminal(ended)) => match ended.certified_from() {
                Some(first) => generations.through_held_end(first.0, ending.end_position()),
                None => generations.through_end(ending.end_position()),
            },
            (DisposalAdmission::Pending(_), Ending::Recorded) => return Err(Anomaly::from_code(
                crate::errors::NOT_DISPOSED, "The database has no recorded ending",
            )),
            (DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned(_), _) => generations.stored(),
        };
        let successor_rooted_or_ended = match self.ending {
            Ending::Loss { lost, successor_ended } => {
                successor_ended.is_some_and(|ended| ended.db() == lost.successor())
                    || records.has_published_root(lost.successor()).await?
                    || records.disposal_admitted(lost.successor()).await?
            }
            Ending::Terminal(_) | Ending::Recorded => false,
        };
        let (lineage_destroyed, witness) = match &admission {
            DisposalAdmission::Pending(ending)
                if matches!(ending.kind(), rtdb_reclaim::EndingKind::Dropped { retain_until: Some(_) }) => {
                let destroyed = storage.families().database_destroyed(database).await?;
                let witness = if destroyed { None } else {
                    self.reclamation.time.witness_scope().await.ok()
                        .map(|now| Witness { lower: now.lower(), upper: now.upper() })
                };
                (destroyed, witness)
            }
            _ => (false, None),
        };
        let inventory_empty = inventory(store, storage.domain_name(), database).await?.is_empty();
        Ok(DisposalObservation {
            admission,
            witness,
            lineage_destroyed,
            successor_rooted_or_ended,
            coverage,
            has_root_objects: generations.newest_root().is_some(),
            has_root_register: records.read_root_register(database).await?.is_some(),
            has_fork_staging_writers,
            lineage: LineageEvidence {
                parent: manifest.parent(),
                has_live_children: manifest.has_live_children(),
                has_open_edges: !manifest.edges.is_empty(),
                has_pending_child_edit: manifest.has_pending_child_edit(),
            },
            inventory_empty,
            // Read by the wiring that follows. Until then an uncovered range keeps the database, as before.
            issued_instance: false,
            unread: UnreadEvidence::unknown(),
        })
    }
}

/// Only the sweep needs the names and their classes. A verdict cannot reuse them for deletion.
pub(super) struct DisposalInventory {
    pub(super) objects_and_claims: Vec<ObjectKey>,
    pub(super) progress: Vec<ObjectKey>,
    pub(super) ledger: Vec<ObjectKey>,
}

impl DisposalInventory {
    fn is_empty(&self) -> bool {
        self.objects_and_claims.is_empty() && self.progress.is_empty() && self.ledger.is_empty()
    }
}

/// Exactly the owned prefixes the disposal sweep is responsible for.
pub(super) async fn inventory(store: &UnitStore, domain: &str, database: Uuid) -> Result<DisposalInventory> {
    let mut objects = vec![
        page_directory(database_id(database))?.to_string(),
        format!("~rtdb-v1/{}", database.simple()),
        format!("db/{database}"),
        rtdb_reclaim_ledger::receipt_seals::prefix(domain, database),
        rtdb_reclaim_ledger::held_answers::HeldAnswers::prefix(database),
    ];
    objects.extend(CollectionRecords::sweep_prefixes(database));
    let progress = crate::progress::EraseProgressRecords::disposal_prefixes(domain, database);
    let ledger = [crate::passes::erasure::patch_prefix(domain, database)];
    Ok(DisposalInventory {
        objects_and_claims: list(store, objects).await?,
        progress: list(store, progress).await?,
        ledger: list(store, ledger).await?,
    })
}

async fn list(store: &UnitStore, prefixes: impl IntoIterator<Item = String>) -> Result<Vec<ObjectKey>> {
    let mut keys = std::collections::BTreeSet::new();
    for prefix in prefixes {
        let directory = ObjectKey::new(prefix)?;
        keys.extend(store.unsettled_admissions(&directory).await?);
        keys.extend(store.list(Some(&directory)).await?.into_iter().map(|object| object.key));
    }
    Ok(keys.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use logkeeper_contract::{EndCause, Head, Lsn, RootBasis};

    #[test]
    fn each_residual_class_independently_blocks_a_grant() {
        let key = ObjectKey::new("debt/one").unwrap();
        let mut names = DisposalInventory { objects_and_claims: vec![key], progress: vec![], ledger: vec![] };
        assert!(!names.is_empty());
        names.progress.append(&mut names.objects_and_claims);
        assert!(!names.is_empty());
        names.ledger.append(&mut names.progress);
        assert!(!names.is_empty());
        names.ledger.clear();
        assert!(names.is_empty());
    }

    #[tokio::test]
    async fn absent_root_still_owes_its_registered_name() {
        let store = rtdb_unit_store::memory::units();
        let db = Uuid::from_u128(9);
        let root = ObjectKey::new(format!("db/{db}/roots/1")).unwrap();
        let sibling = ObjectKey::new(format!("db/{db}/roots/2")).unwrap();
        assert!(inventory(&store, "domain", db).await.unwrap().is_empty());
        store.admit_object(&root).await.unwrap();
        store.admit_object(&sibling).await.unwrap();
        assert!(!inventory(&store, "domain", db).await.unwrap().is_empty());
        let prefix = format!("db/{db}");
        assert!(store.list(Some(&ObjectKey::new(&prefix).unwrap())).await.unwrap().is_empty());
        assert_eq!(list(&store, [prefix]).await.unwrap(), [root, sibling]);
        assert!(list(&store, [format!("db/{}", Uuid::nil())]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn unsealed_fork_ending_uses_the_lineage_cut() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        let fork = Uuid::from_u128(2);
        let head = Head::End {
            end: Lsn(8), root: None, chain: [0; 32], basis: RootBasis::Empty,
            cause: EndCause::Terminal { last: None, held: None, memo: Bytes::new() }, last_masking: Lsn(0),
        };
        let ended = LogEnded::unsealed_fork(fork, &head, Lsn(8)).unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_err());
        lineage::record_child(&store, parent, fork, lineage::Birth::Fork { at: 7, as_of: None }, None)
            .await.unwrap();
        assert!(terminal(ended, &lineage::lineage(&store, fork).await.unwrap()).is_err());
    }
}
