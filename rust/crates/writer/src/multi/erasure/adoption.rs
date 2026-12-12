use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_fold_persisted::ledger::retirement::{self, RetirementWindows};
use rtdb_tx::transact::{GuardedWrite, Receipt};
use rtdb_typed::{erase::binding::{AdoptionBirth, AdoptionEvidence, BindingRef, DescendantBindingProbe}, submit::{Evidence, Mutation, Refusal}};
use rtdb_unit_store::{crypt::lineage, reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, OutcomeEffect, Result}};

use super::ErasureView;

/// One submitted request's authenticated member-read scope.
#[async_trait::async_trait]
pub trait DescendantBindingReader: Send + Sync {
    async fn probe(&self, descendant: DatabaseId, bindings: &[BindingRef]) -> Result<Vec<DescendantBindingProbe>>;
}

pub(in crate::multi) enum ProbeProgress { Return, Retry }

pub(in crate::multi) struct ProbeRound {
    reader: Option<Arc<dyn DescendantBindingReader>>,
    probes: BTreeMap<BindingRef, DescendantBindingProbe>,
}

impl ProbeRound {
    pub(in crate::multi) fn new(reader: Option<Arc<dyn DescendantBindingReader>>) -> Self {
        Self { reader, probes: BTreeMap::new() }
    }

    pub(in crate::multi) fn evidence(&self) -> AdoptionEvidence {
        AdoptionEvidence { probes: self.probes.clone(), ..Default::default() }
    }

    /// Reads after the ordered attempt releases its seat so a member can settle independently.
    pub(in crate::multi) async fn after_refusal(&mut self, receipt: &Receipt) -> Result<ProbeProgress> {
        let Some(Evidence::Unrecorded(Refusal::DescendantBindingUnread { bindings, .. })) = &receipt.adapter else {
            return Ok(ProbeProgress::Return);
        };
        let reader = self.reader.as_ref().ok_or(rtdb_value::labels::ProtectedRowUnreadable)?;
        let descendant = bindings.first().and_then(|binding| binding.intent.descendant())
            .filter(|&member| bindings.iter().all(|binding| binding.intent.descendant() == Some(member)))
            .ok_or_else(|| Anomaly::from_code(crate::errors::INCOMPLETE, "The decision requested an invalid descendant probe"))?;
        let results = reader.probe(descendant, bindings).await.map_err(|error| match error.kind.effect() {
            OutcomeEffect::NotApplied => error,
            OutcomeEffect::MayHaveApplied => Anomaly::from_code(
                crate::errors::INCOMPLETE, "The descendant probe failed before proving every requested binding",
            ),
        })?;
        if results.len() != bindings.len() {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE, "A descendant probe did not answer every requested binding"));
        }
        for (binding, result) in bindings.iter().zip(&results) {
            match result {
                DescendantBindingProbe::Live { unit, .. } if *unit == binding.intent.unit() => {}
                DescendantBindingProbe::NotLive => {}
                DescendantBindingProbe::Live { .. } => return Err(Anomaly::from_code(
                    crate::errors::INCOMPLETE, "A descendant probe answered for another unit",
                )),
                DescendantBindingProbe::Freezing => return Err(Anomaly::from_code(
                    rtdb_fold_persisted::errors::UNIT_ERASING, "The descendant binding is freezing",
                )),
            }
        }
        self.probes.extend(bindings.iter().cloned().zip(results));
        Ok(ProbeProgress::Retry)
    }
}

impl ErasureView<'_> {
    /// Reads the retirement heads after obtaining this attempt's family mask.
    pub(super) fn admit_unit_bindings(&self, request: GuardedWrite)
        -> impl std::future::Future<Output = Result<GuardedWrite>> + Send
    {
        let descendants = request.adapter_submit().and_then(|(_, submit)| {
            let mut descendants = None::<BTreeSet<DatabaseId>>;
            for operation in submit.all_ops() {
                if let Mutation::PutBound { bindings, .. } = operation {
                    descendants.get_or_insert_with(BTreeSet::new)
                        .extend(bindings.iter().filter_map(|binding| binding.intent.descendant()));
                }
            }
            descendants
        });
        async move {
            let Some(descendants) = descendants else { return Ok(request); };
            let options = &self.database.options;
            let database = DatabaseId::from_uuid(options.database);
            let store = options.domain_objects.as_ref();
            let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
                .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
            let mut windows = options.reclaim.erase_retirement_windows().map(RetirementWindows::from_config);
            let mut adoption = AdoptionEvidence::default();
            for issuer in self.database.chain_of(ancestors).await? {
                if let Some((frontier, durable)) = retirement::frontier_with_windows(store, &options.domain, issuer).await? {
                    windows = Some(windows.map_or(durable, |current| current.join(durable)));
                    adoption.frontiers.insert(DatabaseId::from_uuid(issuer), Version(frontier.through));
                }
            }
            let request = request.with_binding_retirement(windows);
            if descendants.is_empty() { return Ok(request); }
            if let Some(previous) = request.binding_adoption() {
                adoption.probes.clone_from(&previous.probes);
            }
            let issuers: Vec<_> = adoption.frontiers.keys().copied().collect();
            for descendant in descendants {
                match adoption_birth(store, database, descendant, &issuers).await {
                    Ok(Some(birth)) => { adoption.births.insert(descendant, birth); }
                    Ok(None) => {}
                    Err(_) => { adoption.unavailable_births.insert(descendant); }
                }
            }
            Ok(request.with_binding_adoption(adoption))
        }
    }
}

async fn adoption_birth(
    store: &UnitStore, database: DatabaseId, descendant: DatabaseId,
    issuers: &[DatabaseId],
) -> Result<Option<AdoptionBirth>> {
    if descendant == database { return Ok(None); }
    let Some(parent) = lineage::lineage(store, descendant.uuid()).await?.born_of else { return Ok(None); };
    let through = Version(parent.source_through);
    let path = source_path(store, descendant, through, Some(database)).await?;
    let Some(path) = path else { return Ok(None); };
    let disposition = CollectionRecords::new(store);
    if disposition.is_disposed(descendant.uuid()).await? || disposition.disposal_settled(descendant.uuid()).await?.is_some() {
        return Ok(None);
    }
    let mut basis = BTreeMap::new();
    for &issuer in issuers {
        let mark = match path.get(&issuer) {
            Some(&mark) => Some(mark),
            None => {
                let source = source_path(store, issuer, Version(u64::MAX), None).await?.expect("a path without a required ancestor");
                source.iter().filter_map(|(ancestor, cut)| path.get(ancestor).map(|bound| (*cut).min(*bound))).max()
            }
        };
        if let Some(mark) = mark { basis.insert(issuer, mark); }
    }
    Ok(Some(AdoptionBirth { through, t_birth_hi: parent.t_birth_hi, basis }))
}

/// Projects a cut through the manifest's inherited prefixes.
/// A required ancestor must be reached through live indexed child links.
async fn source_path(
    store: &UnitStore, mut database: DatabaseId, mut through: Version, required: Option<DatabaseId>,
) -> Result<Option<BTreeMap<DatabaseId, Version>>> {
    let mut path = BTreeMap::new();
    let mut linked = required.is_none();
    loop {
        if path.insert(database, through).is_some() {
            return Err(Anomaly::from_code(rtdb_unit_store::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
        }
        linked |= required == Some(database);
        let Some(parent) = lineage::lineage(store, database.uuid()).await?.born_of else {
            return Ok(linked.then_some(path));
        };
        if !linked && !lineage::has_child(store, parent.database, database.uuid()).await? {
            return Ok(None);
        }
        through = through.min(Version(parent.source_through));
        database = DatabaseId::from_uuid(parent.database);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_typed::{erase::binding::{BindingIntent, BoundUnit}, submit::Branch};
    use rtdb_unit_store::reclaim_ledger::DisposalEnd;
    use rtdb_value::{coord::Cut, error::{ForbiddenKind, Kind, UnavailableKind, UnsupportedKind}, timestamp::Timestamp};
    use uuid::Uuid;

    use super::*;

    struct Probe {
        reply: Result<Vec<DescendantBindingProbe>>,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl DescendantBindingReader for Probe {
        async fn probe(&self, _: DatabaseId, _: &[BindingRef]) -> Result<Vec<DescendantBindingProbe>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.reply.clone()
        }
    }

    fn binding(subject: u8) -> BindingRef {
        BindingRef {
            place: b"customers".to_vec(),
            subject: [subject; 32],
            intent: BindingIntent::Adopt {
                unit: BoundUnit::new(1, [2; 16]),
                descendant: DatabaseId([3; 16]),
            },
        }
    }

    fn unread(bindings: Vec<BindingRef>) -> Receipt {
        Receipt {
            key: b"adopt".to_vec(),
            basis: Cut::new([4; 16], 1),
            system_time: Timestamp(10),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: Some(Evidence::Unrecorded(Refusal::DescendantBindingUnread {
                bindings,
                branch: Branch::Primary,
            })),
            reservation_guard: None,
            xact_opening: None,
            cancelled_deadlines: Vec::new(),
            not_after: None,
        }
    }

    async fn refused_probe(reply: Result<Vec<DescendantBindingProbe>>) -> Anomaly {
        let reader = Arc::new(Probe { reply, calls: AtomicUsize::new(0) });
        let mut round = ProbeRound::new(Some(reader.clone()));
        let receipt = unread(vec![binding(1), binding(2)]);
        let refused = round.after_refusal(&receipt).await.err().expect("ADOPT must refuse");
        assert_eq!(reader.calls.load(Ordering::SeqCst), 1);
        assert!(round.evidence().probes.is_empty());
        refused
    }

    #[tokio::test]
    async fn adopt_refuses_an_unsupported_placed_probe_without_recording_evidence() {
        let kind = Kind::Unsupported(UnsupportedKind::Unsupported);
        assert!(refused_probe(Err(Anomaly::from_code(kind.code(), "The member has no POINT receiver"))).await.is(&kind));
    }

    #[tokio::test]
    async fn adopt_refuses_a_missing_descendant_probe_reader_without_recording_evidence() {
        let mut round = ProbeRound::new(None);
        let refused = round.after_refusal(&unread(vec![binding(1)])).await.err().expect("ADOPT must refuse");
        assert!(refused.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)));
        assert!(round.evidence().probes.is_empty());
    }

    #[tokio::test]
    async fn adopt_refuses_a_descendant_probe_transport_error_without_retrying() {
        let kind = Kind::Unavailable(UnavailableKind::PeerIo);
        let refusal = refused_probe(Err(Anomaly::from_code(kind.code(), "The member connection failed"))).await;
        assert_eq!(refusal.code, crate::errors::INCOMPLETE);
        assert_eq!(refusal.kind.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn adopt_refuses_partial_or_freezing_probe_results_without_recording_evidence() {
        use DescendantBindingProbe::{Freezing, Live, NotLive};

        assert_eq!(refused_probe(Ok(vec![NotLive])).await.code, crate::errors::INCOMPLETE);
        assert_eq!(refused_probe(Ok(vec![NotLive, Freezing])).await.code, rtdb_fold_persisted::errors::UNIT_ERASING);
        let wrong_unit = Live { unit: BoundUnit::new(1, [9; 16]), issued: Version(2), basis: BTreeMap::new() };
        assert_eq!(refused_probe(Ok(vec![NotLive, wrong_unit])).await.code, crate::errors::INCOMPLETE);
    }

    #[tokio::test]
    async fn adoption_birth_projects_forks_and_losses_and_rejects_a_disposing_descendant() {
        let store = crate::test_support::Cell::new().units();
        let [parent, fork, successor, unrelated] = [1, 2, 3, 4].map(Uuid::from_u128);
        let birth = lineage::Birth::Fork { at: 7, as_of: None };
        lineage::record_child(&store, parent, fork, birth, Some(Timestamp(10))).await.unwrap();
        lineage::record_loss(&store, fork, successor, 9, Some(Timestamp(20))).await.unwrap();

        let [parent_id, fork_id, successor_id, unrelated_id] = [parent, fork, successor, unrelated].map(DatabaseId::from_uuid);
        let witnessed = adoption_birth(&store, parent_id, successor_id, &[parent_id, fork_id, unrelated_id])
            .await.unwrap().unwrap();
        assert_eq!(witnessed.through, Version(9));
        assert_eq!(witnessed.t_birth_hi, Some(Timestamp(20)));
        assert_eq!(witnessed.basis, BTreeMap::from([(parent_id, Version(7)), (fork_id, Version(9))]));
        assert!(adoption_birth(&store, parent_id, unrelated_id, &[]).await.unwrap().is_none());

        CollectionRecords::new(&store).write_tombstone(successor, Some(fork), DisposalEnd::Dropped { end: 15 }).await.unwrap();
        assert!(lineage::has_child(&store, fork, successor).await.unwrap());
        assert!(adoption_birth(&store, parent_id, successor_id, &[]).await.unwrap().is_none());
    }
}
