#[path = "adoption_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adoption_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adoption_w35_step;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_erase_ledger::retirement::{self, RetirementWindows};
use rtdb_tx::transact::{BindingRetirement, GuardedWrite};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_typed_model::{
    erase::binding::{AdoptionBirth, AdoptionEvidence, BindingRef, DescendantBindingProbe, ProbeBatchError, check_probe_batch},
    submit::{Evidence, Mutation, Refusal},
};
use rtdb_typed_engine::erase::binding::DescendantBindingReader;
use rtdb_lineage::lineage;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, OutcomeEffect, Result}, timestamp::Timestamp};

use super::ErasureView;

pub(in crate::pipeline) enum ProbeProgress { Return, Retry }

pub(in crate::pipeline) struct ProbeRound {
    reader: Option<Arc<dyn DescendantBindingReader>>,
    probes: BTreeMap<BindingRef, DescendantBindingProbe>,
}

impl ProbeRound {
    pub(in crate::pipeline) fn new(reader: Option<Arc<dyn DescendantBindingReader>>) -> Self {
        Self { reader, probes: BTreeMap::new() }
    }

    pub(in crate::pipeline) fn is_empty(&self) -> bool {
        adoption_step::empty_evidence(self.probes.len())
    }

    pub(in crate::pipeline) fn evidence(&self) -> AdoptionEvidence {
        AdoptionEvidence { probes: self.probes.clone(), ..Default::default() }
    }

    /// Reads after the ordered attempt releases its seat so a member can settle independently.
    pub(in crate::pipeline) async fn after_refusal(&mut self, receipt: &Receipt) -> Result<ProbeProgress> {
        let Some(Evidence::Unrecorded(Refusal::DescendantBindingUnread { bindings, .. })) = &receipt.adapter else {
            return Ok(ProbeProgress::Return);
        };
        let reader = self.reader.as_ref().ok_or(rtdb_domain::scope::ProtectedRowUnreadable)?;
        let descendant = bindings.first().and_then(|binding| binding.intent.descendant())
            .filter(|&member| bindings.iter().all(|binding| binding.intent.descendant() == Some(member)))
            .ok_or_else(|| Anomaly::from_code(crate::errors::INCOMPLETE, "The decision requested an invalid descendant probe"))?;
        let results = reader.probe(descendant, bindings).await.map_err(|error| match error.kind.effect() {
            OutcomeEffect::NotApplied => error,
            OutcomeEffect::MayHaveApplied => Anomaly::from_code(
                crate::errors::INCOMPLETE, "The descendant probe failed before proving every requested binding",
            ),
        })?;
        check_probe_batch(bindings, &results).map_err(|error| match error {
            ProbeBatchError::Incomplete => Anomaly::from_code(
                crate::errors::INCOMPLETE, "A descendant probe did not prove every requested binding",
            ),
            ProbeBatchError::Freezing => Anomaly::from_code(
                rtdb_fold_persisted::errors::UNIT_ERASING, "The descendant binding is freezing",
            ),
        })?;
        self.probes.extend(bindings.iter().cloned().zip(results));
        Ok(ProbeProgress::Retry)
    }
}

impl ErasureView<'_> {
    /// Reads the retirement heads after obtaining this attempt's family mask.
    pub(super) fn admit_unit_bindings(&self, request: GuardedWrite)
        -> impl std::future::Future<Output = Result<GuardedWrite>> + Send
    {
        let descendants = bound_descendants(&request);
        async move {
            let Some(descendants) = descendants else { return Ok(request); };
            let (retirement, mut adoption) = self.binding_frontiers().await?;
            let request = request.with_binding_retirement(retirement);
            if descendants.is_empty() { return Ok(request); }
            keep_probes(&mut adoption, &request);
            let options = &self.database.options;
            let (store, database) = (options.domain_objects.as_ref(), DatabaseId::from_uuid(options.database));
            let issuers: Vec<_> = adoption.frontiers.keys().copied().collect();
            for descendant in descendants {
                match adoption_birth(store, database, descendant, &issuers).await {
                    Ok(Some(birth)) => { adoption.births.insert(descendant, birth); }
                    Ok(None) => {}
                    Err(_) => { adoption.unavailable_births.insert(descendant); }
                }
            }
            Ok(request.with_binding_adoption(Arc::new(adoption)))
        }
    }

    /// What the issuers of this database's chain have retired, and how far the frontier of each reaches.
    async fn binding_frontiers(&self) -> Result<(Option<BindingRetirement>, AdoptionEvidence)> {
        let options = &self.database.options;
        let store = options.domain_objects.as_ref();
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let mut windows = options.reclaim.erase_retirement_windows().map(RetirementWindows::from_config);
        let mut retired_through = None;
        let mut adoption = AdoptionEvidence::default();
        for issuer in self.database.chain_of(descent).await? {
            if let Some(frontier) = retirement::admission_frontier(store, &options.domain, issuer).await? {
                windows = Some(windows.map_or(frontier.windows, |current| current.join(frontier.windows)));
                retired_through = adoption_w35_step::later_retirement(retired_through, frontier.retired_through.map(|at| at.0));
                adoption.frontiers.insert(DatabaseId::from_uuid(issuer), Version(frontier.record.through));
            }
        }
        let retired_through = retired_through.map(Timestamp);
        Ok((windows.map(|windows| BindingRetirement { windows, retired_through }), adoption))
    }
}

/// The descendants that the bindings of `request` name, or `None` where it binds nothing.
fn bound_descendants(request: &GuardedWrite) -> Option<BTreeSet<DatabaseId>> {
    let (_, submit) = request.adapter_submit()?;
    let mut descendants = None::<BTreeSet<DatabaseId>>;
    for operation in submit.all_ops() {
        if adoption_w35_step::is_binding(matches!(operation, Mutation::PutBound { .. }), !operation.binding_refs().is_empty()) {
            descendants.get_or_insert_with(BTreeSet::new)
                .extend(operation.binding_refs().iter().filter_map(|binding| binding.intent.descendant()));
        }
    }
    descendants
}

/// Takes over the answers that an earlier attempt of `request` already has.
fn keep_probes(adoption: &mut AdoptionEvidence, request: &GuardedWrite) {
    if let Some(previous) = request.binding_adoption() {
        adoption.probes.clone_from(&previous.probes);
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
    let basis = issuer_basis(store, &path, issuers).await?;
    Ok(Some(AdoptionBirth { through, t_birth_hi: parent.t_birth_hi, basis }))
}

/// How much of the history of each issuer lies on `path`. An issuer beside the path counts up to the latest cut that both share.
async fn issuer_basis(
    store: &UnitStore, path: &BTreeMap<DatabaseId, Version>, issuers: &[DatabaseId],
) -> Result<BTreeMap<DatabaseId, Version>> {
    let mut basis = BTreeMap::new();
    for &issuer in issuers {
        let mark = match path.get(&issuer) {
            Some(&mark) => Some(mark),
            None => shared_cut(store, path, issuer).await?,
        };
        if let Some(mark) = mark { basis.insert(issuer, mark); }
    }
    Ok(basis)
}

async fn shared_cut(store: &UnitStore, path: &BTreeMap<DatabaseId, Version>, issuer: DatabaseId) -> Result<Option<Version>> {
    let source = source_path(store, issuer, Version(u64::MAX), None).await?.ok_or_else(|| {
        Anomaly::from_code(crate::errors::FORK_PARENT, "The lineage of a binding's issuer has no path")
    })?;
    Ok(source.iter()
        .filter_map(|(ancestor, cut)| path.get(ancestor).map(|bound| adoption_step::project_cut(bound.0, cut.0)))
        .fold(None, adoption_w35_step::later_cut).map(Version))
}

/// Projects a cut through the manifest's inherited prefixes.
/// A required ancestor must be reached through live indexed child links.
async fn source_path(
    store: &UnitStore, database: DatabaseId, through: Version, required: Option<DatabaseId>,
) -> Result<Option<BTreeMap<DatabaseId, Version>>> {
    let mut path = BTreeMap::from([(database, through)]);
    let mut pending = adoption_step::start_path(
        required.map(|id| id.uuid().as_u128()), database.uuid().as_u128(),
    );
    let mut ancestry = lineage::Ancestry::of(store, database.uuid());
    while let Some(inherited) = ancestry.parent().await? {
        let child = if adoption_step::needs_child(pending) {
            Some(lineage::has_child(store, inherited.birth.database, inherited.child).await?)
        } else {
            None
        };
        let parent = inherited.birth.database;
        let Some((remaining, cut)) = adoption_step::parent_step(
            pending, child, parent.as_u128(), through.0, inherited.through,
        ) else { return Ok(None); };
        path.insert(DatabaseId::from_uuid(parent), Version(cut));
        pending = remaining;
    }
    Ok(adoption_step::finish_path(pending, path))
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_tx_contract::transaction_api::settlement::Outcome;
    use rtdb_typed_model::erase::binding::{BindingIntent, BoundUnit};
    use rtdb_reclaim_ledger::collection::DisposalEnd;
    use rtdb_value::{coord::Cut, error::{Kind, UnavailableKind, UnsupportedKind}, timestamp::Timestamp};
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
                unit: BoundUnit::new_dated(1, 0, [2; 10]).unwrap(),
                descendant: DatabaseId([3; 16]),
            },
        }
    }

    fn unread(bindings: Vec<BindingRef>) -> Receipt {
        Receipt {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([0xad; 16]).unwrap(),
            basis: Cut::new([4; 16], 1),
            system_time: Timestamp(10),
            outcome: Outcome::Then,
            replayed: false,
            erasure: None,
            adapter: Some(Evidence::Unrecorded(Refusal::DescendantBindingUnread {
                bindings,

            })),
            reservation_guard: None,
            admission: None,
            decision: None,
            cancelled_deadlines: Vec::new(),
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
        assert!(refused.has_detail(public::PROTECTED_ROW_UNREADABLE));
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
        let wrong_unit = Live { unit: BoundUnit::new_dated(1, 0, [9; 10]).unwrap(), issued: Version(2), basis: BTreeMap::new() };
        assert_eq!(refused_probe(Ok(vec![NotLive, wrong_unit])).await.code, crate::errors::INCOMPLETE);
    }

    #[tokio::test]
    async fn adoption_birth_projects_forks_and_losses_and_rejects_a_disposing_descendant() {
        let store = crate::test_support::Cell::new().units();
        let [parent, fork, successor, unrelated] = [1, 2, 3, 4].map(Uuid::from_u128);
        let birth = lineage::Birth::Fork { at: 7, as_of: None };
        rtdb_lineage::birth_records::write_birth(&store, parent, parent).await.unwrap();
        lineage::record_child(&store, parent, fork, birth, Some(Timestamp(10)), lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(&store, fork, successor, 9, Some(Timestamp(20)), lineage::BornOn::default()).await.unwrap();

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
