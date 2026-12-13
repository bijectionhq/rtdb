//! The single exhaustive dispatch over the closed [`crate::request::Request`] enum.
//!
//! Each arm dispatches to a pure decider beside the state it decides over:
//! - `Write` in `rtdb-tx`
//! - `Publication` in `rtdb-fold-persisted` (passed only `PublicationView`)

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    live::StagedWrite,
    persisted::{ReadKey, ReadSet},
};
use rtdb_keys::claims::ClaimVerifier;
use rtdb_value::{
    coord::{Cut as Basis, Version},
    error::{Anomaly, Result},
    labels::DecisionVisibility,
    timestamp::Timestamp,
};

use crate::{
    request::{PublicationDecision, PublicationView, Request},
    transact::{
        ADAPTER_RECEIPT_RETENTION, Frame, HeadState, PreparedAppend, Receipt, Resolved,
        WriteAuthority,
        db_writer,
        decide::{Decision as TxDecision, decide_request},
        frame::order_error,
        state::{self, Input, View},
    },
};

/// Context required when dispatching [`Request::Write`].
#[derive(Clone, Copy)]
pub struct WriteContext<'a> {
    pub features: &'a [&'a str],
    pub claims: &'a dyn ClaimVerifier,
    pub authority: Option<WriteAuthority<'a>>,
    pub visibility: Option<&'a DecisionVisibility>,
    pub adapter_receipt_retention: Duration,
    /// `domainStorage.legalErasureBound`: the bound an erase's receipt stamps its legal deadline with, and its ledger entry holds
    /// from then on (SHARD-v2 §5.1 K11). The tx never reads ambient configuration: the writer passes it here, from the state it
    /// decides over ([`crate::transact::TransactState::legal_erasure_bound`]).
    pub legal_erasure_bound: Duration,
    /// Locates a typed row's place name under its table: the one placer ([`crate::typed::placer::declared_place`]) by
    /// default (SHARD-v2 R33).
    pub typed_places: crate::typed::placer::TypedPlaces,
    /// The shard deciding a single shard's write, which writes no row another shard holds (SHARD-v2 R59: an escrowed bound's parent or
    /// another owner's block); `None` for a database with one writer and for a cross-shard transaction, whose shares split by owner.
    pub single_shard: Option<rtdb_format::log_record::shard::ShardId>,
    counter_epoch: Option<rtdb_value::coord::WriterEpoch>,
    binding_xact: Option<BindingXact<'a>>,
    answer_replays: Option<&'a crate::transact::answer_replay::AnswerReplays>,
    committed_fence_head: Option<&'a rtdb_fold_persisted::history::DbHead>,
}

/// The coordinator and the participants named by the grant before any path W observation.
#[derive(Clone, Copy)]
pub(crate) struct BindingXact<'a> {
    pub(crate) coordinator: rtdb_format::log_record::shard::ShardId,
    pub(crate) participants: &'a BTreeSet<rtdb_format::log_record::shard::ShardId>,
}

impl<'a> WriteContext<'a> {
    pub fn new(
        features: &'a [&'a str],
        claims: &'a dyn ClaimVerifier,
        authority: Option<WriteAuthority<'a>>,
    ) -> Self {
        Self {
            features,
            claims,
            authority,
            visibility: None,
            adapter_receipt_retention: ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            typed_places: crate::typed::placer::declared_place,
            single_shard: None,
            binding_xact: None,
            counter_epoch: None,
            answer_replays: None,
            committed_fence_head: None,
        }
    }

    pub fn with_visibility(mut self, visibility: Option<&'a DecisionVisibility>) -> Self {
        self.visibility = visibility;
        self
    }

    pub fn with_answer_replays(mut self, replays: &'a crate::transact::answer_replay::AnswerReplays) -> Self {
        self.answer_replays = Some(replays);
        self
    }

    /// This context, deciding a single shard's write at `shard` (SHARD-v2 R59): a decision that moves a bound row another shard holds is
    /// refused [`crate::errors::BOUND_ELSEWHERE`], before anything is staged, for the writer to re-plan as an `Xact`.
    pub fn with_single_shard(mut self, shard: rtdb_format::log_record::shard::ShardId) -> Self {
        self.single_shard = Some(shard);
        self
    }

    pub fn with_counter_epoch(mut self, epoch: rtdb_value::coord::WriterEpoch) -> Self {
        self.counter_epoch = Some(epoch);
        self
    }

    pub fn with_binding_xact(
        mut self, coordinator: rtdb_format::log_record::shard::ShardId,
        participants: &'a BTreeSet<rtdb_format::log_record::shard::ShardId>,
    ) -> Self {
        self.binding_xact = Some(BindingXact { coordinator, participants });
        self
    }

    /// This context, with the typed places `places` locates a place name at, as a hold's source place is checked (SHARD-v2 R33).
    pub fn with_typed_places(mut self, places: crate::typed::placer::TypedPlaces) -> Self {
        self.typed_places = places;
        self
    }
}

/// Inputs supplied to [`dispatch`] alongside the prefetched state view.
#[derive(Clone, Copy)]
pub struct DecisionContext<'a> {
    pub frame: Frame,
    pub now: Timestamp,
    pub write: WriteContext<'a>,
    pub compaction_horizon: Timestamp,
    pub scoped_attempt: Option<rtdb_format::log_record::shard::FreezeAttempt>,
}

impl<'a> DecisionContext<'a> {
    pub fn with_committed_fence_head<'b>(self, head: &'b rtdb_fold_persisted::history::DbHead) -> DecisionContext<'b>
    where 'a: 'b {
        DecisionContext { write: WriteContext { committed_fence_head: Some(head), ..self.write }, ..self }
    }

    pub fn with_scoped_attempt(mut self, attempt: Option<rtdb_format::log_record::shard::FreezeAttempt>) -> Self {
        self.scoped_attempt = attempt;
        self
    }

    pub fn for_write(frame: Frame, now: Timestamp, write: WriteContext<'a>) -> Self {
        Self {
            frame,
            now,
            write,
            compaction_horizon: Timestamp::MIN,
            scoped_attempt: None,
        }
    }

    pub fn for_kernel(frame: Frame, now: Timestamp, compaction_horizon: Timestamp, claims: &'a dyn ClaimVerifier) -> Self {
        Self {
            frame,
            now,
            write: WriteContext::new(&[], claims, None),
            compaction_horizon,
            scoped_attempt: None,
        }
    }
}

/// Checks a request's lower window bound `not_before` against the keeper-witnessed lower bound `witnessed_lo`.
///
/// Returns `Some(retry_after)` (`not_before - witnessed_lo`) when `witnessed_lo < not_before`, admitting only when
/// `witnessed_lo >= not_before`. Because `time::assign` returns at least `witnessed.upper() >= witnessed.lower()`,
/// a committed write is never before `not_before`.
pub fn check_not_before(not_before: Option<Timestamp>, witnessed_lo: Timestamp) -> Option<Duration> {
    let start = not_before?;
    (witnessed_lo < start).then(|| {
        let delay = u64::try_from(start.0.saturating_sub(witnessed_lo.0)).unwrap_or(0);
        Duration::from_micros(delay)
    })
}

/// Non-terminal `Busy` refusal returned when `witnessed_lo < not_before`.
pub fn window_pending(retry_after: Duration) -> Anomaly {
    Anomaly::from_code(crate::errors::WINDOW_PENDING, "The transaction window has not opened")
        .with_retry_after(retry_after)
}

/// The passive outcome of dispatching any closed [`Request`] through [`dispatch_request`].
pub enum Dispatched {
    /// Reply now: a replayed receipt or a validation answered at the durable head.
    Answered(Receipt),
    /// Non-terminal refusal when `witnessed_lo < not_before`: writes nothing and receipts nothing.
    NotYet { retry_after: Duration },
    /// Prefetch these keys at the decision head and call [`dispatch_request`] again.
    NeedReads(BTreeSet<ReadKey>),
    /// Append the prepared record; `StagedWrite` is what it adds to the live index.
    Decided(PreparedAppend, Arc<StagedWrite>),
    /// The trie-catalog decision for a [`Request::Publication`].
    Publication(PublicationDecision),
}

/// The first-round read keys needed to dispatch `request` at `head`.
pub fn read_keys(
    head: &HeadState,
    request: &Request,
    authority: Option<WriteAuthority<'_>>,
) -> Result<BTreeSet<ReadKey>> {
    match request {
        Request::Write(write) => Ok(state::read_keys_for_write(&head.meta, head.snapshot(), write, authority)),
        Request::Publication(_) | Request::Resolve(_) => Ok(BTreeSet::new()),
        Request::Router(router) => {
            let key = router.retry()?;
            Ok(BTreeSet::from([crate::transact::TransactState::receipt_read_key(&key.key, key.namespace)]))
        }
        Request::RouterCalibration(router) => {
            let key = router.retry()?;
            Ok(BTreeSet::from([crate::transact::TransactState::receipt_read_key(&key.key, key.namespace)]))
        }
        // The receipt of a retry, and each unit's anchor at the predecessor (SHARD-v2 §5.1 K4).
        Request::Anchors(commit) => {
            let key = commit.retry();
            Ok(std::iter::once(crate::transact::TransactState::receipt_read_key(&key.key, key.namespace))
                .chain(commit.units().iter().map(|unit| ReadKey::Anchor { unit: *unit })).collect())
        }
        // The receipt of a retry; the copies' histories, anchors and markers are asked for by the decision's own rounds.
        Request::HoldCopies(commit) => {
            let key = commit.retry();
            Ok(BTreeSet::from([crate::transact::TransactState::receipt_read_key(&key.key, key.namespace)]))
        }
    }
}

/// Dispatches any closed [`Request`] against `head` and `reads` through one exhaustive `match`.
pub fn dispatch_request(
    head: &HeadState,
    memory: &Arc<MemoryBudget>,
    reads: &ReadSet,
    request: &Request,
    context: DecisionContext<'_>,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<Dispatched> {
    if let Request::Publication(_) = request {
        let reads = db_writer::Reads::new(reads, head, facts);
        let view = View { head, cut: head.cut(), reads: &reads };
        return match dispatch(&view, request, context)? {
            DispatchOutcome::Publication(decision) => Ok(Dispatched::Publication(decision)),
            DispatchOutcome::Transaction(_) => Err(order_error("Publication dispatch produced a transaction")),
        };
    }
    let submit = match request {
        Request::Write(write) => write.adapter_submit().map(|(_, submit)| submit),
        _ => None,
    };
    let resolved = state::prepare(head, memory, reads, submit, facts, |view| {
        match dispatch(view, request, context)? {
            DispatchOutcome::Transaction(decision) => Ok(decision),
            DispatchOutcome::Publication(_) => Err(order_error("Transaction dispatch produced a publication")),
        }
    })?;
    Ok(match resolved {
        Resolved::Answered(receipt) => Dispatched::Answered(receipt),
        Resolved::NotYet { retry_after } => Dispatched::NotYet { retry_after },
        Resolved::NeedReads(keys) => Dispatched::NeedReads(keys),
        Resolved::Decided(prepared, write) => Dispatched::Decided(prepared, write),
    })
}

/// The result of dispatching any [`Request`] through [`dispatch`].
pub(crate) enum DispatchOutcome {
    Transaction(TxDecision),
    Publication(PublicationDecision),
}

/// Dispatches any closed [`Request`] through one exhaustive `match`.
pub(crate) fn dispatch(
    view: &View<'_>,
    request: &Request,
    context: DecisionContext<'_>,
) -> Result<DispatchOutcome> {
    match request {
        Request::Write(write) => {
            let input = Input {
                request: write,
                position: context.frame.position.0,
                time: context.frame.time,
                commit_ts: context.frame.commit_ts,
                witnessed_lower: context.frame.witnessed_lower,
                now: context.now,
                features: context.write.features,
                claims: context.write.claims,
                authority: context.write.authority,
                visibility: context.write.visibility,
                answer_replays: context.write.answer_replays,
                committed_fence_head: context.write.committed_fence_head,
                typed_places: context.write.typed_places,
                single_shard: context.write.single_shard,
                binding_xact: context.write.binding_xact,
                counter_epoch: context.write.counter_epoch,
                legal_erasure_bound: context.write.legal_erasure_bound,
                scoped_attempt: context.scoped_attempt,
            };
            decide_request(view, input, context.write.adapter_receipt_retention)
                .map(DispatchOutcome::Transaction)
        }
        Request::Resolve(resolution) => {
            crate::transact::decide::resolve::decide_resolution(view, resolution, context.frame, context.now, context.write.legal_erasure_bound, context.scoped_attempt)
                .map(DispatchOutcome::Transaction)
        }
        Request::Router(router) => {
            crate::transact::decide::router::decide_router(view, router, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::RouterCalibration(router) => {
            crate::transact::decide::router::decide_calibration(view, router, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::Anchors(commit) => {
            crate::transact::decide::anchors::decide_anchors(view, commit, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::HoldCopies(commit) => {
            crate::transact::decide::hold_copies::decide_hold_copies(view, commit, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::Publication(publication) => {
            let planned = publication.planned_record()?;
            let last_restore = view
                .meta()
                .restores()
                .last()
                .map(|restore| Version(restore.at));
            PublicationView {
                catalog: view.head.catalog(),
                compaction_horizon: context.compaction_horizon,
                last_restore,
            }
            .decide(context.frame.position, &planned)
            .map(DispatchOutcome::Publication)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use {rtdb_value::object::ObjectName, rtdb_value::coord::SpaceId, rtdb_budget::memory::MemoryBudget};
    use rtdb_fold_persisted::catalog::publish::Publication;
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_fold_persisted::{
        history::DbHead,
        catalog::PageCache,
        persisted::prefetch,
        catalog::Admission,
    };
    use rtdb_fold_persisted::catalog::PublishRecord;
    use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{
        coord::{Lsn, Version},
        error::Anomaly,
        id::{EntityId, TableRef},
        ordered::StructFields,
        timestamp::Timestamp,
        value::Value,
    };

    use super::*;
    use crate::{
        request::{PublicationRequest, Request, RequestKind},
        transact::{
            Cell, Effects, HeadState, Row, RowEffect, GuardedWrite, TransactState,
            Window,
        },
        transaction_api::settlement::Outcome,
    };

    struct NoClaims;

    impl ClaimVerifier for NoClaims {
        fn verify(&self, _claim: &Claim) -> Result<ClaimEvidence> {
            Err(Anomaly::from_code(rtdb_value::error::Code::new("test/no-claim", rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict)), "no claim"))
        }
    }

    fn setup() -> (Arc<UnitStore>, Arc<BufferPool>, Arc<MemoryBudget>, TransactState) {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([1; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let state = TransactState::new(head, Arc::clone(&memory));
        (store, buffers, memory, state)
    }

    async fn decide_all(
        state: &TransactState,
        buffers: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        request: &Request,
        mut context: DecisionContext<'_>,
    ) -> Result<Dispatched> {
        context.write.adapter_receipt_retention = state.adapter_receipt_retention();
        context.write.legal_erasure_bound = state.legal_erasure_bound();
        let head = state.head();
        let keys = read_keys(head, request, context.write.authority)?;
        let cut = head.cut();
        let mut admission = Admission::read(memory)?;
        let mut reads = prefetch(head, buffers, &keys, cut, &mut admission).await?;
        loop {
            match dispatch_request(head, memory, &reads, request, context, state.record_facts())? {
                Dispatched::NeedReads(more) => {
                    reads.merge(prefetch(head, buffers, &more, cut, &mut admission).await?)?;
                }
                decided => return Ok(decided),
            }
        }
    }

    fn put_doc(key: u8, id: i64) -> GuardedWrite {
        GuardedWrite {
            key: vec![key; 16],
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    cells: StructFields::from([("v".into(), Cell::Value(Value::I64(id)))]),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: None,
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
        }
    }

    #[tokio::test]
    async fn exhaustive_dispatch_handles_write_and_publication() {
        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;

        // 1. Write arm: put a row.
        let put_req = Request::Write(Box::new(put_doc(1, 42)));
        assert_eq!(put_req.kind(), RequestKind::Write);
        let frame1 = Frame::at(Version(1)).granted(Ok(Timestamp(10))).with_commit_ts(Timestamp(10));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &put_req, DecisionContext::for_write(frame1, Timestamp(10), WriteContext::new(&[], &claims, None)))
                .await
                .unwrap()
        else {
            panic!("write should append");
        };
        assert_eq!(prepared.position(), 1);
        let receipt = state.apply(1, prepared.into_record()).unwrap().unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);

        // 2. Publication arm: horizon above compaction_horizon is refused; empty publication is decided by the catalog.
        let input = ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([3; 32]), seq: 0 };
        let above_horizon = PublishRecord::new(
            &Publication {
                table_oid: 1,
                base: Lsn(1),
                inputs: vec![input],
                horizon: Some(Timestamp(100)),
                tail: None,
                outputs: Vec::new(),
                drop_markers_below: None,
                absorbs_erase: None,
            },
            Vec::new(),
        )
        .unwrap();
        let pub_req = Request::Publication(PublicationRequest::new(above_horizon, LedgerMark::empty()));
        assert_eq!(pub_req.kind(), RequestKind::Publication);
        let frame2 = Frame::at(Version(2)).granted(Ok(Timestamp(30))).with_commit_ts(Timestamp(30));
        let Err(horizon_err) = decide_all(&state, &buffers, &memory, &pub_req, DecisionContext::for_kernel(frame2, Timestamp(30), Timestamp(50), &claims)).await
        else {
            panic!("publication above horizon should be refused");
        };
        assert_eq!(horizon_err.code.name, "rtdb/horizon-above-holds");
    }

    #[tokio::test]
    async fn not_before_straddling_witness_returns_not_yet_with_no_receipt_and_commits_once_lo_reaches_bound() {
        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;

        let mut req_tx = put_doc(11, 77);
        req_tx.window.not_before = Some(Timestamp(1_000));
        let request = Request::Write(Box::new(req_tx.clone()));

        // Witness interval [900, 1_200] straddles not_before = 1_000: assigned time would be 1_200 >= 1_000,
        // yet lo = 900 < 1_000 must return Dispatched::NotYet { retry_after: 100us } with nothing staged or receipted.
        let straddling_frame = Frame::at(Version(1)).granted(Ok(Timestamp(1_200))).with_commit_ts(Timestamp(1_200));
        let outcome = decide_all(
            &state,
            &buffers,
            &memory,
            &request,
            DecisionContext::for_write(straddling_frame, Timestamp(900), WriteContext::new(&[], &claims, None)),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, Dispatched::NotYet { retry_after } if retry_after == Duration::from_micros(100)));
        assert_eq!(state.cut().basis.position(), 0);

        // Once lo reaches 1_000 with hi = 1_300, the write commits with t = 1_300 >= hi >= lo >= not_before.
        let ready_frame = Frame::at(Version(1)).granted(Ok(Timestamp(1_300))).with_commit_ts(Timestamp(1_300));
        let Dispatched::Decided(prepared, _) = decide_all(
            &state,
            &buffers,
            &memory,
            &request,
            DecisionContext::for_write(ready_frame, Timestamp(1_000), WriteContext::new(&[], &claims, None)),
        )
        .await
        .unwrap()
        else {
            panic!("write with lo >= not_before should decide to append");
        };
        assert_eq!(prepared.position(), 1);
        let applied = state.apply(1, prepared.into_record()).unwrap().unwrap();
        assert_eq!(applied.outcome, Outcome::Then);
        assert!(applied.system_time >= Timestamp(1_300));
        assert!(applied.system_time >= Timestamp(1_000));

        // Ledger lookup runs before the window check: a retry of the durable key with lo < not_before still replays,
        // and a different body under the same durable key conflicts.
        let replay_frame = Frame::at(Version(2)).granted(Ok(Timestamp(1_400))).with_commit_ts(Timestamp(1_400));
        let Dispatched::Answered(replayed) = decide_all(
            &state,
            &buffers,
            &memory,
            &request,
            DecisionContext::for_write(replay_frame, Timestamp(500), WriteContext::new(&[], &claims, None)),
        )
        .await
        .unwrap()
        else {
            panic!("durable receipt must bypass not_before check");
        };
        assert!(replayed.replayed);
        assert_eq!(replayed.basis, applied.basis);

        let mut conflicting_tx = put_doc(11, 99);
        conflicting_tx.window.not_before = Some(Timestamp(1_000));
        let Err(conflict) = decide_all(
            &state,
            &buffers,
            &memory,
            &Request::Write(Box::new(conflicting_tx)),
            DecisionContext::for_write(replay_frame, Timestamp(500), WriteContext::new(&[], &claims, None)),
        )
        .await
        else {
            panic!("conflicting retry key should be refused");
        };
        assert_eq!(conflict.code.name, "rtdb/idempotency-key");
    }

    /// A transaction's definitions take effect at its start (Pass B §3.4): its entry carries them as one definitions
    /// section ahead of its batch, a declaration of a table it puts no row to included, and the batch carries no
    /// metadata; a replica takes them back and folds the definitions the leader folded.
    #[tokio::test]
    async fn a_transaction_s_entry_carries_its_definitions_ahead_of_its_batch_and_a_replica_folds_them_as_the_leader_did() {
        use rtdb_value::schema::Schema;
        use rtdb_fold_persisted::{history::TableDefinitions, sections::TxBatch};
        use crate::transact::{CatalogEffect, Declaration, TransactionRecord};

        let (_store, buffers, memory, state) = setup();
        let claims = NoClaims;
        let docs = TableRef::new("public", "docs");
        let other = TableRef::new("public", "other");
        let mut write = put_doc(31, 7);
        write.then.catalog.push(CatalogEffect::Declare { table: docs.clone(), change: Declaration::Erasable });
        write.then.catalog.push(CatalogEffect::Declare { table: other.clone(), change: Declaration::Erasable });
        let request = Request::Write(Box::new(write));
        let frame = Frame::at(Version(1)).granted(Ok(Timestamp(10))).with_commit_ts(Timestamp(10));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &request, DecisionContext::for_write(frame, Timestamp(10), WriteContext::new(&[], &claims, None)))
                .await
                .unwrap()
        else {
            panic!("the write appends");
        };
        let TransactionRecord::Tx(decided) = prepared.record();
        let defined: Vec<TableRef> = decided.metadata().defines().iter().map(|(table, _)| table.clone()).collect();
        assert_eq!(defined, [docs.clone(), other.clone()]);

        let entry = prepared.entry().unwrap();
        let families: Vec<&str> = entry.sections().iter().map(|section| section.family()).collect();
        assert_eq!(families, [TableDefinitions::NAME, TxBatch::NAME]);
        let batch: TxBatch = entry.decode_section().unwrap().unwrap();
        let TransactionRecord::Tx(bare) = TransactionRecord::decode(&batch.payload, &rtdb_format::log_record::AlignedRecordFacts).unwrap();
        assert!(bare.metadata().is_empty(), "the batch carries no metadata of its own");
        assert_eq!(bare.effects(), decided.effects());
        let Some(TransactionRecord::Tx(replayed)) = TransactionRecord::from_entry(&entry, &rtdb_format::log_record::AlignedRecordFacts).unwrap() else {
            panic!("the entry holds a transaction");
        };
        assert_eq!((replayed.metadata(), replayed.effects()), (decided.metadata(), decided.effects()));
        let unsectioned = TransactionRecord::Tx(replayed.clone()).entry(&Default::default()).unwrap_err();
        assert_eq!(unsectioned.code.name, "rtdb.tx/entry-metadata");
        let smuggled = rtdb_history::Entry::new(vec![rtdb_value::schema::Framed::encode(&TxBatch {
            payload: prepared.record().encode().unwrap().to_vec(), objects: Vec::new(),
        }).unwrap().into_untyped()]).unwrap();
        assert_eq!(TransactionRecord::from_entry(&smuggled, &rtdb_format::log_record::AlignedRecordFacts).unwrap_err().code.name, "rtdb/invalid-resolved-transaction",
            "a batch that carries metadata of its own is refused");

        let mut leader = state.clone();
        let mut replica = state;
        leader.apply(1, prepared.into_record()).unwrap().unwrap();
        replica.apply(1, TransactionRecord::Tx(replayed)).unwrap().unwrap();
        for table in [&docs, &other] {
            assert_eq!(replica.head().meta.table(table), leader.head().meta.table(table));
            assert!(replica.head().meta.table(table).is_some_and(|definition| definition.erasable));
        }
    }

    fn erase_doc(key: u8, id: i64) -> GuardedWrite {
        let mut write = put_doc(key, id);
        write.then = Effects::rows(vec![RowEffect::Erase {
            table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)], permit_digest: None,
        }]);
        write
    }

    /// Decides `write` at `position` and `time` over `state`, applies it, and returns its receipt.
    async fn commit(
        state: &mut TransactState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, write: GuardedWrite, position: u64, time: i64,
    ) -> crate::transact::Receipt {
        let claims = NoClaims;
        let frame = Frame::at(Version(position)).granted(Ok(Timestamp(time))).with_commit_ts(Timestamp(time));
        let Dispatched::Decided(prepared, _) = decide_all(
            state, buffers, memory, &Request::Write(Box::new(write)),
            DecisionContext::for_write(frame, Timestamp(time), WriteContext::new(&[], &claims, None)),
        ).await.unwrap() else {
            panic!("the write appends");
        };
        state.apply(position, prepared.into_record()).unwrap().unwrap()
    }

    /// SHARD-v2 §5.1 K11. An erase's receipt states the legal deadline of the bound its state decided under
    /// (`domainStorage.legalErasureBound`), never the default, and the ledger entry holds that same deadline: changing the
    /// bound afterwards moves neither, and the next erase takes the new bound. GUESSED FIXTURE (unrun): the erase of a row of
    /// a table declared erasable in its first write is admitted with no feature.
    #[tokio::test]
    async fn an_erase_states_the_configured_bound_and_a_later_change_never_moves_its_deadline() {
        use crate::transact::{CatalogEffect, Declaration};
        use rtdb_value::coord::EraseBy;

        const HOUR: u64 = 3_600;
        let (_store, buffers, memory, state) = setup();
        let mut state = state.with_legal_erasure_bound(std::time::Duration::from_secs(HOUR));
        let mut first = put_doc(31, 42);
        first.then.catalog.push(CatalogEffect::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable });
        commit(&mut state, &buffers, &memory, first, 1, 10).await;
        commit(&mut state, &buffers, &memory, put_doc(32, 43), 2, 20).await;

        let hour = i64::try_from(HOUR).unwrap() * 1_000_000;
        let erased = commit(&mut state, &buffers, &memory, erase_doc(33, 42), 3, 30).await;
        assert_eq!(erased.erasure, Some(Timestamp(30 + hour)), "the receipt carries the configured bound, not the 30-day default");
        assert_eq!(state.head().meta.erase_by(3), EraseBy::Due(Timestamp(30 + hour)), "the ledger entry holds the deadline the receipt stated");

        // The deployment's bound changes after the erase: its deadline is a promise already made.
        let mut state = state.with_legal_erasure_bound(std::time::Duration::from_secs(60));
        assert_eq!(state.head().meta.erase_by(3), EraseBy::Due(Timestamp(30 + hour)));
        let later = commit(&mut state, &buffers, &memory, erase_doc(34, 43), 4, 40).await;
        assert_eq!(later.erasure, Some(Timestamp(40 + 60_000_000)), "the next erase takes the bound now in force");
        assert_eq!(state.head().meta.erase_by(3), EraseBy::Due(Timestamp(30 + hour)), "an earlier erase keeps the bound in force at its commit");
        assert_eq!(state.head().meta.erase_by(4), EraseBy::Due(Timestamp(40 + 60_000_000)));
    }

    /// A follower holds no configuration (its state keeps the default bound): it replays the deadline the leader's record
    /// stated and holds the same ledger entry.
    #[tokio::test]
    async fn a_follower_replays_the_stated_deadline_without_the_leader_s_configuration() {
        use crate::transact::{CatalogEffect, Declaration, TransactionRecord};
        use rtdb_value::coord::EraseBy;

        let (_store, buffers, memory, state) = setup();
        let mut leader = state.clone().with_legal_erasure_bound(std::time::Duration::from_secs(60));
        let mut follower = state;
        let mut first = put_doc(31, 42);
        first.then.catalog.push(CatalogEffect::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable });
        let claims = NoClaims;
        for (position, time, write) in [(1u64, 10i64, first), (2, 20, erase_doc(33, 42))] {
            let frame = Frame::at(Version(position)).granted(Ok(Timestamp(time))).with_commit_ts(Timestamp(time));
            let Dispatched::Decided(prepared, _) = decide_all(
                &leader, &buffers, &memory, &Request::Write(Box::new(write)),
                DecisionContext::for_write(frame, Timestamp(time), WriteContext::new(&[], &claims, None)),
            ).await.unwrap() else {
                panic!("the write appends");
            };
            let entry = prepared.entry().unwrap();
            let Some(replayed) = TransactionRecord::from_entry(&entry, &rtdb_format::log_record::AlignedRecordFacts).unwrap() else { panic!("the entry holds a transaction") };
            leader.apply(position, prepared.into_record()).unwrap();
            follower.apply(position, replayed).unwrap();
        }
        assert_eq!(leader.head().meta.erase_by(2), EraseBy::Due(Timestamp(20 + 60_000_000)));
        assert_eq!(follower.head().meta.erase_by(2), leader.head().meta.erase_by(2));
    }
}
