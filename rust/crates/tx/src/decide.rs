//! The single exhaustive dispatch over the closed [`crate::request::Request`] enum.
//!
//! Each arm dispatches to a pure decider beside the state it decides over:
//! - `Write` in `rtdb-tx`
//! - `Publication` in `rtdb-fold-persisted` (passed only `PublicationView`)

#[path = "decide_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_step;
use decide_step::{First, Source};

use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
use rtdb_domain::claim::evidence::ClaimVerifier;
use {rtdb_storage_encoding::coord::Cut as Basis, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::DecisionScope};

use crate::{request::{PublicationDecision, PublicationView, Request}, transact::{ADAPTER_RECEIPT_RETENTION, Frame, HeadState,
    PreparedAppend, Resolved, WriteAuthority, db_writer, decide::{Decision as TxDecision, decide_request}, frame::order_error,
    state::{self, Input, View}}};
use rtdb_tx_contract::receipt::Receipt;

/// Context required when dispatching [`Request::Write`].
#[derive(Clone, Copy)]
pub struct WriteContext<'a> {
    pub features: &'a [&'a str],
    pub claims: &'a dyn ClaimVerifier,
    pub authority: Option<WriteAuthority>,
    pub visibility: Option<&'a DecisionScope>,
    pub adapter_receipt_retention: Duration,
    /// `domainStorage.legalErasureBound`: the bound an erase's receipt stamps its legal deadline with, and its ledger entry holds
    /// from then on (SHARD-v2 §5.1 K11). The tx never reads ambient configuration: the writer passes it here, from the state it
    /// decides over ([`crate::transact::TransactState::legal_erasure_bound`]).
    pub legal_erasure_bound: Duration,
    counter_epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    answer_replays: Option<&'a crate::transact::answer_replay::AnswerReplays>,
}

impl<'a> WriteContext<'a> {
    pub fn new(
        features: &'a [&'a str],
        claims: &'a dyn ClaimVerifier,
        authority: Option<WriteAuthority>,
    ) -> Self {
        Self {
            features,
            claims,
            authority,
            visibility: None,
            adapter_receipt_retention: ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND,
            counter_epoch: None,
            answer_replays: None,
        }
    }

    pub fn with_visibility(mut self, visibility: Option<&'a DecisionScope>) -> Self {
        self.visibility = visibility;
        self
    }

    pub fn with_answer_replays(mut self, replays: &'a crate::transact::answer_replay::AnswerReplays) -> Self {
        self.answer_replays = Some(replays);
        self
    }

    pub fn with_counter_epoch(mut self, epoch: rtdb_storage_encoding::coord::WriterEpoch) -> Self {
        self.counter_epoch = Some(epoch);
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
}

impl<'a> DecisionContext<'a> {
    pub fn for_write(frame: Frame, now: Timestamp, write: WriteContext<'a>) -> Self {
        Self {
            frame,
            now,
            write,
            compaction_horizon: Timestamp::MIN,
        }
    }

    pub fn for_kernel(frame: Frame, now: Timestamp, compaction_horizon: Timestamp, claims: &'a dyn ClaimVerifier) -> Self {
        Self {
            frame,
            now,
            write: WriteContext::new(&[], claims, None),
            compaction_horizon,
        }
    }
}

/// The passive outcome of dispatching any closed [`Request`] through [`dispatch_request`].
pub enum Dispatched {
    /// Reply now: a replayed receipt or a validation answered at the durable head.
    Answered(Receipt),
    /// Non-terminal refusal when `witnessed_lo < not_before`: writes nothing and receipts nothing.
    NotYet { retry_after: Duration },
    /// Prefetch these keys at the decision head and call [`dispatch_request`] again.
    NeedReads(BTreeSet<ReadKey>),
    /// Append the prepared record, whose staged rows are what it adds to the live index.
    Decided(PreparedAppend),
    /// The trie-catalog decision for a [`Request::Publication`].
    Publication(PublicationDecision),
}

type ReadsFor<'a> = Source<
    &'a crate::model::GuardedWrite,
    &'a crate::typed::routers::RouterCommit,
    &'a crate::typed::routers::RouterCalibrationCommit,
>;

fn read_source(request: &Request) -> ReadsFor<'_> {
    match request {
        Request::Write(write) => Source::Write(write),
        Request::Publication(_) => Source::Publication,
        Request::Resolve(_) => Source::Resolution,
        Request::Router(router) => Source::Router(router),
        Request::RouterCalibration(router) => Source::Calibration(router),
    }
}

/// The first-round read keys needed to dispatch a typed write carrying `S` (owned or borrowed [`rtdb_submit::submit::Submit`]).
pub fn read_keys_for_write<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    head: &HeadState,
    write: &crate::model::GuardedWriteOf<S>,
    authority: Option<WriteAuthority>,
) -> Result<BTreeSet<ReadKey>> {
    let deferred = rtdb_buggify::buggify!("tx.decide.defer_prefetch_to_need_reads", 100_000);
    let Some(write) = decide_step::prefetch_write(write, deferred) else { return Ok(BTreeSet::new()); };
    Ok(state::read_keys_for_write(&head.meta, head.snapshot(), write, authority))
}

/// Dispatches an adapter [`GuardedWriteOf`] directly against `head` and `reads` without boxing or cloning `Submit`.
pub fn dispatch_adapter_write<S: std::borrow::Borrow<rtdb_submit::submit::Submit>>(
    head: &HeadState,
    memory: &Arc<MemoryBudget>,
    reads: &ReadSet,
    write: &crate::model::GuardedWriteOf<S>,
    context: DecisionContext<'_>,
) -> Result<Dispatched> {
    let asking = write.looked_up().map(|own| head.asking(own));
    let head = decide_step::dispatch_head(asking.as_ref(), head);
    let replays = context.write.answer_replays;
    struct AdapterWriteDecision<'a, S> {
        write: &'a crate::model::GuardedWriteOf<S>,
        context: DecisionContext<'a>,
    }
    impl<S: std::borrow::Borrow<rtdb_submit::submit::Submit>> state::Decide for AdapterWriteDecision<'_, S> {
        fn decide<'v>(self, view: &View<'v>) -> Result<TxDecision<'v>> {
            let (witnessed_lower, witnessed_upper) = decide_step::witness(
                self.context.frame.witnessed_lower, self.context.frame.witnessed_upper,
            );
            let mut decision = crate::transact::decide::decide_adapter_request(
                view,
                self.write,
                self.context.frame.position.0,
                self.context.frame.time,
                self.context.frame.census_moment,
                witnessed_lower,
                witnessed_upper,
                self.context.now,
                self.context.write.counter_epoch,
                self.context.write.legal_erasure_bound,
                self.context.write.answer_replays,
                self.context.write.adapter_receipt_retention,
            )?;
            state::bind_decision(&mut decision, self.write)?;
            Ok(decision)
        }
    }
    let resolved = state::prepare_for_request(head, memory, reads, AdapterWriteDecision { write, context }, Some(write))?;
    Ok(match resolved {
        Resolved::Answered(receipt) => Dispatched::Answered(receipt),
        Resolved::NotYet { retry_after } => Dispatched::NotYet { retry_after },
        Resolved::NeedReads(keys) => Dispatched::NeedReads(progressing(keys, replays.is_some_and(|replays| replays.awaits_reads()))?),
        Resolved::Decided(prepared) => Dispatched::Decided(prepared),
    })
}

/// The first-round read keys needed to dispatch `request` at `head`.
pub fn read_keys(
    head: &HeadState,
    request: &Request,
    authority: Option<WriteAuthority>,
) -> Result<BTreeSet<ReadKey>> {
    let key = match decide_step::first_reads(read_source(request)) {
        First::Write(write) => {
            let deferred = rtdb_buggify::buggify!("tx.decide.defer_prefetch_to_need_reads", 100_000);
            let Some(write) = decide_step::prefetch_write(write, deferred) else { return Ok(BTreeSet::new()); };
            return Ok(state::read_keys_for_write(&head.meta, head.snapshot(), write, authority));
        }
        First::Empty => return Ok(BTreeSet::new()),
        First::Router(router) => router.retry()?,
        First::Calibration(router) => router.retry()?,
    };
    Ok(BTreeSet::from([crate::transact::TransactState::receipt_read_key(&key.key, key.namespace)]))
}

/// The least valid time dispatching `request` at `head` may inspect. Defaults to [`Timestamp::MIN`] (complete history)
/// unless the decision explicitly bounds every read to a tighter valid time.
pub fn read_valid_from(head: &HeadState, request: &Request) -> Timestamp {
    let bound = decide_step::bounded_write(read_source(request))
        .map(|write| state::read_valid_from(&head.meta, write, head.cut()).0);
    Timestamp(decide_step::valid_from(bound, Timestamp::MIN.0))
}

/// Dispatches any closed [`Request`] against `head` and `reads` through one exhaustive `match`.
pub fn dispatch_request(
    head: &HeadState,
    memory: &Arc<MemoryBudget>,
    reads: &ReadSet,
    request: &Request,
    context: DecisionContext<'_>,
) -> Result<Dispatched> {
    let write = match decide_step::dispatch_route(read_source(request)) {
        decide_step::Dispatch::Publication => {
            let reads = db_writer::Reads::new(reads, head);
            let view = View { head, cut: head.cut(), reads: &reads };
            return match dispatch(&view, request, context)? {
                DispatchOutcome::Publication(decision) => Ok(Dispatched::Publication(decision)),
                DispatchOutcome::Transaction(_) => Err(order_error("Publication dispatch produced a transaction")),
            };
        }
        decide_step::Dispatch::Transaction(write) => write,
    };
    // The decision finds what its write looked up before. The head itself stays as it is for every other one.
    let asking = write.and_then(|write| write.looked_up()).map(|own| head.asking(own));
    let head = decide_step::dispatch_head(asking.as_ref(), head);
    let replays = context.write.answer_replays;
    let resolved = state::prepare(head, memory, reads, RequestDecision { request, context })?;
    Ok(match resolved {
        Resolved::Answered(receipt) => Dispatched::Answered(receipt),
        Resolved::NotYet { retry_after } => Dispatched::NotYet { retry_after },
        Resolved::NeedReads(keys) => Dispatched::NeedReads(progressing(keys, replays.is_some_and(|replays| replays.awaits_reads()))?),
        Resolved::Decided(prepared) => Dispatched::Decided(prepared),
    })
}

/// The reads of one more round. A round that names no key and no answer to replay would decide the same for ever, so it is refused.
fn progressing(keys: BTreeSet<ReadKey>, awaits_answers: bool) -> Result<BTreeSet<ReadKey>> {
    let count = keys.len();
    decide_step::next_round(keys, count, awaits_answers).ok_or_else(crate::errors::invalid_record)
}

struct RequestDecision<'a> {
    request: &'a Request,
    context: DecisionContext<'a>,
}

impl state::Decide for RequestDecision<'_> {
    fn decide<'v>(self, view: &View<'v>) -> Result<TxDecision<'v>> {
        match dispatch(view, self.request, self.context)? {
            DispatchOutcome::Transaction(decision) => Ok(decision),
            DispatchOutcome::Publication(_) => Err(order_error("Transaction dispatch produced a publication")),
        }
    }
}

/// The result of dispatching any [`Request`] through [`dispatch`].
pub(crate) enum DispatchOutcome<'v> {
    Transaction(TxDecision<'v>),
    Publication(PublicationDecision),
}

fn write_input<'a>(write: &'a crate::model::GuardedWrite, context: DecisionContext<'a>) -> Input<'a> {
    let (witnessed_lower, witnessed_upper) = decide_step::witness(context.frame.witnessed_lower, context.frame.witnessed_upper);
    Input {
        request: write,
        position: context.frame.position.0,
        time: context.frame.time,
        census_moment: context.frame.census_moment,
        witnessed_lower,
        witnessed_upper,
        now: context.now,
        features: context.write.features,
        claims: context.write.claims,
        authority: context.write.authority,
        visibility: context.write.visibility,
        answer_replays: context.write.answer_replays,
        counter_epoch: context.write.counter_epoch,
        legal_erasure_bound: context.write.legal_erasure_bound,
    }
}

/// Dispatches any closed [`Request`] through one exhaustive `match`.
pub(crate) fn dispatch<'v>(
    view: &View<'v>,
    request: &Request,
    context: DecisionContext<'_>,
) -> Result<DispatchOutcome<'v>> {
    match request {
        Request::Write(write) => {
            let input = write_input(write, context);
            let mut decision = decide_request(view, input, context.write.adapter_receipt_retention)?;
            state::bind_decision(&mut decision, write)?;
            Ok(DispatchOutcome::Transaction(decision))
        }
        Request::Resolve(resolution) => {
            crate::transact::decide::resolve::decide_resolution(view, resolution, context.frame, context.now, context.write.legal_erasure_bound)
                .map(DispatchOutcome::Transaction)
        }
        Request::Router(router) => {
            crate::transact::decide::router::decide_router(view, router, context.frame, context.now, context.write.legal_erasure_bound)
                .map(DispatchOutcome::Transaction)
        }
        Request::RouterCalibration(router) => {
            crate::transact::decide::router::decide_calibration(view, router, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::Publication(publication) => {
            PublicationView { catalog: view.head.catalog(), meta: view.meta(), compaction_horizon: context.compaction_horizon }
            .decide(context.frame.position, publication)
            .map(DispatchOutcome::Publication)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use {rtdb_storage_encoding::object::ObjectName, rtdb_storage_encoding::coord::SpaceId, rtdb_budget::memory::MemoryBudget};
    use rtdb_catalog::publish::Publication;
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_fold_persisted::{history::DbHead, catalog::PageCache, persisted::prefetch};
    use rtdb_catalog::Admission;
    use rtdb_catalog::PublishRecord;
    use rtdb_domain::claim::evidence::{Claim, ClaimEvidence, ClaimVerifier};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_storage_encoding::coord::{Lsn, Version};
    use {rtdb_value::{
        error::Anomaly,
        timestamp::Timestamp,
}, rtdb_storage_encoding::{
        id::{EntityId, TableRef},
        ordered::StructFields,
        value::Value,
}};

    use super::*;
    use crate::{request::{PublicationRequest, Request, RequestKind}, transact::{Cell, Effects, HeadState, Row, RowEffect, GuardedWrite,
        TransactState, Window}};
    use rtdb_tx_contract::transaction_api::settlement::Outcome;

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
            match dispatch_request(head, memory, &reads, request, context)? {
                Dispatched::NeedReads(more) => {
                    reads.merge(prefetch(head, buffers, &more, cut, &mut admission).await?)?;
                }
                decided => return Ok(decided),
            }
        }
    }

    fn put_doc(key: u8, id: i64) -> GuardedWrite {
        GuardedWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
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

    #[test]
    fn a_round_that_asks_for_nothing_is_refused_unless_an_answer_is_awaited() {
        let key = BTreeSet::from([ReadKey::BatchTime { pos: 1 }]);
        for awaits_answers in [false, true] {
            assert_eq!(progressing(key.clone(), awaits_answers).unwrap(), key);
        }
        assert!(progressing(BTreeSet::new(), true).unwrap().is_empty());
        assert_eq!(progressing(BTreeSet::new(), false).unwrap_err(), crate::errors::invalid_record());
    }

    #[tokio::test]
    async fn exhaustive_dispatch_handles_write_and_publication() {
        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;

        // 1. Write arm: put a row.
        let put_req = Request::Write(Box::new(put_doc(1, 42)));
        assert_eq!(put_req.kind(), RequestKind::Write);
        let frame1 = Frame::at(Version(1)).granted(crate::transact::GrantedTime { predecessor: None, request: crate::system_time::TimeReq::Observed(10), lead: None }).with_census_moment(Timestamp(10));
        let Dispatched::Decided(prepared) =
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
        let input = ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([3; 32]), seq: 0 };
        let above_horizon = PublishRecord::fixture(
            &Publication {
                table_oid: 1,
                base: Lsn(1),
                inputs: vec![input],
                horizon: Some(Timestamp(100)),
                tail: None,
                outputs: Vec::new(),
                absorbs_erase: None,
            },
            Vec::new(),
        )
        .unwrap();
        let pub_req = Request::Publication(PublicationRequest::prepare(above_horizon, LedgerMark::empty()).unwrap());
        assert_eq!(pub_req.kind(), RequestKind::Publication);
        let frame2 = Frame::at(Version(2)).granted(crate::transact::GrantedTime { predecessor: state.cut().predecessor_time(), request: crate::system_time::TimeReq::Observed(30), lead: None }).with_census_moment(Timestamp(30));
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
        let straddling_frame = Frame::at(Version(1)).granted(crate::transact::GrantedTime { predecessor: None, request: crate::system_time::TimeReq::Observed(1_200), lead: None }).with_census_moment(Timestamp(1_200));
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
        let ready_frame = Frame::at(Version(1)).granted(crate::transact::GrantedTime { predecessor: None, request: crate::system_time::TimeReq::Observed(1_300), lead: None }).with_census_moment(Timestamp(1_300));
        let Dispatched::Decided(prepared) = decide_all(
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
        let replay_frame = Frame::at(Version(2)).granted(crate::transact::GrantedTime { predecessor: state.cut().predecessor_time(), request: crate::system_time::TimeReq::Observed(1_400), lead: None }).with_census_moment(Timestamp(1_400));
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
        use rtdb_storage_encoding::schema::Schema;
        use rtdb_fold_persisted::{history::TableDefinitions, sections::TxBatch};
        use crate::transact::{CatalogEffect, Declaration, EntryBatch, TransactionRecord};

        let (_store, buffers, memory, state) = setup();
        let claims = NoClaims;
        let docs = TableRef::new("public", "docs");
        let other = TableRef::new("public", "other");
        let mut write = put_doc(31, 7);
        write.then.catalog.push(CatalogEffect::Declare { table: docs.clone(), change: Declaration::Erasable });
        write.then.catalog.push(CatalogEffect::Declare { table: other.clone(), change: Declaration::Erasable });
        let request = Request::Write(Box::new(write));
        let frame = Frame::at(Version(1)).granted(crate::transact::GrantedTime { predecessor: None, request: crate::system_time::TimeReq::Observed(10), lead: None }).with_census_moment(Timestamp(10));
        let Dispatched::Decided(prepared) =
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
        let TransactionRecord::Tx(bare) = TransactionRecord::decode(&prost::Message::encode_to_vec(&batch.record)).unwrap();
        assert!(bare.metadata().is_empty(), "the batch carries no metadata of its own");
        assert_eq!(bare.effects(), decided.effects());
        let Some(EntryBatch::Application(replayed)) = EntryBatch::read(&entry).unwrap() else {
            panic!("the entry holds a transaction");
        };
        assert_eq!((replayed.metadata(), replayed.effects()), (decided.metadata(), decided.effects()));
        let unsectioned = TransactionRecord::Tx(replayed.clone()).entry(&Default::default()).unwrap_err();
        assert_eq!(unsectioned.code.name, "rtdb.tx/entry-metadata");
        let smuggled = rtdb_history::Entry::new(vec![rtdb_storage_encoding::schema::Framed::encode(&TxBatch {
            record: crate::family::decode(&prepared.record().encode().unwrap()).unwrap(), objects: Vec::new(),
        }).unwrap()]).unwrap();
        assert_eq!(EntryBatch::read(&smuggled).unwrap_err().code.name, "rtdb/invalid-resolved-transaction",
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
            table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(id)],
        }]);
        write
    }

    /// Decides `write` at `position` and `time` over `state`, applies it, and returns its receipt.
    async fn commit(
        state: &mut TransactState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, write: GuardedWrite, position: u64, time: i64,
    ) -> rtdb_tx_contract::receipt::Receipt {
        let claims = NoClaims;
        let frame = Frame::at(Version(position)).granted(crate::transact::GrantedTime { predecessor: state.cut().predecessor_time(), request: crate::system_time::TimeReq::Observed(time), lead: None }).with_census_moment(Timestamp(time)).with_witnessed_upper(Timestamp(time));
        let Dispatched::Decided(prepared) = decide_all(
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
        use rtdb_storage_encoding::coord::EraseBy;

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

    #[tokio::test]
    async fn a_router_change_refuses_a_grant_from_before_its_head() {
        use crate::typed::routers::{RouterChange, RouterCommit, RouterTraining};
        use rtdb_index::{generation::RouterScope, router::RouterModel};

        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;
        let grant = |predecessor, at| crate::transact::GrantedTime { predecessor, request: crate::system_time::TimeReq::Observed(at), lead: None };
        let first = Frame::at(Version(1)).granted(grant(None, 10)).with_census_moment(Timestamp(10));
        let Dispatched::Decided(prepared) = decide_all(&state, &buffers, &memory, &Request::Write(Box::new(put_doc(1, 42))),
            DecisionContext::for_write(first, Timestamp(10), WriteContext::new(&[], &claims, None))).await.unwrap()
        else { panic!("the write appends") };
        state.apply(1, prepared.into_record()).unwrap();

        let points: Vec<[f32; 2]> = (0..1024).map(|i| [1.0, (i / 2) as f32 - 256.0]).collect();
        let inputs: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let request = Request::Router(RouterCommit {
            basis: state.cut().basis,
            change: RouterChange::Stage {
                scope: RouterScope { table: TableRef::new("app", "items"), projection: [7; 32], table_generation: 1, place: b"here".to_vec() },
                training: RouterTraining { model: RouterModel::train(2, &inputs).unwrap().unwrap().encode(), units: BTreeSet::new() },
            },
        });
        let mut decided = Vec::new();
        for predecessor in [Timestamp(9), Timestamp(10)] {
            let frame = Frame::at(Version(2)).granted(grant(Some(predecessor), 5)).with_census_moment(Timestamp(20));
            decided.push(decide_all(&state, &buffers, &memory, &request, DecisionContext::for_kernel(frame, Timestamp(5), Timestamp::MIN, &claims)).await);
        }
        let [stale, current] = <[_; 2]>::try_from(decided).ok().unwrap();
        assert_eq!(stale.err(), Some(crate::errors::invalid_record()));
        let Ok(Dispatched::Decided(prepared)) = current else { panic!("a grant over the head decides") };
        let crate::transact::TransactionRecord::Tx(tx) = prepared.record();
        assert_eq!(tx.receipt().system_time, Timestamp(11));
    }

    #[tokio::test]
    async fn a_rebound_write_is_decided_again_under_a_grant_from_before_its_head() {
        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;
        let grant = |predecessor, at| crate::transact::GrantedTime { predecessor, request: crate::system_time::TimeReq::Observed(at), lead: None };
        let frame = |position, predecessor, at| Frame::at(Version(position)).granted(grant(predecessor, at))
            .with_census_moment(Timestamp(at)).with_witnessed_lower(Timestamp(at));
        for (key, position, at) in [(1u8, 1u64, 10i64), (2, 2, 20)] {
            let context = DecisionContext::for_write(frame(position, state.cut().predecessor_time(), at), Timestamp(at), WriteContext::new(&[], &claims, None));
            let Dispatched::Decided(prepared) = decide_all(&state, &buffers, &memory, &Request::Write(Box::new(put_doc(key, key.into()))), context).await.unwrap()
            else { panic!("the write appends") };
            if position == 1 { state.apply(1, prepared.into_record()).unwrap(); continue; }

            // The write at 2 is decided twice over the head at 1, and another write takes the position.
            let request = put_doc(3, 3);
            let mut rebound = Vec::new();
            let mut admission = Admission::read(&memory).unwrap();
            let keys = read_keys(state.head(), &Request::Write(Box::new(request.clone())), None).unwrap();
            let mut reads = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await.unwrap();
            let mut appends = Vec::new();
            while appends.len() < 2 {
                match dispatch_request(state.head(), &memory, &reads, &Request::Write(Box::new(request.clone())), context).unwrap() {
                    Dispatched::NeedReads(more) =>
                        reads.merge(prefetch(state.head(), &buffers, &more, state.cut(), &mut admission).await.unwrap()).unwrap(),
                    Dispatched::Decided(append) =>
                        appends.push(append.into_rebindable(&request, state.head(), &reads).unwrap().expect("a plain put can move")),
                    _ => panic!("the write appends"),
                }
            }
            state.apply(2, prepared.into_record()).unwrap();
            let (head, tx_basis) = (state.cut(), state.head().snapshot().tx_basis());
            for (append, predecessor) in appends.into_iter().zip([Timestamp(19), Timestamp(20)]) {
                rebound.push(append.rebind_order(
                    &request, true, &reads, frame(3, Some(predecessor), 20), Timestamp(20), head, &state.head().meta, tx_basis, &claims, &memory,
                ).unwrap().map(|moved| moved.checked_after(state.head()).unwrap().0.position()));
            }
            assert_eq!(rebound, [None, Some(3)]);
        }
    }

    #[tokio::test]
    async fn a_claimed_write_that_moves_to_an_earlier_time_sees_the_row_that_begins_between_the_two() {
        use {rtdb_domain::claim::footprint::{ClaimFootprint, ClaimRegion}, rtdb_value::time::Interval};
        use crate::transact::Guard;
        use rtdb_tx_contract::valid_time::ValidTime;

        struct Read(ClaimEvidence);
        impl ClaimVerifier for Read {
            fn verify(&self, _: &Claim) -> Result<ClaimEvidence> { Ok(self.0.clone()) }
        }

        let (_store, buffers, memory, mut state) = setup();
        let frame = |position, predecessor, at| Frame::at(Version(position))
            .granted(crate::transact::GrantedTime { predecessor, request: crate::system_time::TimeReq::Observed(at), lead: None })
            .with_census_moment(Timestamp(at)).with_witnessed_lower(Timestamp(at));
        let mut later = put_doc(1, 1);
        let [RowEffect::Put { rows, .. }] = later.then.rows.as_mut_slice() else { panic!("a put") };
        rows[0].valid = Some(ValidTime::Literal(Interval::new(Timestamp(25), Timestamp::MAX).unwrap()));
        let first = DecisionContext::for_write(frame(1, None, 10), Timestamp(10), WriteContext::new(&[], &NoClaims, None));
        let Dispatched::Decided(prepared) = decide_all(&state, &buffers, &memory, &Request::Write(Box::new(later)), first).await.unwrap()
        else { panic!("the write appends") };
        state.apply(1, prepared.into_record()).unwrap();

        let table = TableRef::new("public", "docs");
        let iid = state.head().snapshot().row_iid(&table, &EntityId::Integer(1), None).unwrap();
        let claims = Read(ClaimEvidence {
            basis: state.cut().basis, footprint: ClaimFootprint::from_regions([ClaimRegion::Row { table, iid, standing: true }]),
            binding: Default::default(), live_at: None, valid_at: Some(Timestamp(30)),
        });
        let mut request = put_doc(3, 3);
        request.guards.push(Guard::Unchanged(Claim::from_bytes(vec![1])));
        let context = DecisionContext::for_write(frame(2, Some(Timestamp(10)), 40), Timestamp(40), WriteContext::new(&[], &claims, None));
        let mut admission = Admission::read(&memory).unwrap();
        let keys = read_keys(state.head(), &Request::Write(Box::new(request.clone())), None).unwrap();
        let mut reads = prefetch(state.head(), &buffers, &keys, state.cut(), &mut admission).await.unwrap();
        let mut appends = Vec::new();
        while appends.len() < 2 {
            match dispatch_request(state.head(), &memory, &reads, &Request::Write(Box::new(request.clone())), context).unwrap() {
                Dispatched::NeedReads(more) =>
                    reads.merge(prefetch(state.head(), &buffers, &more, state.cut(), &mut admission).await.unwrap()).unwrap(),
                Dispatched::Decided(append) =>
                    appends.push(append.into_rebindable(&request, state.head(), &reads).unwrap().expect("a plain put can move")),
                _ => panic!("the row that began at 25 stood at 30 and stands at 40"),
            }
        }
        let other = DecisionContext::for_write(frame(2, Some(Timestamp(10)), 20), Timestamp(20), WriteContext::new(&[], &NoClaims, None));
        let Dispatched::Decided(prepared) = decide_all(&state, &buffers, &memory, &Request::Write(Box::new(put_doc(2, 2))), other).await.unwrap()
        else { panic!("the write appends") };
        state.apply(2, prepared.into_record()).unwrap();

        let (head, tx_basis) = (state.cut(), state.head().snapshot().tx_basis());
        let mut moved = Vec::new();
        for (append, at) in appends.into_iter().zip([21, 26]) {
            moved.push(append.rebind_order(
                &request, true, &reads, frame(3, Some(Timestamp(20)), at), Timestamp(at), head, &state.head().meta, tx_basis, &claims, &memory,
            ).unwrap().is_some());
        }
        assert_eq!(moved, [false, true]);
    }

    /// A follower holds no configuration (its state keeps the default bound): it replays the deadline the leader's record
    /// stated and holds the same ledger entry.
    #[tokio::test]
    async fn a_follower_replays_the_stated_deadline_without_the_leader_s_configuration() {
        use crate::transact::{CatalogEffect, Declaration, EntryBatch, TransactionRecord};
        use rtdb_storage_encoding::coord::EraseBy;

        let (_store, buffers, memory, state) = setup();
        let mut leader = state.clone().with_legal_erasure_bound(std::time::Duration::from_secs(60));
        let mut follower = state;
        let mut first = put_doc(31, 42);
        first.then.catalog.push(CatalogEffect::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable });
        let claims = NoClaims;
        for (position, time, write) in [(1u64, 10i64, first), (2, 20, erase_doc(33, 42))] {
            let frame = Frame::at(Version(position)).granted(crate::transact::GrantedTime { predecessor: leader.cut().predecessor_time(), request: crate::system_time::TimeReq::Observed(time), lead: None }).with_census_moment(Timestamp(time)).with_witnessed_upper(Timestamp(time));
            let Dispatched::Decided(prepared) = decide_all(
                &leader, &buffers, &memory, &Request::Write(Box::new(write)),
                DecisionContext::for_write(frame, Timestamp(time), WriteContext::new(&[], &claims, None)),
            ).await.unwrap() else {
                panic!("the write appends");
            };
            let entry = prepared.entry().unwrap();
            let Some(EntryBatch::Application(replayed)) = EntryBatch::read(&entry).unwrap() else { panic!("the entry holds a transaction") };
            leader.apply(position, prepared.into_record()).unwrap();
            follower.apply(position, TransactionRecord::Tx(replayed)).unwrap();
        }
        assert_eq!(leader.head().meta.erase_by(2), EraseBy::Due(Timestamp(20 + 60_000_000)));
        assert_eq!(follower.head().meta.erase_by(2), leader.head().meta.erase_by(2));
    }
}
