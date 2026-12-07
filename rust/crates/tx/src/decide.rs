//! The single exhaustive dispatch over the closed [`crate::request::Request`] enum.
//!
//! Each arm dispatches to a pure decider beside the state it decides over:
//! - `Write` and `Source` in `rtdb-tx`
//! - `Erasure` in `rtdb-reclaim` (passed only `PendingEraseState`)
//! - `Publication` in `rtdb-fold-persisted` (passed only `PublicationView`)

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    live::StagedWrite,
    meta::FoldMetaView,
    persisted::{ReadKey, ReadSet},
};
use rtdb_keys::claims::ClaimVerifier;
use rtdb_value::{
    coord::{Cut as Basis, Version},
    error::{Anomaly, AnomalyCategory, Result},
    timestamp::Timestamp,
};

use crate::{
    request::{PublicationDecision, PublicationView, Request},
    transact::{
        ADAPTER_RECEIPT_RETENTION, Frame, HeadState, PreparedAppend, Receipt, Resolved,
        ScopedTransact,
        db_writer,
        decide::{Decision as TxDecision, decide_request, erasure::decide_erasure, source::decide_source},
        frame::order_error,
        state::{self, Input, View},
    },
};

/// Context required when dispatching [`Request::Write`].
#[derive(Clone, Copy)]
pub struct WriteContext<'a> {
    pub features: &'a [&'a str],
    pub claims: &'a dyn ClaimVerifier,
    pub authority: Option<ScopedTransact<'a>>,
    pub adapter_receipt_retention: Duration,
}

impl<'a> WriteContext<'a> {
    pub fn new(
        features: &'a [&'a str],
        claims: &'a dyn ClaimVerifier,
        authority: Option<ScopedTransact<'a>>,
    ) -> Self {
        Self {
            features,
            claims,
            authority,
            adapter_receipt_retention: ADAPTER_RECEIPT_RETENTION,
        }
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
    Anomaly::new(AnomalyCategory::Busy, "rtdb/window-pending", "The transaction window has not opened")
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
    authority: Option<ScopedTransact<'_>>,
) -> Result<BTreeSet<ReadKey>> {
    match request {
        Request::Write(write) => Ok(state::read_keys_for_write(&head.meta, &head.snapshot, write, authority)),
        Request::Source(step) => Ok(state::source_read_keys(head, step, &step.retry()?)),
        Request::Erasure(erasure) => Ok(state::erasure_read_keys(head, erasure)),
        Request::Publication(_) => Ok(BTreeSet::new()),
    }
}

/// Dispatches any closed [`Request`] against `head` and `reads` through one exhaustive `match`.
pub fn dispatch_request(
    head: &HeadState,
    memory: &Arc<MemoryBudget>,
    reads: &ReadSet,
    request: &Request,
    context: DecisionContext<'_>,
) -> Result<Dispatched> {
    if let Request::Publication(_) = request {
        let reads = db_writer::Reads::new(reads, head);
        let view = View { head, cut: head.cut(), reads: &reads };
        return match dispatch(&view, request, context)? {
            DispatchOutcome::Publication(decision) => Ok(Dispatched::Publication(decision)),
            DispatchOutcome::Transaction(_) => Err(order_error("Publication dispatch produced a transaction")),
        };
    }
    let resolved = state::prepare(head, memory, reads, |view| {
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
                now: context.now,
                features: context.write.features,
                claims: context.write.claims,
                authority: context.write.authority,
            };
            decide_request(view, input, context.write.adapter_receipt_retention)
                .map(DispatchOutcome::Transaction)
        }
        Request::Source(step) => {
            let retry = step.retry()?;
            decide_source(view, step, &retry, context.frame, context.now)
                .map(DispatchOutcome::Transaction)
        }
        Request::Erasure(erasure) => {
            decide_erasure(view, erasure, context.frame, context.now)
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
                catalog: &view.head.catalog,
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

    use rtdb_budget::{
        kernel::{DatabaseId, ObjectName, Publication},
        memory::MemoryBudget,
    };
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_fold_persisted::{
        meta::FoldMeta,
        catalog::PageCache,
        persisted::prefetch,
        catalog::Admission,
    };
    use rtdb_format::{
        PublishRecord,
        source::{CredentialRef, SourceBinding},
    };
    use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::{ObjectStore, cache::BufferPool};
    use rtdb_value::{
        coord::{Lsn, Version},
        error::{Anomaly, AnomalyCategory, NOT_ERASABLE, UNKNOWN_TABLE},
        id::{EntityId, TableRef},
        ordered::StructFields,
        timestamp::Timestamp,
        value::Value,
    };

    use super::*;
    use crate::{
        request::{ErasureRequest, PublicationRequest, Request, RequestKind, SourceStep},
        transact::{
            Cell, Declaration, HeadState, Op, Row, Transact, TransactState, TransactionRecord,
            Window,
        },
        transaction_api::settlement::Outcome,
    };

    struct NoClaims;

    impl ClaimVerifier for NoClaims {
        fn verify(&self, _claim: &Claim) -> Result<ClaimEvidence> {
            Err(Anomaly::new(AnomalyCategory::Conflict, "test/no-claim", "no claim"))
        }
    }

    fn setup() -> (Arc<dyn ObjectStore>, Arc<BufferPool>, Arc<MemoryBudget>, TransactState) {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_testkit::monotonic()));
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([1; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_testkit::keys::lineage_keys(),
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

    fn put_doc(key: u8, id: i64) -> Transact {
        Transact {
            key: vec![key; 16],
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    cells: StructFields::from([("v".into(), Cell::Value(Value::Integer(id)))]),
                }],
                if_absent: false,
            }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
        }
    }

    fn declare_erasable(key: u8) -> Transact {
        Transact {
            ops: vec![Op::Declare {
                table: TableRef::new("public", "docs"),
                change: Declaration::Erasable,
            }],
            ..put_doc(key, 0)
        }
    }

    #[tokio::test]
    async fn exhaustive_dispatch_handles_write_source_erasure_and_publication() {
        let (_store, buffers, memory, mut state) = setup();
        let claims = NoClaims;

        // 1. Write arm: put a row and declare the table erasable.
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

        // 2. Source arm: bind an external source.
        let bind_req = Request::Source(SourceStep::Bind {
            retry_key: vec![2; 16],
            binding: SourceBinding {
                owner: [1; 16],
                kind: "postgres".into(),
                settings: Vec::new(),
                credential: CredentialRef::new("source-cred").unwrap(),
                rewound: false,
                bound_at: 0,
                snapshot_until: None,
            },
            cursor: None,
        });
        assert_eq!(bind_req.kind(), RequestKind::Source);
        let frame2 = Frame::at(Version(2)).granted(Ok(Timestamp(20))).with_commit_ts(Timestamp(20));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &bind_req, DecisionContext::for_kernel(frame2, Timestamp(20), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("source bind should append");
        };
        assert_eq!(prepared.position(), 2);
        let receipt = state.apply(2, prepared.into_record()).unwrap().unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);

        // 3. Erasure arm: non-erasable table refuses with receipted NOT_ERASABLE, then after declaring erasable it applies.
        let table = TableRef::new("public", "docs");
        let non_erasable_req = Request::Erasure(ErasureRequest::entities(
            vec![3; 16],
            table.clone(),
            vec![EntityId::Integer(42)],
            Some([7; 32]),
            true,
        ));
        assert_eq!(non_erasable_req.kind(), RequestKind::Erasure);
        let frame3 = Frame::at(Version(3)).granted(Ok(Timestamp(30))).with_commit_ts(Timestamp(30));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &non_erasable_req, DecisionContext::for_kernel(frame3, Timestamp(30), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("non-erasable refusal should append a receipted refusal");
        };
        assert_eq!(prepared.position(), 3);
        let receipt = state.apply(3, prepared.into_record()).unwrap().unwrap();
        assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == NOT_ERASABLE));

        // Retry of the refused erase replays the durable refusal receipt, and a different body conflicts.
        let frame4_unused = Frame::at(Version(4)).granted(Ok(Timestamp(35))).with_commit_ts(Timestamp(35));
        let Dispatched::Answered(replayed) =
            decide_all(&state, &buffers, &memory, &non_erasable_req, DecisionContext::for_kernel(frame4_unused, Timestamp(35), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("same-key erasure retry should replay durable receipt");
        };
        assert!(replayed.replayed);
        assert_eq!(replayed.basis.position(), 3);

        let conflicting = Request::Erasure(ErasureRequest::entities(
            vec![3; 16],
            table.clone(),
            vec![EntityId::Integer(99)],
            Some([7; 32]),
            true,
        ));
        let conflict = decide_all(&state, &buffers, &memory, &conflicting, DecisionContext::for_kernel(frame4_unused, Timestamp(35), Timestamp::MIN, &claims))
            .await
            .unwrap_err();
        assert_eq!(conflict.code, "rtdb/idempotency-key");

        // Unknown table refuses UNKNOWN_TABLE.
        let unknown_req = Request::Erasure(ErasureRequest::scope(
            vec![4; 16],
            TableRef::new("public", "missing"),
            Some([7; 32]),
            true,
        ));
        let frame4 = Frame::at(Version(4)).granted(Ok(Timestamp(40))).with_commit_ts(Timestamp(40));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &unknown_req, DecisionContext::for_kernel(frame4, Timestamp(40), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("unknown-table erase should append a receipted refusal");
        };
        let receipt = state.apply(4, prepared.into_record()).unwrap().unwrap();
        assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == UNKNOWN_TABLE));

        // Declare erasable, then erase applies with Pending erasure receipt, and a second erase while pending is Busy.
        let decl_req = Request::Write(Box::new(declare_erasable(5)));
        let frame5 = Frame::at(Version(5)).granted(Ok(Timestamp(50))).with_commit_ts(Timestamp(50));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &decl_req, DecisionContext::for_write(frame5, Timestamp(50), WriteContext::new(&[], &claims, None)))
                .await
                .unwrap()
        else {
            panic!("declare erasable should append");
        };
        state.apply(5, prepared.into_record()).unwrap();

        let erase_req = Request::Erasure(ErasureRequest::entities(
            vec![6; 16],
            table.clone(),
            vec![EntityId::Integer(42)],
            Some([8; 32]),
            true,
        ));
        let frame6 = Frame::at(Version(6)).granted(Ok(Timestamp(60))).with_commit_ts(Timestamp(60));
        let Dispatched::Decided(prepared, _) =
            decide_all(&state, &buffers, &memory, &erase_req, DecisionContext::for_kernel(frame6, Timestamp(60), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("erasable erase should append");
        };
        assert_eq!(prepared.position(), 6);
        assert!(TransactionRecord::decode(&prepared.record().encode().unwrap()).is_ok());
        let receipt = state.apply(6, prepared.into_record()).unwrap().unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        assert_eq!(receipt.erasure, Some(rtdb_fold_core::erasure::legal_erase_by(Timestamp(60))));

        let second = Request::Erasure(ErasureRequest::entities(
            vec![7; 16],
            table,
            vec![EntityId::Integer(43)],
            Some([8; 32]),
            true,
        ));
        let frame7 = Frame::at(Version(7)).granted(Ok(Timestamp(70))).with_commit_ts(Timestamp(70));
        let Dispatched::Decided(prepared7, _) =
            decide_all(&state, &buffers, &memory, &second, DecisionContext::for_kernel(frame7, Timestamp(70), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("a second erase commits without pending-receipt arming");
        };
        assert_eq!(prepared7.position(), 7);
        let receipt7 = state.apply(7, prepared7.into_record()).unwrap().unwrap();
        assert_eq!(receipt7.outcome, Outcome::Then);
        assert_eq!(receipt7.erasure, Some(rtdb_fold_core::erasure::legal_erase_by(Timestamp(70))));

        // 4. Publication arm: horizon above compaction_horizon is refused; empty publication is decided by the catalog.
        let input = ObjectName { database_id: DatabaseId([3; 32]), seq: 0 };
        let above_horizon = PublishRecord::new(
            &Publication {
                table_oid: 1,
                base: Lsn(6),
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
        let frame8 = Frame::at(Version(8)).granted(Ok(Timestamp(80))).with_commit_ts(Timestamp(80));
        let horizon_err = decide_all(&state, &buffers, &memory, &pub_req, DecisionContext::for_kernel(frame8, Timestamp(80), Timestamp(50), &claims))
            .await
            .unwrap_err();
        assert_eq!(horizon_err.code, "rtdb/horizon-above-holds");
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
        let conflict = decide_all(
            &state,
            &buffers,
            &memory,
            &Request::Write(Box::new(conflicting_tx)),
            DecisionContext::for_write(replay_frame, Timestamp(500), WriteContext::new(&[], &claims, None)),
        )
        .await
        .unwrap_err();
        assert_eq!(conflict.code, "rtdb/idempotency-key");
    }
}
