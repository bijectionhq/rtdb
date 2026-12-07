//! The single exhaustive dispatch over the closed [`crate::request::Request`] enum.
//!
//! Each arm dispatches to a pure decider beside the state it decides over:
//! - `Write` and `Source` in `rtdb-tx`
//! - `Erasure` in `rtdb-reclaim` (passed only `PendingEraseState`)
//! - `Publication` in `rtdb-fold-persisted` (passed only `PublicationView`)

use std::time::Duration;

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_fold_persisted::store::MAX_ORDERED_DERIVE_WORK;
use rtdb_keys::claims::ClaimVerifier;
use rtdb_value::{
    coord::{Cut as Basis, Version},
    error::Result,
    timestamp::Timestamp,
};

use crate::{
    request::{PublicationDecision, PublicationView, Request},
    transact::{
        ADAPTER_RECEIPT_RETENTION, Frame, ScopedTransact,
        decide::{Decision as TxDecision, decide_request, erasure::decide_erasure, source::decide_source},
        state::{Input, View},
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
    pub pending_erasure: Option<Basis>,
    pub write: WriteContext<'a>,
    pub compaction_horizon: Timestamp,
}

impl<'a> DecisionContext<'a> {
    pub fn for_write(frame: Frame, now: Timestamp, write: WriteContext<'a>) -> Self {
        Self {
            frame,
            now,
            pending_erasure: None,
            write,
            compaction_horizon: Timestamp::MIN,
        }
    }

    pub fn for_kernel(frame: Frame, now: Timestamp, compaction_horizon: Timestamp, claims: &'a dyn ClaimVerifier) -> Self {
        Self {
            frame,
            now,
            pending_erasure: None,
            write: WriteContext::new(&[], claims, None),
            compaction_horizon,
        }
    }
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
                workload: None,
                funding: None,
                timed_store: None,
                derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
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
            decide_erasure(view, context.pending_erasure, erasure, context.frame, context.now)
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
    use rtdb_fold_core::erase_mask::LedgerMark;
    use rtdb_fold_persisted::{
        meta::FoldMeta,
        pages::PageCache,
        persisted::prefetch,
        table_catalog::Admission,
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
            Cell, Declaration, HeadState, Op, PipelineDecision, Row, Transact, TransactPipeline,
            TransactState, TransactionRecord, Window,
        },
        transaction_api::settlement::Outcome,
    };

    struct NoClaims;

    impl ClaimVerifier for NoClaims {
        fn verify(&self, _claim: &Claim) -> Result<ClaimEvidence> {
            Err(Anomaly::new(AnomalyCategory::Conflict, "test/no-claim", "no claim"))
        }
    }

    fn setup() -> (Arc<dyn ObjectStore>, Arc<BufferPool>, Arc<MemoryBudget>, TransactPipeline) {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, &rtdb_testkit::TestHostClock));
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([1; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_testkit::keys::lineage_keys(),
        );
        let pipeline = TransactPipeline::new(TransactState::new(head, Arc::clone(&memory)), 8).unwrap();
        (store, buffers, memory, pipeline)
    }

    async fn decide_all(
        pipeline: &mut TransactPipeline,
        buffers: &Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
        request: &Request,
        context: DecisionContext<'_>,
    ) -> Result<PipelineDecision> {
        let (head, keys) = pipeline.read_keys_for(request, context.write.authority)?;
        let cut = head.cut();
        let mut admission = Admission::read(memory)?;
        let mut reads = prefetch(&head, buffers, &keys, cut, &mut admission).await?;
        loop {
            match pipeline.decide_kernel(request, &reads, context)? {
                PipelineDecision::NeedReads(more) => {
                    reads.merge(prefetch(&head, buffers, &more, cut, &mut admission).await?)?;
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
                    custody_group: None,
                    protected_columns: Vec::new(),
                    custody_payload: None,
                    cells: StructFields::from([("v".into(), Cell::Value(Value::Integer(id)))]),
                }],
                if_absent: false,
            }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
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
        let (_store, buffers, memory, mut pipeline) = setup();
        let claims = NoClaims;

        // 1. Write arm: put a row and declare the table erasable.
        let put_req = Request::Write(Box::new(put_doc(1, 42)));
        assert_eq!(put_req.kind(), RequestKind::Write);
        let frame1 = Frame::at(Version(1)).granted(Ok(Timestamp(10))).with_commit_ts(Timestamp(10));
        let PipelineDecision::Append { position: 1, record } =
            decide_all(&mut pipeline, &buffers, &memory, &put_req, DecisionContext::for_write(frame1, Timestamp(10), WriteContext::new(&[], &claims, None)))
                .await
                .unwrap()
        else {
            panic!("write should append");
        };
        assert!(TransactionRecord::decode(&record).is_ok());
        let receipts = pipeline.acknowledge(1).unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].outcome, Outcome::Then);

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
        let PipelineDecision::Append { position: 2, record } =
            decide_all(&mut pipeline, &buffers, &memory, &bind_req, DecisionContext::for_kernel(frame2, Timestamp(20), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("source bind should append");
        };
        assert!(TransactionRecord::decode(&record).is_ok());
        let receipts = pipeline.acknowledge(2).unwrap();
        assert_eq!(receipts[0].outcome, Outcome::Then);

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
        let PipelineDecision::Append { position: 3, record } =
            decide_all(&mut pipeline, &buffers, &memory, &non_erasable_req, DecisionContext::for_kernel(frame3, Timestamp(30), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("non-erasable refusal should append a receipted refusal");
        };
        assert!(TransactionRecord::decode(&record).is_ok());
        let receipts = pipeline.acknowledge(3).unwrap();
        assert!(matches!(&receipts[0].outcome, Outcome::Refused { error } if error.code == NOT_ERASABLE));

        // Retry of the refused erase replays the durable refusal receipt, and a different body conflicts.
        let frame4_unused = Frame::at(Version(4)).granted(Ok(Timestamp(35))).with_commit_ts(Timestamp(35));
        let PipelineDecision::Answer(replayed) =
            decide_all(&mut pipeline, &buffers, &memory, &non_erasable_req, DecisionContext::for_kernel(frame4_unused, Timestamp(35), Timestamp::MIN, &claims))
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
        let conflict = decide_all(&mut pipeline, &buffers, &memory, &conflicting, DecisionContext::for_kernel(frame4_unused, Timestamp(35), Timestamp::MIN, &claims))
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
        let PipelineDecision::Append { position: 4, .. } =
            decide_all(&mut pipeline, &buffers, &memory, &unknown_req, DecisionContext::for_kernel(frame4, Timestamp(40), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("unknown-table erase should append a receipted refusal");
        };
        let receipts = pipeline.acknowledge(4).unwrap();
        assert!(matches!(&receipts[0].outcome, Outcome::Refused { error } if error.code == UNKNOWN_TABLE));

        // Declare erasable, then erase applies with Pending erasure receipt, and a second erase while pending is Busy.
        let decl_req = Request::Write(Box::new(declare_erasable(5)));
        let frame5 = Frame::at(Version(5)).granted(Ok(Timestamp(50))).with_commit_ts(Timestamp(50));
        assert!(matches!(
            decide_all(&mut pipeline, &buffers, &memory, &decl_req, DecisionContext::for_write(frame5, Timestamp(50), WriteContext::new(&[], &claims, None)))
                .await
                .unwrap(),
            PipelineDecision::Append { position: 5, .. }
        ));
        pipeline.acknowledge(5).unwrap();

        let erase_req = Request::Erasure(ErasureRequest::entities(
            vec![6; 16],
            table.clone(),
            vec![EntityId::Integer(42)],
            Some([8; 32]),
            true,
        ));
        let frame6 = Frame::at(Version(6)).granted(Ok(Timestamp(60))).with_commit_ts(Timestamp(60));
        let PipelineDecision::Append { position: 6, record } =
            decide_all(&mut pipeline, &buffers, &memory, &erase_req, DecisionContext::for_kernel(frame6, Timestamp(60), Timestamp::MIN, &claims))
                .await
                .unwrap()
        else {
            panic!("erasable erase should append");
        };
        assert!(TransactionRecord::decode(&record).is_ok());
        let receipts = pipeline.acknowledge(6).unwrap();
        assert_eq!(receipts[0].outcome, Outcome::Then);
        assert_eq!(receipts[0].erasure, Some(rtdb_reclaim::erase::settlement::Erasure::Pending));

        let blocked = Request::Erasure(ErasureRequest::entities(
            vec![7; 16],
            table,
            vec![EntityId::Integer(43)],
            Some([8; 32]),
            true,
        ));
        let frame7 = Frame::at(Version(7)).granted(Ok(Timestamp(70))).with_commit_ts(Timestamp(70));
        let busy = decide_all(&mut pipeline, &buffers, &memory, &blocked, DecisionContext::for_kernel(frame7, Timestamp(70), Timestamp::MIN, &claims))
            .await
            .unwrap_err();
        assert_eq!(busy.code, "rtdb/erasure-pending");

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
        let pub_req = Request::Publication(PublicationRequest::new(above_horizon, LedgerMark::default()));
        assert_eq!(pub_req.kind(), RequestKind::Publication);
        let horizon_err = decide_all(&mut pipeline, &buffers, &memory, &pub_req, DecisionContext::for_kernel(frame7, Timestamp(70), Timestamp(50), &claims))
            .await
            .unwrap_err();
        assert_eq!(horizon_err.code, "rtdb/horizon-above-holds");
    }
}
