//! Passive simulation controls on the installed writer. Losing tenure after a
//! command refuses the observation, without undoing any ordered effects.

use std::sync::Arc;
use rtdb_cell_records::records::ServingScope;
use rtdb_typed::{
    instant::{Edit, Op, Sample},
    model::{ColumnDef, ColumnType, TableDef, TableName, ValidMode},
    submit::{Evidence, Mutation, Submit, SubmitSeal},
};
use rtdb_value::{
    error::{Anomaly, Result}, labels::DecisionVisibility, retry_identity::RetryIdentity, timestamp::Timestamp,
};

use super::{Seat, Seats};

fn history_table() -> TableName {
    TableName::new("app", "packed_history").expect("fixed simulation table")
}

fn put(id: &[u8], at: u8) -> Mutation {
    Mutation::InstantSeries(Edit {
        table: history_table(), place: b"public".to_vec(), series_id: id.to_vec(),
        key_payload: id.to_vec(), label: b"public".to_vec(),
        op: Op::Put(Sample {
            at_micros: i64::from(at), value: vec![at], label: b"public".to_vec(), units: Default::default(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    })
}

async fn submit(seat: &Seat, retry: u8, ops: Vec<Mutation>) -> Result<(u64, i64)> {
    let writer = seat.writer();
    let binding = writer.adapter_writer().await?;
    let request = Submit {
        fence_lineage: None, database_id: binding.db_log.bytes(),
        retry_key: RetryIdentity::perpetual([retry; 16])?, guards: vec![], ops, alternative: None, within: None,
    };
    let (receipt, _) = writer.adapter_submit(binding.epoch, [14; 32], request,
        SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await?;
    if !matches!(receipt.adapter, Some(Evidence::Applied { .. })) {
        return Err(Anomaly::from_code(rtdb_writer::errors::MISSING_RECEIPT,
            format!("Expected applied instant batch {retry}, got {:?}", receipt.adapter)));
    }
    Ok((receipt.basis.position(), receipt.system_time.0))
}

impl Seats {
    async fn physical_seat(&self, scope: &ServingScope) -> Result<Arc<Seat>> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        self.observed_seat(scope, &seat).await?;
        Ok(seat)
    }

    pub async fn simulated_pair(&self, scope: &ServingScope)
        -> Result<tokio::sync::oneshot::Receiver<rtdb_writer::writer::PairArrival>>
    {
        let seat = self.physical_seat(scope).await?;
        let arrival = seat.writer().simulated_pair().await?;
        self.observed_seat(scope, &seat).await?;
        Ok(arrival)
    }

    /// The cold image actually opened by this writer, before any subsequent persistence.
    pub async fn simulated_opened_checkpoint(&self, scope: &ServingScope) -> Result<Option<(u64, [u8; 32])>> {
        let seat = self.physical_seat(scope).await?;
        let root = seat.writer().status().opened_checkpoint;
        self.observed_seat(scope, &seat).await?;
        Ok(root)
    }

    /// A fresh key-only fixture reaches the writer's durable registration.
    /// Drop the operation on entry to the arm future, before polling the reporter.
    pub async fn simulated_interrupt_registration(
        &self, scope: &ServingScope, id: logkeeper_contract::SegmentId,
    ) -> Result<()> {
        let seat = self.physical_seat(scope).await?;
        let segment = self.observed_seat(scope, &seat).await?;
        let db = scope.r#ref.database_id.0;
        let reporter = self.databases.opener().due_reporter().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Missing writer collection reporter")
        })?;
        let records = self.databases.collection().simulated_records();
        let (hit, reached) = tokio::sync::oneshot::channel();
        let (_hold, release) = tokio::sync::oneshot::channel::<()>();
        let registration = rtdb_writer::flush::register_segment_for_collection(
            &records, db, id, segment.genesis.base, seat.writer().watch_applied().position(), async move {
                let _ = hit.send(());
                let _ = release.await;
                reporter.arm_erase_collection(db).await
            },
        );
        tokio::select! {
            biased;
            result = registration => {
                result?;
                return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Registration escaped the arm cut"));
            }
            result = reached => result.map_err(|_| {
                Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "Registration missed the arm cut")
            })?,
        }
        self.observed_seat(scope, &seat).await?;
        Ok(())
    }

    /// Only the ordinary Collect pass records this observation on this node.
    pub fn simulated_live_registration(&self, scope: &ServingScope) -> Option<logkeeper_contract::SegmentId> {
        self.databases.collection().simulated_live_registration(scope.r#ref.database_id.0)
    }

    /// Keep a reader of this exact journal revision across later confirmations.
    /// No recovery or pruning runs on this path.
    pub async fn simulated_lease_reader(
        &self, scope: &ServingScope,
    ) -> Result<(rtdb_log::Witnessed, impl Fn(rtdb_log::Witnessed) -> bool + use<>)> {
        let seat = self.physical_seat(scope).await?;
        let log = self.log(scope.r#ref.database_id);
        let leases = self.databases.collection().simulated_records().retired_key_leases(log.database()).await?;
        let now = rtdb_log::KeeperTime::new(&log).witness().await?;
        self.observed_seat(scope, &seat).await?;
        Ok((now, move |at| leases.holds_unbounded(at)))
    }

    pub async fn simulated_leases(
        &self, scope: &ServingScope, ids: &[logkeeper_contract::SegmentId],
    ) -> Result<(Vec<(rtdb_log::SegmentKeyState, bool)>, Option<rtdb_log::WitnessedDeadline>)> {
        use rtdb_reclaim_ledger::collection::LeaseScope;
        let seat = self.physical_seat(scope).await?;
        let log = self.log(scope.r#ref.database_id);
        let leases = self.databases.collection().simulated_records().retired_key_leases(log.database()).await?;
        let mut states = Vec::new();
        for &id in ids {
            let pending = leases.pending_segments.contains(&uuid::Uuid::from_u128(id.0));
            states.push((log.segment_key_state(&log.db, id).await, pending));
        }
        let wait = leases.entries.iter().find(|entry| entry.scope == LeaseScope::Unbounded)
            .map(|entry| entry.lease_deadline);
        self.observed_seat(scope, &seat).await?;
        Ok((states, wait))
    }

    /// Read the adapter's existing Home receipt. Unknown is not proof of non-execution.
    pub async fn simulated_receipt(
        &self, scope: &ServingScope, namespace: [u8; 32], retry: &RetryIdentity, fingerprint: [u8; 32],
    ) -> Result<Option<rtdb_tx::transact::Receipt>> {
        let seat = self.physical_seat(scope).await?;
        let key = rtdb_typed::submit::receipt_key(&namespace, retry);
        let result = seat.writer().anchored_receipt(
            &key, None, rtdb_value::id::Place::Home, rtdb_tx::transact::ReceiptMatch::AdapterFingerprint(fingerprint),
        ).await;
        self.observed_seat(scope, &seat).await?;
        match result {
            Ok(receipt) if receipt.key == key => Ok(Some(receipt)),
            Ok(_) => Err(Anomaly::from_code(rtdb_writer::errors::MISSING_RECEIPT, "Receipt identity changed")),
            Err(error) if error.code == rtdb_tx::errors::UNKNOWN_TRANSACTION && !error.prior_use_unknown() => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn simulated_unanswered_checkpoint(&self, scope: &ServingScope) -> Result<(u64, [u8; 32])> {
        let seat = self.physical_seat(scope).await?;
        let root = seat.writer().unanswered_checkpoint().await?;
        self.observed_seat(scope, &seat).await?;
        Ok(root)
    }

    pub async fn simulated_persist(&self, scope: &ServingScope) -> Result<(u64, [u8; 32])> {
        let seat = self.physical_seat(scope).await?;
        let root = seat.maintenance().retained_root(None).await?;
        self.observed_seat(scope, &seat).await?;
        Ok(root)
    }

    pub async fn simulated_pack_through(
        &self, scope: &ServingScope, requested: u64, id: &[u8],
    ) -> Result<((u64, [u8; 32]), [Vec<(i64, u64)>; 2])> {
        let seat = self.physical_seat(scope).await?;
        let raised = seat.writer().raise_floor(requested).await?;
        if raised.floor.position != requested {
            return Err(Anomaly::from_code(rtdb_writer::errors::FLOOR_UNREAD,
                format!("Requested floor {requested}, observed {}", raised.floor.position)));
        }
        let maintenance = seat.maintenance();
        maintenance.retained_root(None).await?;
        let older = self.capture_instants(&seat, id).await?;
        let (_, before, slots, _) = self.simulated_physical(scope).await?;
        maintenance.compact_once(self.databases.jobs()).await?;
        let root = maintenance.retained_root(None).await?;
        let (_, after, retained, _) = self.simulated_physical(scope).await?;
        if (before, slots, after, retained) != (2, 4, 1, 4) {
            return Err(Anomaly::from_code(rtdb_database::errors::ANSWER_EGRESS,
                format!("Expected two blocks packed into one while holding the page, got {before}/{slots} then {after}/{retained}")));
        }
        let newer = self.capture_instants(&seat, id).await?;
        let current = newer.await?;
        let original = older.await?;
        self.observed_seat(scope, &seat).await?;
        Ok((root, [original, current]))
    }

    pub async fn simulated_restore(&self, scope: &ServingScope, micros: i64) -> Result<(i64, u64, [u8; 32])> {
        let seat = self.physical_seat(scope).await?;
        let restored = seat.maintenance().restore_to(Timestamp(micros)).await?;
        self.observed_seat(scope, &seat).await?;
        Ok((restored.cap.0, restored.at, restored.root))
    }

    async fn witness_generation(&self, scope: &ServingScope) -> Result<u64> {
        let custody = self.databases.opener().buffers().object_store().ephemeral_custody();
        Ok(custody.fence(scope.r#ref.database_id.0).await?.generation)
    }

    pub async fn simulated_physical(&self, scope: &ServingScope) -> Result<(u64, usize, usize, u64)> {
        let seat = self.physical_seat(scope).await?;
        let head = seat.maintenance().applied_head().await?;
        let mut blocks = 0;
        let mut slots = 0;
        let table = history_table().table_ref();
        for (key, store) in &head.instant_series().series {
            if key.table != table { continue; }
            blocks += store.blocks().len();
            slots += store.blocks().iter().map(|block| block.row_count).sum::<usize>();
        }
        let generation = self.witness_generation(scope).await?;
        self.observed_seat(scope, &seat).await?;
        Ok((head.applied_version().0, blocks, slots, generation))
    }

    pub async fn simulated_purge_answers(&self, scope: &ServingScope) -> Result<u64> {
        let seat = self.physical_seat(scope).await?;
        self.databases.collection().purge_simulated_answers(scope.r#ref.database_id.0).await?;
        let generation = self.witness_generation(scope).await?;
        self.observed_seat(scope, &seat).await?;
        Ok(generation)
    }

    /// Submit both edits to the same writer without awaiting the first receipt.
    /// The caller checks actual batching from the two returned exact openings.
    pub async fn simulated_instants(
        &self, scope: &ServingScope, id: &[u8],
    ) -> Result<[(Submit, rtdb_tx::transact::Receipt, rtdb_log::sealed_frame::SealedFrame); 2]> {
        let seat = self.physical_seat(scope).await?;
        let define = Mutation::Define(TableDef {
            table: history_table(), valid_mode: ValidMode::Instant, indexes: Vec::new(),
            expires: false, place_by: None, domain: None,
            columns: ["value", "label"].into_iter().map(|name| ColumnDef {
                name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
            }).collect(),
        });
        submit(&seat, 1, vec![define]).await?;
        let writer = seat.writer();
        let binding = writer.adapter_writer().await?;
        let send = async |retry: u8, starts: [u8; 2]| {
            let request = Submit {
                fence_lineage: None, database_id: binding.db_log.bytes(),
                retry_key: RetryIdentity::perpetual([retry; 16])?, guards: vec![],
                ops: starts.map(|at| put(id, at)).into(), alternative: None, within: None,
            };
            let (receipt, frame) = writer.adapter_submit(binding.epoch, [14; 32], request.clone(),
                SubmitSeal::Exact, None, DecisionVisibility::unrestricted()).await?;
            let frame = frame.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::MISSING_RECEIPT,
                "The instant edit has no exact opening"))?;
            Ok::<_, Anomaly>((request, receipt, frame))
        };
        let (first, second) = tokio::try_join!(biased; send(2, [20, 40]), send(3, [10, 30]))?;
        self.observed_seat(scope, &seat).await?;
        Ok([first, second])
    }

    /// Keep the original answer behind the real delivery gate until the new
    /// start and replacement have both applied on this same writer.
    pub async fn simulated_correction(&self, scope: &ServingScope, id: &[u8]) -> Result<((u64, i64), Vec<(i64, u64)>)> {
        let seat = self.physical_seat(scope).await?;
        let held = self.capture_instants(&seat, id).await?;
        let stamp = submit(&seat, 4, vec![put(id, 20), put(id, 50)]).await?;
        self.observed_seat(scope, &seat).await?;
        let rows = held.await?;
        self.observed_seat(scope, &seat).await?;
        Ok((stamp, rows))
    }

    pub async fn simulated_instant_rows(&self, scope: &ServingScope, id: &[u8]) -> Result<Vec<(i64, u64)>> {
        let seat = self.physical_seat(scope).await?;
        let held = self.capture_instants(&seat, id).await?;
        self.observed_seat(scope, &seat).await?;
        held.await
    }

    async fn capture_instants<'a>(
        &self, seat: &Seat, id: &'a [u8],
    ) -> Result<impl std::future::Future<Output = Result<Vec<(i64, u64)>>> + 'a> {
        use rtdb_database::{feeds::AdapterReadEvidence, serving::HostedDatabase};
        use rtdb_typed::{filter::{Predicate, ValidSelect}, query::{Answer, Query, Shape}, read::{AdapterOrigin, TypedAnswer}};
        use rtdb_value::labels::ReaderScope;
        use tokio_util::sync::CancellationToken;

        let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&self.databases.opener().settings().memory));
        let query = Query {
            predicate: Predicate {
                table: history_table(), places: [b"public".to_vec()].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::InstantSeries { ids: [id.to_vec()].into(), prefix: None, limit: 8, after: None },
            staged: Default::default(), section_after: None,
        };
        let cancel = CancellationToken::new();
        let (page, delivery) = driver.adapter_read(vec![query], None, AdapterReadEvidence::None,
            &ReaderScope::Unrestricted, &cancel, false).await?;
        Ok(async move {
            let _grant = delivery.grant(&cancel).await?;
            let incomplete = || Anomaly::from_code(rtdb_database::errors::ANSWER_EGRESS,
                "Expected one complete committed instant page for the simulation series");
            let [TypedAnswer { answer: Answer::Rows { rows, resume: None }, .. }] = page.answers.as_slice() else {
                return Err(incomplete());
            };
            rows.iter().map(|(row, origin)| match origin {
                AdapterOrigin::Committed { database: None, position } if row.id == id => Ok((row.valid.from, *position)),
                _ => Err(incomplete()),
            }).collect()
        })
    }
}
