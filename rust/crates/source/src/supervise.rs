//! `SourceSupervisor` **Active Object** — one per running binding inside the writer's serving
//! region, and the sole retry owner (Pass F §1.2, §2, §3.1, M6, M7, M9, M10, M11, M16, D7, X12).

use std::{sync::Arc, time::Duration};

use rtdb_effects::{Entropy, Monotonic, Tick};
use rtdb_observe::Incident;
use rtdb_outbound::NonZeroTimeout;
use rtdb_record_decode::{DecodeContext, DecodeError, Decoder};
use rtdb_source_state::{
    Cursor, Evidence, EvidenceDetail, FrontierFixed, HaltedReason, KafkaSite, OwnedBinding,
    PgSite, RefusalPolicy, SourceBinding, SourceKindId, SourcePhase,
};
use rtdb_tx::ingest::{
    CommittedThrough, IngestBatch, IngestPort, IngestRow, Ingested, QuarantineRow,
    SourceRunHandle, SourceRuntime, UnrunnableReason,
};
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;

use crate::{
    ChangeMapper, SourceFault, SourceKind, SourceKinds, SourceStatus, UpstreamEvent,
    UpstreamReader, owed::supervisor_needs_snapshot_restart,
};

/// Node-level supervision policy supplied by the root (not folded; Pass F §2, M6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SupervisionPolicy {
    pub initial_backoff: NonZeroTimeout,
    pub max_backoff: NonZeroTimeout,
    pub degraded_after: NonZeroTimeout,
    pub final_ack_deadline: NonZeroTimeout,
    pub batch_max_rows: usize,
    pub batch_flush_interval: NonZeroTimeout,
}

impl Default for SupervisionPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: NonZeroTimeout::from_secs(1).unwrap(),
            max_backoff: NonZeroTimeout::from_secs(60).unwrap(),
            degraded_after: NonZeroTimeout::from_secs(30).unwrap(),
            final_ack_deadline: NonZeroTimeout::from_secs(2).unwrap(),
            batch_max_rows: 1024,
            batch_flush_interval: NonZeroTimeout::from_millis(100).unwrap(),
        }
    }
}

/// **Active Object** supervising one running external source binding inside the writer's serving
/// region. Owns the sole `tokio::select!` loop and retry schedule (injected clock + entropy).
pub struct SourceSupervisor {
    database_id: [u8; 16],
    kinds: Arc<SourceKinds>,
    binding: OwnedBinding,
    cursor: Option<Cursor>,
    port: Arc<dyn IngestPort>,
    status: Arc<SourceStatus>,
}

impl SourceSupervisor {
    pub fn new(
        database_id: [u8; 16],
        kinds: Arc<SourceKinds>,
        binding: OwnedBinding,
        cursor: Option<Cursor>,
        port: Arc<dyn IngestPort>,
        status: Arc<SourceStatus>,
    ) -> Self {
        Self {
            database_id,
            kinds,
            binding,
            cursor,
            port,
            status,
        }
    }

    pub async fn run(mut self, cancellation: CancellationToken) {
        let Some(kind) = self.kinds.get(self.binding.kind).cloned() else {
            // M7: uninstalled kind at runtime is a node condition, NEVER a retry loop or durable halt.
            self.status.mark_unrunnable(UnrunnableReason::KindNotInstalled);
            self.kinds.incidents().record(
                Incident::new(
                    "source",
                    "rtdb/source-kind-not-installed",
                    format!("Source kind {} is not installed on this node", self.binding.kind),
                )
                .with_database(format_db_id(self.database_id)),
            );
            return;
        };

        let policy = self.kinds.supervision();
        let mut attempt: u32 = 0;
        let mut transient_since: Option<(Tick, i64)> = None;
        let mut degraded_reported = false;

        loop {
            if cancellation.is_cancelled() {
                return;
            }

            // M9 / X12'''': decide lost-snapshot restart before opening from the single owed-snapshot
            // predicate that SourceKinds::probe also reads.
            if supervisor_needs_snapshot_restart(
                kind.snapshot_resumable(),
                &self.binding,
                self.cursor.as_ref(),
            ) {
                match self.port.restart(self.binding.bound_at).await {
                    Ok(start) => {
                        self.binding.bound_at = start.bound_at;
                        self.binding.frontier = None;
                        self.binding.upstream = None;
                        self.cursor = start.cursor;
                    }
                    Err(err) if err.code == "rtdb/source-rebound" || err.code == "rtdb/source-not-running" => {
                        return;
                    }
                    Err(_) => {
                        let ev = match self.binding.kind {
                            SourceKindId::Postgres => Evidence::pg(PgSite::Session, EvidenceDetail::Transport),
                            SourceKindId::Kafka => Evidence::kafka(KafkaSite::Metadata, EvidenceDetail::Transport),
                        };
                        if self
                            .wait_transient(
                                &cancellation,
                                policy,
                                ev,
                                &mut attempt,
                                &mut transient_since,
                                &mut degraded_reported,
                            )
                            .await
                        {
                            return;
                        }
                        continue;
                    }
                }
            }

            match self.run_session(kind.as_ref(), &cancellation).await {
                SessionExit::Cancelled => return,
                SessionExit::StaleOrStopped => return,
                SessionExit::Halted(reason) => {
                    let _ = self.port.halt(self.binding.bound_at, reason.clone()).await;
                    self.status.mark_halted(reason);
                    return;
                }
                SessionExit::Transient(ev) => {
                    if self
                        .wait_transient(
                            &cancellation,
                            policy,
                            ev,
                            &mut attempt,
                            &mut transient_since,
                            &mut degraded_reported,
                        )
                        .await
                    {
                        return;
                    }
                }
                SessionExit::CommittedProgress => {
                    attempt = 0;
                    transient_since = None;
                    degraded_reported = false;
                }
            }
        }
    }

    async fn wait_transient(
        &self,
        cancellation: &CancellationToken,
        policy: SupervisionPolicy,
        ev: Evidence,
        attempt: &mut u32,
        transient_since: &mut Option<(Tick, i64)>,
        degraded_reported: &mut bool,
    ) -> bool {
        let now_tick = self.kinds.monotonic().now();
        let now_wall = self.kinds.wall().now().as_micros();
        let (since_tick, since_wall) = *transient_since.get_or_insert((now_tick, now_wall));
        if now_tick.saturating_duration_since(since_tick) >= policy.degraded_after.as_duration() {
            self.status.mark_degraded(since_wall, ev);
            if !*degraded_reported {
                *degraded_reported = true;
                self.kinds.incidents().record(
                    Incident::new(
                        "source",
                        "rtdb/source-degraded",
                        format!("Source degraded after transient fault {ev}"),
                    )
                    .with_database(format_db_id(self.database_id)),
                );
            }
        }
        let delay = compute_jittered_backoff(
            policy.initial_backoff.as_duration(),
            policy.max_backoff.as_duration(),
            *attempt,
            self.kinds.entropy().as_ref(),
        );
        *attempt = attempt.saturating_add(1);
        let deadline = now_tick.saturating_add(delay);
        tokio::select! {
            () = cancellation.cancelled() => true,
            () = self.kinds.monotonic().sleep_until(deadline) => false,
        }
    }

    async fn run_session(
        &mut self,
        kind: &dyn SourceKind,
        cancellation: &CancellationToken,
    ) -> SessionExit {
        let credential = match self
            .kinds
            .credentials()
            .dereference(self.binding.kind, &self.binding.credential)
            .await
        {
            Ok(cred) => cred,
            Err(fault) => return fault_to_exit(fault),
        };
        let decode_ctx = match DecodeContext::from_environment(&self.binding.decode_env) {
            Ok(ctx) => ctx,
            Err(_) => {
                return SessionExit::Halted(HaltedReason::Misconfigured(match self.binding.kind {
                    SourceKindId::Postgres => Evidence::pg(
                        PgSite::Session,
                        EvidenceDetail::Check(rtdb_source_state::RtdbCheck::InvalidSettings),
                    ),
                    SourceKindId::Kafka => Evidence::kafka(
                        KafkaSite::Metadata,
                        EvidenceDetail::Check(rtdb_source_state::RtdbCheck::InvalidSettings),
                    ),
                }));
            }
        };
        let decoder: Box<dyn Decoder> = match kind.build_decoder(&self.binding) {
            Ok(d) => d,
            Err(fault) => return fault_to_exit(fault),
        };
        let mapper: Box<dyn ChangeMapper> = match self.kinds.mappers().build(&self.binding.mapper, &decode_ctx) {
            Ok(m) => m,
            Err(refusal) => return SessionExit::Halted(HaltedReason::Refused(refusal.to_summary())),
        };

        let mut reader: Box<dyn UpstreamReader> = match kind
            .open(
                self.database_id,
                &self.binding,
                self.cursor.as_ref(),
                &credential,
                self.kinds.connector(),
                self.kinds.monotonic(),
            )
            .await
        {
            Ok(r) => r,
            Err(fault) => return fault_to_exit(fault),
        };

        let mut pending_frontier: Option<FrontierFixed> = if self.binding.frontier.is_none() {
            reader.frontier_fixed()
        } else {
            None
        };
        let mut latest_committed: Option<CommittedThrough> = None;
        let mut batch_rows: Vec<IngestRow> = Vec::new();
        let mut batch_quarantine: Vec<QuarantineRow> = Vec::new();
        let mut batch_end: Option<Cursor> = None;
        let mut last_upstream_time: Option<Timestamp> = None;
        let policy = self.kinds.supervision();

        let exit = loop {
            let flush_at = self
                .kinds
                .monotonic()
                .now()
                .saturating_add(policy.batch_flush_interval.as_duration());
            let has_pending = batch_end.is_some();

            tokio::select! {
                () = cancellation.cancelled() => {
                    break SessionExit::Cancelled;
                }
                () = async {
                    if has_pending {
                        self.kinds.monotonic().sleep_until(flush_at).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if let Some(end) = batch_end.take() {
                        match self.flush_batch(
                            reader.as_mut(),
                            &mut pending_frontier,
                            std::mem::take(&mut batch_rows),
                            std::mem::take(&mut batch_quarantine),
                            end,
                            last_upstream_time,
                            &mut latest_committed,
                        ).await {
                            Ok(()) => {}
                            Err(exit) => break exit,
                        }
                    }
                }
                event = reader.next() => {
                    match event {
                        Ok(UpstreamEvent::FrontierReady(ff)) => {
                            if self.binding.frontier.is_none() {
                                pending_frontier = Some(ff);
                            }
                        }
                        Ok(UpstreamEvent::Keepalive { upstream_time }) => {
                            last_upstream_time = upstream_time.or(last_upstream_time);
                            self.status.record_keepalive(upstream_time);
                        }
                        Ok(UpstreamEvent::Record(raw)) => {
                            last_upstream_time = raw.timestamp.or(last_upstream_time);
                            let pos = raw.position.clone();
                            match decoder.decode(&raw) {
                                Ok(decoded) => match mapper.map(&decoded) {
                                    Ok(writes) => {
                                        for write in writes {
                                            batch_rows.push(IngestRow {
                                                position: pos.clone(),
                                                write,
                                            });
                                        }
                                        advance_cursor_opt(&mut batch_end, &pos);
                                    }
                                    Err(refusal) => match self.binding.refusal_policy {
                                        RefusalPolicy::Halt => {
                                            break SessionExit::Halted(HaltedReason::Refused(refusal.to_summary()));
                                        }
                                        RefusalPolicy::Quarantine => {
                                            batch_quarantine.push(QuarantineRow {
                                                upstream: pos.upstream.clone(),
                                                lane: pos.lane,
                                                mark: pos.mark,
                                                refusal_code: refusal.code,
                                                field_path: refusal.field_path,
                                                target_table: None,
                                                upstream_type: refusal.upstream_type,
                                            });
                                            advance_cursor_opt(&mut batch_end, &pos);
                                        }
                                    },
                                },
                                Err(DecodeError::Refusal(refusal)) => match self.binding.refusal_policy {
                                    RefusalPolicy::Halt => {
                                        break SessionExit::Halted(HaltedReason::Refused(refusal.to_summary()));
                                    }
                                    RefusalPolicy::Quarantine => {
                                        batch_quarantine.push(QuarantineRow {
                                            upstream: pos.upstream.clone(),
                                            lane: pos.lane,
                                            mark: pos.mark,
                                            refusal_code: refusal.code,
                                            field_path: refusal.field_path,
                                            target_table: None,
                                            upstream_type: refusal.upstream_type,
                                        });
                                        advance_cursor_opt(&mut batch_end, &pos);
                                    }
                                },
                                Err(DecodeError::Protocol { check, .. }) => {
                                    let ev = match self.binding.kind {
                                        SourceKindId::Postgres => Evidence::pg(PgSite::ReplicationStream, EvidenceDetail::Check(check)),
                                        SourceKindId::Kafka => Evidence::kafka(KafkaSite::Fetch, EvidenceDetail::Check(check)),
                                    };
                                    break SessionExit::Halted(HaltedReason::Protocol(ev));
                                }
                            }
                            if batch_rows.len() + batch_quarantine.len() >= policy.batch_max_rows
                                && let Some(end) = batch_end.take()
                            {
                                match self.flush_batch(
                                    reader.as_mut(),
                                    &mut pending_frontier,
                                    std::mem::take(&mut batch_rows),
                                    std::mem::take(&mut batch_quarantine),
                                    end,
                                    last_upstream_time,
                                    &mut latest_committed,
                                ).await {
                                    Ok(()) => {}
                                    Err(exit) => break exit,
                                }
                            }
                        }
                        Err(fault) => break fault_to_exit(fault),
                    }
                }
            }
        };

        // D7: on cancellation, re-send the latest CommittedThrough once best-effort under a short deadline.
        if matches!(exit, SessionExit::Cancelled)
            && let Some(through) = &latest_committed
        {
            let deadline = self
                .kinds
                .monotonic()
                .now()
                .saturating_add(policy.final_ack_deadline.as_duration());
            tokio::select! {
                _ = reader.acknowledge(through) => {}
                () = self.kinds.monotonic().sleep_until(deadline) => {}
            }
        }
        reader.close().await;
        exit
    }

    #[allow(clippy::too_many_arguments)]
    async fn flush_batch(
        &mut self,
        reader: &mut dyn UpstreamReader,
        pending_frontier: &mut Option<FrontierFixed>,
        rows: Vec<IngestRow>,
        quarantine: Vec<QuarantineRow>,
        end: Cursor,
        upstream_time: Option<Timestamp>,
        latest_committed: &mut Option<CommittedThrough>,
    ) -> Result<(), SessionExit> {
        let quarantined_count = quarantine.len() as u64;
        let frontier_fixed = pending_frontier.take();
        let batch = IngestBatch {
            bound_at: self.binding.bound_at,
            frontier_fixed: frontier_fixed.clone(),
            rows,
            quarantine,
            end,
        };
        let ingested = match self.port.ingest(batch).await {
            Ok(ingested) => ingested,
            Err(err) if err.code == "rtdb/source-rebound" || err.code == "rtdb/source-not-running" => {
                return Err(SessionExit::StaleOrStopped);
            }
            Err(_) => {
                // Re-attach pending_frontier on retryable write failure.
                *pending_frontier = frontier_fixed;
                let ev = match self.binding.kind {
                    SourceKindId::Postgres => Evidence::pg(PgSite::ReplicationStream, EvidenceDetail::Transport),
                    SourceKindId::Kafka => Evidence::kafka(KafkaSite::Fetch, EvidenceDetail::Transport),
                };
                return Err(SessionExit::Transient(ev));
            }
        };
        if let Some(ff) = frontier_fixed {
            self.binding.frontier = Some(ff.frontier);
            self.binding.upstream = Some(ff.upstream);
        }
        let through = ingested.through().clone();
        let committed_cursor = through.cursor().clone();
        self.cursor = Some(committed_cursor.clone());
        let phase = self.binding.frontier.as_ref().map(|f| {
            if f.cursor_below(self.cursor.as_ref()) {
                SourcePhase::Snapshot
            } else {
                SourcePhase::Stream
            }
        });
        let q = if matches!(ingested, Ingested::Committed { .. }) {
            quarantined_count
        } else {
            0
        };
        self.status
            .record_committed(committed_cursor, phase, upstream_time, q);
        *latest_committed = Some(through.clone());
        // Acknowledge upstream strictly through CommittedThrough (M10).
        let _ = reader.acknowledge(&through).await;
        Ok(())
    }
}

enum SessionExit {
    Cancelled,
    StaleOrStopped,
    CommittedProgress,
    Transient(Evidence),
    Halted(HaltedReason),
}

fn fault_to_exit(fault: SourceFault) -> SessionExit {
    match fault {
        SourceFault::Transient(ev) => SessionExit::Transient(ev),
        other => SessionExit::Halted(
            other
                .into_halted_reason()
                .expect("non-transient fault always converts to HaltedReason"),
        ),
    }
}

fn advance_cursor_opt(slot: &mut Option<Cursor>, pos: &rtdb_source_state::Position) {
    let entry = Cursor::new(
        pos.upstream.clone(),
        std::collections::BTreeMap::from([(pos.lane, rtdb_source_state::LaneCursor::Through(pos.mark))]),
    );
    match slot {
        Some(existing) => {
            if let Ok(merged) = existing.advanced_by(&entry) {
                *existing = merged;
            }
        }
        None => *slot = Some(entry),
    }
}

/// Deterministic jittered exponential backoff using the injected [`Entropy`] port (M6, I10-33).
pub fn compute_jittered_backoff(
    initial: Duration,
    max: Duration,
    attempt: u32,
    entropy: &dyn Entropy,
) -> Duration {
    let shift = attempt.min(20);
    let base = initial.saturating_mul(1u32 << shift).min(max);
    let base_ms = u64::try_from(base.as_millis()).unwrap_or(u64::MAX).max(1);
    let draw = entropy.draw_u64().unwrap_or(0);
    // Full jitter in [base/2, base].
    let half = (base_ms / 2).max(1);
    let jittered_ms = half + (draw % (base_ms - half + 1));
    Duration::from_millis(jittered_ms)
}

fn format_db_id(id: [u8; 16]) -> String {
    let mut out = String::with_capacity(32);
    for byte in id {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Implements the writer-declared [`SourceRuntime`] port on `SourceKinds`; each run holds its own shared copy of the registry (Pass F §1.1, §1.2, M1).
impl SourceRuntime for SourceKinds {
    fn validate(
        &self,
        kind: rtdb_source_state::SourceKindId,
        settings: &[u8],
        mapper: &rtdb_source_state::MapperSpec,
    ) -> rtdb_value::error::Result<()> {
        let Some(adapter) = self.get(kind) else {
            return Err(crate::kinds::kind_not_installed(kind));
        };
        adapter.validate_settings(settings).map_err(|fault| {
            rtdb_tx::ingest::source_refusal(
                rtdb_value::error::AnomalyCategory::Incorrect,
                "rtdb/source-misconfigured",
                format!("{fault}"),
                rtdb_source_state::ApplyStatus::NotApplied,
            )
        })?;
        let ctx = DecodeContext::from_environment(&rtdb_source_state::DecodeEnvironment::default())
            .map_err(|e| {
                rtdb_tx::ingest::source_refusal(
                    rtdb_value::error::AnomalyCategory::Incorrect,
                    "rtdb/source-misconfigured",
                    format!("{e}"),
                    rtdb_source_state::ApplyStatus::NotApplied,
                )
            })?;
        self.mappers().build(mapper, &ctx).map(|_| ()).map_err(|refusal| {
            rtdb_tx::ingest::source_refusal(
                rtdb_value::error::AnomalyCategory::Incorrect,
                "rtdb/source-misconfigured",
                format!("{refusal}"),
                rtdb_source_state::ApplyStatus::NotApplied,
            )
        })
    }

    fn start(
        &self,
        database_id: [u8; 16],
        binding: SourceBinding,
        cursor: Option<Cursor>,
        port: Arc<dyn IngestPort>,
        cancellation: CancellationToken,
    ) -> SourceRunHandle {
        let status = Arc::new(SourceStatus::new(
            Arc::clone(self.monotonic()),
            Arc::clone(self.wall()),
        ));
        let status_view: Arc<dyn rtdb_tx::ingest::SourceStatusView> = status.clone();
        let kinds = Arc::new(self.clone());
        let task = tokio::spawn(async move {
            let SourceBinding::Owned(owned) = binding else {
                return;
            };
            if !owned.is_running(database_id) {
                return;
            }
            let supervisor = SourceSupervisor::new(database_id, kinds, owned, cursor, port, status);
            supervisor.run(cancellation).await;
        });
        SourceRunHandle {
            task,
            status: status_view,
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_observe::IncidentSink;
    use rtdb_outbound::{EgressPolicy, OutboundConnector};
    use rtdb_source_state::{
        CredentialRef, DecodeEnvironment, MapperSpec, OwnedBindingState, RefusalPolicy,
        SourceKindId,
    };

    use super::*;
    use crate::{SourceCredentials, TypedCredential};

    struct RecordingIncidents(parking_lot::Mutex<Vec<Incident>>);
    impl IncidentSink for RecordingIncidents {
        fn record(&self, incident: Incident) {
            self.0.lock().push(incident);
        }
    }

    struct DummyCreds;
    #[async_trait::async_trait]
    impl SourceCredentials for DummyCreds {
        async fn dereference(&self, _: SourceKindId, _: &CredentialRef) -> Result<TypedCredential, SourceFault> {
            Err(SourceFault::Misconfigured(Evidence::pg(
                PgSite::Session,
                EvidenceDetail::Check(rtdb_source_state::RtdbCheck::MissingCredential),
            )))
        }
    }

    struct NoopPort;
    #[async_trait::async_trait]
    impl IngestPort for NoopPort {
        async fn ingest(&self, _: IngestBatch) -> rtdb_value::error::Result<Ingested> {
            unreachable!()
        }
        async fn restart(&self, _: u64) -> rtdb_value::error::Result<rtdb_tx::ingest::SourceStart> {
            unreachable!()
        }
        async fn halt(&self, _: u64, _: HaltedReason) -> rtdb_value::error::Result<()> {
            panic!("KindNotInstalled must never fold a durable Halt");
        }
        async fn lease_released(&self, _: u64) -> rtdb_value::error::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn uninstalled_kind_sets_unrunnable_status_and_emits_one_incident_without_halting() {
        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let incidents = Arc::new(RecordingIncidents(parking_lot::Mutex::new(Vec::new())));
        let kinds = Arc::new(SourceKinds::new(
            std::iter::empty(),
            Arc::clone(det.effects().monotonic()),
            Arc::clone(det.effects().wall()),
            Arc::clone(det.effects().entropy()),
            Arc::clone(&incidents) as Arc<dyn IncidentSink>,
            Arc::new(DummyCreds),
            OutboundConnector::new(Arc::new(EgressPolicy::default())),
            Arc::new(crate::MapperRegistry::default()),
            SupervisionPolicy::default(),
        ));
        let binding = SourceBinding::Owned(OwnedBinding {
            owner: [9; 16],
            kind: SourceKindId::Postgres,
            settings: vec![],
            credential: CredentialRef::new("c").unwrap(),
            bound_at: 1,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            lease: None,
            frontier: None,
            upstream: None,
            state: OwnedBindingState::Running,
        });
        det.block_on(async {
            let handle = kinds.start([9; 16], binding, None, Arc::new(NoopPort), CancellationToken::new());
            handle.task.await.unwrap();
            assert_eq!(
                handle.status.snapshot().health,
                rtdb_tx::ingest::SourceHealthState::Unrunnable(UnrunnableReason::KindNotInstalled)
            );
            assert_eq!(incidents.0.lock().len(), 1);
            assert_eq!(incidents.0.lock()[0].code, "rtdb/source-kind-not-installed");
        });
    }
}
