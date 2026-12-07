//! Passive lifecycle executor (`LifecycleActs`) over [`Residency`] and per-database [`Tenancy`]
//! Monitors, running ordered plans from pure `decide` and [`SealPlan`]
//! (Pass C §1.3, §1.6, §2, §3.2, §3.3, T11a-C, T18, and binding Amendment 8).
//!
//! Plan execution order is strictly enforced:
//! 1. Cover report (before seal, omitted only when cover adds nothing)
//! 2. Seal / `Standing` head-annex CAS under the database's single [`Tenancy`] turn
//!    (equivocation aborts before an `End` seal and records quarantine in `Standing` + evidence)
//! 3. Create-only record writes (quarantine evidence, terminal-seal evidence, drop record, binding)
//! 4. Exact report (ALWAYS before returning the outcome so it precedes the request's receipt)
//! 5. Hygiene steps (propagating all read errors; I05-07, I05-08).

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_writer::EquivocationReport;

use crate::due::{DueReporter, DueSet, ReportPosition};
use crate::records::{
    ControlFamily, ControlRecords, DropRecord, LifecycleOutcome, QuarantineEvidenceRecord,
    TerminalSealEvidenceRecord,
};
use crate::residency::{Residency, Tenancy, TenancyState};
use crate::standing::{
    ExpectedHead, Quarantine, Service, Standing, StandingEvent, SuspensionCut, SuspensionId,
    TerminalDecision,
};

/// The ONLY way to plan a seal (Pass C §1.6, §2, §3.3, T11a-C): every seal is bracketed by an
/// optional pre-seal cover report (`standing ⊔ exact`) and a mandatory post-seal exact report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealPlan<S> {
    /// Pre-seal cover report written at `(successor_version, Cover)`. Omitted when it would add
    /// nothing to the standing set (e.g. wake/takeover/resume over the same state, or move-out).
    pub cover: Option<DueSet>,
    /// The seal transition to apply on the head register.
    pub seal: S,
    /// Mandatory post-seal exact report written at `(successor_version, Sealed(sealed_lsn))`.
    pub exact: DueSet,
    pub successor_version: u64,
    pub sealed_lsn: u64,
}

impl<S> SealPlan<S> {
    /// Builds a bracketed `SealPlan` whose cover is `standing ⊔ exact`, eliding the cover when
    /// `cover == *standing`.
    pub fn bracketed(
        standing: &DueSet,
        exact: DueSet,
        seal: S,
        successor_version: u64,
        sealed_lsn: u64,
    ) -> Self {
        let joined = standing.join(&exact);
        let cover = (joined != *standing).then_some(joined);
        Self { cover, seal, exact, successor_version, sealed_lsn }
    }

    /// Park always writes BOTH cover and exact (after the serving region has ended and its
    /// supervisors have joined; T11a-C).
    pub fn for_park(parked_set: DueSet, seal: S, successor_version: u64, sealed_lsn: u64) -> Self {
        Self { cover: Some(parked_set.clone()), seal, exact: parked_set, successor_version, sealed_lsn }
    }

    /// Drop always writes BOTH cover (`standing ⊔ dropped`) and exact (`dropped`).
    pub fn for_drop(
        standing: &DueSet,
        dropped_set: DueSet,
        seal: S,
        successor_version: u64,
        sealed_lsn: u64,
    ) -> Self {
        let cover = standing.join(&dropped_set);
        Self { cover: Some(cover), seal, exact: dropped_set, successor_version, sealed_lsn }
    }

    /// Unbracketed plan when the cover adds nothing (wake, takeover, resume reseal, move-out).
    pub fn unbracketed(seal: S, exact: DueSet, successor_version: u64, sealed_lsn: u64) -> Self {
        Self { cover: None, seal, exact, successor_version, sealed_lsn }
    }

    pub const fn cover_position(&self) -> ReportPosition {
        ReportPosition::cover(self.successor_version)
    }

    pub const fn exact_position(&self) -> ReportPosition {
        ReportPosition::sealed(self.successor_version, self.sealed_lsn)
    }
}

/// Abstract seal action carried inside [`SealPlan`] and executed by [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOp {
    /// Update `Standing` in the head annex (with or without a head transition).
    CommitStanding { expected_version: u64, next_standing: Standing },
    /// Seat a successor writer at `writer_epoch` under `next_standing` (e.g. `Resuming` during
    /// Amendment 8 resume, before `CompleteResume` transitions to `Serving`).
    Seat { expected_version: u64, writer_epoch: u64, next_standing: Standing },
    /// Park a seated database into `Cold` carrying `next_standing`.
    Park { expected_version: u64, next_standing: Standing },
    /// Seal a terminal `End` carrying `Standing::Ended(decision)`.
    End { expected_version: u64, decision: TerminalDecision },
}

/// Record writes executed after the seal confirms and before the exact report lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PostSealRecord {
    DropEvidence(DropRecord),
    TerminalSealEvidence(TerminalSealEvidenceRecord),
    QuarantineEvidence(QuarantineEvidenceRecord),
}

/// Result of attempting a seal against [`HeadAuthority`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SealOutcome {
    Sealed { version: u64, lsn: u64 },
    /// Writer equivocation detected during the act: abort before an `End` seal and record
    /// quarantine in `Standing` + create-only `QuarantineEvidenceRecord` (Pass C §3.2).
    Equivocated(EquivocationReport),
}

/// Passive head-authority port backing [`LifecycleActs`] (keeps `LifecycleActs` testable over
/// in-memory or real Logkeeper heads without a 18-trait `seam`).
#[async_trait]
pub trait HeadAuthority: Send + Sync {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)>;
    async fn apply_seal(&self, db: Db, op: SealOp) -> Result<SealOutcome>;
    async fn run_hygiene(&self, db: Db) -> Result<()>;
}

/// Passive executor running pure `decide` / [`SealPlan`] plans under each database's single
/// [`Tenancy`] turn inside [`Residency`] (Pass C §1.3, §3.2).
pub struct LifecycleActs {
    cell: Cell,
    pool: Pool,
    residency: Arc<Residency>,
    records: ControlRecords,
    due_reporter: Arc<dyn DueReporter>,
    heads: Arc<dyn HeadAuthority>,
}

impl LifecycleActs {
    pub fn new(
        cell: Cell,
        pool: Pool,
        residency: Arc<Residency>,
        records: ControlRecords,
        due_reporter: Arc<dyn DueReporter>,
        heads: Arc<dyn HeadAuthority>,
    ) -> Self {
        Self { cell, pool, residency, records, due_reporter, heads }
    }

    pub fn residency(&self) -> &Arc<Residency> { &self.residency }

    async fn record_equivocation_quarantine(
        &self,
        db: Db,
        tenancy: &Tenancy,
        report: &EquivocationReport,
    ) -> Result<()> {
        let evidence = QuarantineEvidenceRecord {
            database: db,
            genesis: report.genesis.clone(),
            held: report.held.clone(),
            sent: report.sent.clone(),
        };
        let digest = evidence.digest();
        let key = ControlFamily::QuarantineEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
        let _ = self.records.quarantine_evidence().create(&key, &evidence).await?;
        let (cur_ver, _, cur_standing) = self.heads.read_standing(db).await?;
        if let Ok(next_standing) = cur_standing.step(StandingEvent::RecordQuarantine(Quarantine {
            evidence_digest: digest,
            verified_through: None,
        })) {
            let _ = self
                .heads
                .apply_seal(db, SealOp::CommitStanding { expected_version: cur_ver, next_standing })
                .await?;
        }
        tenancy.swap_state(TenancyState::Released);
        self.residency.prune_if_released(db);
        Ok(())
    }

    /// Executes one [`SealPlan`] in strict Pass C order under `db`'s single [`Tenancy`] turn:
    /// cover report -> seal -> record writes -> exact report -> hygiene.
    pub async fn execute_seal_plan(
        &self,
        db: Db,
        plan: SealPlan<SealOp>,
        post_seal_records: Vec<PostSealRecord>,
    ) -> Result<SealOutcome> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let releases_tenancy = matches!(plan.seal, SealOp::Park { .. } | SealOp::End { .. });

        // 1. Pre-seal cover report (when needed).
        if let Some(cover) = &plan.cover {
            self.due_reporter.report(db.0, plan.cover_position(), cover).await?;
        }

        // 2. Execute seal; abort before End on equivocation and record quarantine instead.
        let outcome = self.heads.apply_seal(db, plan.seal).await?;
        if let SealOutcome::Equivocated(report) = &outcome {
            self.record_equivocation_quarantine(db, &tenancy, report).await?;
            return Ok(outcome);
        }

        // Once a Park or End seal has landed, tenancy release is obligatory; exact report and
        // hygiene failures are retried separately without leaving a seat held on Suspended/Ended.
        if releases_tenancy {
            tenancy.swap_state(TenancyState::Released);
            self.residency.prune_if_released(db);
        }

        // 3. Create-only post-seal record writes.
        for record in post_seal_records {
            match record {
                PostSealRecord::DropEvidence(ev) => {
                    let key = ControlFamily::DropEvidence.key(self.pool.as_str(), &[&db.to_string()])?;
                    let _ = self.records.drops().create(&key, &ev).await?;
                }
                PostSealRecord::TerminalSealEvidence(ev) => {
                    let key = ControlFamily::TerminalSealEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
                    let _ = self.records.terminal_evidence().create(&key, &ev).await?;
                }
                PostSealRecord::QuarantineEvidence(ev) => {
                    let key = ControlFamily::QuarantineEvidence.key(self.cell.as_str(), &[&db.to_string()])?;
                    let _ = self.records.quarantine_evidence().create(&key, &ev).await?;
                }
            }
        }

        // 4. Mandatory post-seal exact report (ALWAYS lands before the request's receipt).
        self.due_reporter.report(db.0, plan.exact_position(), &plan.exact).await?;

        // 5. Hygiene (read errors propagate; I05-07, I05-08).
        self.heads.run_hygiene(db).await?;

        Ok(outcome)
    }

    /// Amendment 8 suspension act: transitions `Standing` -> `Suspending` -> `Suspended`, releases
    /// any held seat/writer so the suspended database holds NO idle seat, and brackets the park
    /// seal with cover and exact reports.
    pub async fn suspend(
        &self,
        db: Db,
        identity: SuspensionId,
        parked_set: DueSet,
    ) -> Result<LifecycleOutcome> {
        let (version, lsn, current) = self.heads.read_standing(db).await?;
        let cut = SuspensionCut {
            head_position: lsn,
            head_version: version + 1,
            time_micros: None,
            frame_digest: None,
        };
        let suspending = current
            .step(StandingEvent::BeginSuspend { identity: identity.clone(), cut })
            .map_err(|r| r.into_anomaly())?;
        let suspended = suspending
            .step(StandingEvent::CompleteSuspend { identity: identity.clone(), cut })
            .map_err(|r| r.into_anomaly())?;

        let plan = SealPlan::for_park(
            parked_set,
            SealOp::Park { expected_version: version, next_standing: suspended },
            version + 1,
            lsn,
        );
        let outcome = self.execute_seal_plan(db, plan, Vec::new()).await?;

        match outcome {
            SealOutcome::Sealed { .. } => Ok(LifecycleOutcome::Suspended { identity, cut }),
            SealOutcome::Equivocated(_) => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                rtdb_value::error::WRITER_QUARANTINED,
                "Writer equivocated during suspend; database quarantined",
            )),
        }
    }

    /// Amendment 8 resume act: requires mandatory `expected_head` CAS; retires epochs through
    /// the suspension's `writer_epoch`, seats a successor writer at `successor_epoch` under
    /// `Resuming`, and completes to `Serving` only after the successor is seated.
    pub async fn resume(
        &self,
        db: Db,
        expected_head: ExpectedHead,
        serving_set: DueSet,
    ) -> Result<LifecycleOutcome> {
        let (version, _lsn, current) = self.heads.read_standing(db).await?;
        let identity = match &current {
            Standing::Live {
                service: Service::Suspended { identity, .. } | Service::Resuming { identity, .. },
                ..
            } => identity.clone(),
            _ => {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    "rtdb.multi/standing-state",
                    "Database is not suspended",
                ));
            }
        };
        let retire_through = identity.writer_epoch;
        let resuming = current
            .step(StandingEvent::BeginResume { expected_head, retire_through })
            .map_err(|r| r.into_anomaly())?;
        let Standing::Live { service: Service::Resuming { retired_through, .. }, .. } = &resuming else {
            return Err(Anomaly::fault(
                "rtdb.multi/standing-state",
                "BeginResume did not step a suspended database into Resuming",
            ));
        };
        let retired_through = *retired_through;
        let successor_epoch = retired_through + 1;

        let seat_outcome = {
            let tenancy = self.residency.tenancy(db);
            let _turn = tenancy.lock_turn().await;
            let outcome = self
                .heads
                .apply_seal(
                    db,
                    SealOp::Seat {
                        expected_version: version,
                        writer_epoch: successor_epoch,
                        next_standing: resuming.clone(),
                    },
                )
                .await?;
            if let SealOutcome::Equivocated(report) = &outcome {
                self.record_equivocation_quarantine(db, &tenancy, report).await?;
            }
            outcome
        };
        let (seated_version, seated_lsn) = match seat_outcome {
            SealOutcome::Sealed { version, lsn } => (version, lsn),
            SealOutcome::Equivocated(_) => {
                return Err(Anomaly::new(
                    AnomalyCategory::Conflict,
                    rtdb_value::error::WRITER_QUARANTINED,
                    "Writer equivocated while seating resume successor; database quarantined",
                ));
            }
        };

        let serving = resuming
            .step(StandingEvent::CompleteResume { successor_epoch })
            .map_err(|r| r.into_anomaly())?;

        let plan = SealPlan::unbracketed(
            SealOp::CommitStanding { expected_version: seated_version, next_standing: serving },
            serving_set,
            seated_version + 1,
            seated_lsn,
        );
        let outcome = self.execute_seal_plan(db, plan, Vec::new()).await?;
        match outcome {
            SealOutcome::Sealed { lsn: resumed_position, .. } => {
                Ok(LifecycleOutcome::Resumed { identity, successor_epoch, resumed_position })
            }
            SealOutcome::Equivocated(_) => Err(Anomaly::new(
                AnomalyCategory::Conflict,
                rtdb_value::error::WRITER_QUARANTINED,
                "Writer equivocated while completing resume; database quarantined",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;

    use parking_lot::Mutex;
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    use super::*;
    use crate::due::{DuePurpose, PendingRelease, Release};

    #[derive(Default)]
    struct Trace {
        events: Mutex<Vec<String>>,
        standing: Mutex<(u64, u64, Standing)>,
        equivocate_next: Mutex<bool>,
        fail_next_seat: Mutex<bool>,
        fail_next_exact_report: Mutex<bool>,
        fail_next_hygiene: Mutex<bool>,
    }

    impl DueReporter for Trace {
        fn report<'a>(
            &'a self,
            _db: Uuid,
            position: ReportPosition,
            _set: &'a DueSet,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            if !position.is_cover() && *self.fail_next_exact_report.lock() {
                *self.fail_next_exact_report.lock() = false;
                self.events.lock().push(format!("exact-failed:v{}", position.head_version));
                return Box::pin(async { Err(Anomaly::unavailable("injected exact report failure")) });
            }
            let label = if position.is_cover() {
                format!("cover:v{}", position.head_version)
            } else {
                format!("exact:v{}", position.head_version)
            };
            self.events.lock().push(label);
            Box::pin(async { Ok(()) })
        }
    }

    #[async_trait]
    impl HeadAuthority for Trace {
        async fn read_standing(&self, _db: Db) -> Result<(u64, u64, Standing)> {
            Ok(self.standing.lock().clone())
        }

        async fn apply_seal(&self, _db: Db, op: SealOp) -> Result<SealOutcome> {
            if *self.equivocate_next.lock() {
                *self.equivocate_next.lock() = false;
                self.events.lock().push("equivocated".into());
                return Ok(SealOutcome::Equivocated(EquivocationReport {
                    genesis: vec![1],
                    held: Some(vec![2]),
                    sent: vec![3],
                }));
            }
            let mut state = self.standing.lock();
            match op {
                SealOp::CommitStanding { expected_version, next_standing }
                | SealOp::Park { expected_version, next_standing } => {
                    assert_eq!(state.0, expected_version, "seal expected_version mismatch");
                    state.0 += 1;
                    state.2 = next_standing;
                    self.events.lock().push(format!("seal:v{}", state.0));
                }
                SealOp::Seat { expected_version, writer_epoch, next_standing } => {
                    if *self.fail_next_seat.lock() {
                        *self.fail_next_seat.lock() = false;
                        self.events.lock().push(format!("seat-failed:e{writer_epoch}"));
                        return Err(Anomaly::unavailable("injected seat failure"));
                    }
                    assert_eq!(state.0, expected_version, "seat expected_version mismatch");
                    state.0 += 1;
                    state.2 = next_standing;
                    self.events.lock().push(format!("seat:v{}:e{writer_epoch}", state.0));
                }
                SealOp::End { expected_version, decision } => {
                    assert_eq!(state.0, expected_version, "end expected_version mismatch");
                    state.0 += 1;
                    state.2 = Standing::Ended(decision);
                    self.events.lock().push(format!("end:v{}", state.0));
                }
            }
            Ok(SealOutcome::Sealed { version: state.0, lsn: state.1 })
        }

        async fn run_hygiene(&self, _db: Db) -> Result<()> {
            if *self.fail_next_hygiene.lock() {
                *self.fail_next_hygiene.lock() = false;
                self.events.lock().push("hygiene-failed".into());
                return Err(Anomaly::unavailable("injected hygiene failure"));
            }
            self.events.lock().push("hygiene".into());
            Ok(())
        }
    }

    #[tokio::test]
    async fn acts_executes_cover_seal_records_exact_hygiene_and_amendment_8_suspend_resume() {
        let trace = Arc::new(Trace {
            events: Mutex::new(Vec::new()),
            standing: Mutex::new((4, 10, Standing::default())),
            equivocate_next: Mutex::new(false),
            fail_next_seat: Mutex::new(false),
            fail_next_exact_report: Mutex::new(false),
            fail_next_hygiene: Mutex::new(false),
        });
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            Pool::new("p1"),
            residency.clone(),
            records.clone(),
            trace.clone(),
            trace.clone(),
        );
        let db = Db(Uuid::from_u128(1));
        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"k".to_vec() };

        // Suspend runs cover -> seal -> exact -> hygiene and releases any idle seat.
        let outcome = acts.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        assert!(matches!(outcome, LifecycleOutcome::Suspended { .. }));
        assert!(residency.held_databases().is_empty(), "suspended database holds no idle seat");
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene"]);

        // Resume with wrong expected_head refuses with head-moved carrying suspension identity.
        let err = acts
            .resume(db, ExpectedHead { position: 99, version: 5 }, DueSet::empty())
            .await
            .unwrap_err();
        assert_eq!(err.code, "rtdb.multi/head-moved");

        // Resume with exact expected_head seats successor epoch (writer_epoch + 1 = 5) before
        // completing to Serving at head version 7.
        let resumed = acts
            .resume(db, ExpectedHead { position: 10, version: 5 }, DueSet::empty())
            .await
            .unwrap();
        assert_eq!(
            resumed,
            LifecycleOutcome::Resumed { identity: id, successor_epoch: 5, resumed_position: 10 }
        );

        // Equivocation during a drop aborts before End and records quarantine in Standing + evidence.
        *trace.equivocate_next.lock() = true;
        let dropped_set = DueSet::from_iter([DuePurpose::LeaseRelease(Release::AtEnd(PendingRelease {
            generation: 1,
            source_kind: "postgres".into(),
            credential_ref: "c".into(),
            lease: vec![1],
        }))]);
        let drop_plan = SealPlan::for_drop(
            &DueSet::empty(),
            dropped_set,
            SealOp::End { expected_version: 7, decision: TerminalDecision::Dropped { end_position: 10 } },
            8,
            10,
        );
        let res = acts.execute_seal_plan(db, drop_plan, Vec::new()).await.unwrap();
        assert!(matches!(res, SealOutcome::Equivocated(_)));
        assert!(trace.standing.lock().2.is_quarantined());
        let ev_key = ControlFamily::QuarantineEvidence.key("c1", &[&db.to_string()]).unwrap();
        assert!(records.quarantine_evidence().read(&ev_key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn resume_retires_writer_epoch_separately_from_head_version_and_seats_before_complete() {
        let trace = Arc::new(Trace {
            events: Mutex::new(Vec::new()),
            standing: Mutex::new((4, 10, Standing::default())),
            equivocate_next: Mutex::new(false),
            fail_next_seat: Mutex::new(false),
            fail_next_exact_report: Mutex::new(false),
            fail_next_hygiene: Mutex::new(false),
        });
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            Pool::new("p1"),
            residency,
            records.clone(),
            trace.clone(),
            trace.clone(),
        );
        let db = Db(Uuid::from_u128(2));
        // writer_epoch (12) is strictly greater than head_version (4 -> 5 after suspend).
        let id = SuspensionId { database_id: db.0, writer_epoch: 12, retry_key: b"epoch-ne-ver".to_vec() };
        acts.suspend(db, id.clone(), DueSet::empty()).await.unwrap();
        trace.events.lock().clear();

        // A failed seat must NOT complete the resume into Serving.
        *trace.fail_next_seat.lock() = true;
        let seat_err = acts
            .resume(db, ExpectedHead { position: 10, version: 5 }, DueSet::empty())
            .await
            .unwrap_err();
        assert_eq!(seat_err.category, AnomalyCategory::Unavailable);
        assert!(matches!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Suspended { .. }, quarantine: None }
        ));
        assert_eq!(*trace.events.lock(), vec!["seat-failed:e13"]);
        trace.events.lock().clear();

        // Once seating succeeds, resume retires through writer_epoch (12), seats successor 13,
        // and commits Serving at head version 7 (separate from epoch 13).
        let resumed = acts
            .resume(db, ExpectedHead { position: 10, version: 5 }, DueSet::empty())
            .await
            .unwrap();
        assert_eq!(
            resumed,
            LifecycleOutcome::Resumed { identity: id, successor_epoch: 13, resumed_position: 10 }
        );
        assert_eq!(*trace.events.lock(), vec!["seat:v6:e13", "seal:v7", "exact:v7", "hygiene"]);
        assert_eq!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Serving { retired_through: 12 }, quarantine: None }
        );

        // Equivocation while seating the resume successor quarantines and never enters Serving.
        let id2 = SuspensionId { database_id: db.0, writer_epoch: 13, retry_key: b"epoch-equiv".to_vec() };
        acts.suspend(db, id2, DueSet::empty()).await.unwrap();
        *trace.equivocate_next.lock() = true;
        let equiv_err = acts
            .resume(db, ExpectedHead { position: 10, version: 8 }, DueSet::empty())
            .await
            .unwrap_err();
        assert_eq!(equiv_err.code, rtdb_value::error::WRITER_QUARANTINED);
        assert!(trace.standing.lock().2.is_quarantined());
        assert!(!matches!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Serving { .. }, .. }
        ));
        let ev_key = ControlFamily::QuarantineEvidence.key("c1", &[&db.to_string()]).unwrap();
        assert!(records.quarantine_evidence().read(&ev_key).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn suspend_releases_tenancy_once_park_lands_even_if_exact_report_or_hygiene_fails() {
        let trace = Arc::new(Trace {
            events: Mutex::new(Vec::new()),
            standing: Mutex::new((4, 10, Standing::default())),
            equivocate_next: Mutex::new(false),
            fail_next_seat: Mutex::new(false),
            fail_next_exact_report: Mutex::new(true),
            fail_next_hygiene: Mutex::new(false),
        });
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let residency = Arc::new(Residency::new(8, 4));
        let acts = LifecycleActs::new(
            Cell::new("c1"),
            Pool::new("p1"),
            residency.clone(),
            records,
            trace.clone(),
            trace.clone(),
        );
        let db = Db(Uuid::from_u128(3));
        let tenancy = residency.tenancy(db);
        tenancy.swap_state(TenancyState::Parking { seat_version: 4 });
        assert_eq!(residency.held_databases(), vec![db]);

        let id = SuspensionId { database_id: db.0, writer_epoch: 4, retry_key: b"park-report-fail".to_vec() };
        let err = acts.suspend(db, id, DueSet::empty()).await.unwrap_err();
        assert_eq!(err.category, AnomalyCategory::Unavailable);
        assert!(tenancy.is_released(), "tenancy must be released once park seal lands");
        assert!(residency.held_databases().is_empty(), "suspended database must not remain held");
        assert!(residency.get(db).is_none(), "released tenancy must be pruned from Residency");
        assert!(matches!(
            trace.standing.lock().2,
            Standing::Live { service: Service::Suspended { .. }, quarantine: None }
        ));
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact-failed:v5"]);

        // Same obligation when exact report succeeds and hygiene fails after park.
        let db2 = Db(Uuid::from_u128(4));
        *trace.standing.lock() = (4, 10, Standing::default());
        *trace.fail_next_hygiene.lock() = true;
        trace.events.lock().clear();
        let tenancy2 = residency.tenancy(db2);
        tenancy2.swap_state(TenancyState::Parking { seat_version: 4 });

        let id2 = SuspensionId { database_id: db2.0, writer_epoch: 4, retry_key: b"park-hygiene-fail".to_vec() };
        let err2 = acts.suspend(db2, id2, DueSet::empty()).await.unwrap_err();
        assert_eq!(err2.category, AnomalyCategory::Unavailable);
        assert!(tenancy2.is_released(), "tenancy must be released even if hygiene fails after park");
        assert!(residency.held_databases().is_empty());
        assert!(residency.get(db2).is_none());
        assert_eq!(*trace.events.lock(), vec!["cover:v5", "seal:v5", "exact:v5", "hygiene-failed"]);
    }
}
