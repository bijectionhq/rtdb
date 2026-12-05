use rtdb_log::{DatabaseLog, head_feed::{DeadlineDue, HeadFeed}};
use rtdb_identity::Clock as _;
use rtdb_store::directory::{Cell, Db, Pool, registers::deadline::{
    DeadlineCommand, DeadlineDecision, DeadlineEdit, DeadlinePending, DeadlineReceipt, DeadlineSchedule, DeadlineState,
}};
use crate::registers::{Registers, due::{DueKind, DueMarker}};
use rtdb_types::{Anomaly, AnomalyCategory, HostClock, Result, deadline::valid_role};
use uuid::Uuid;

use super::CellLifecycle;

fn timer(pool: &Pool, db: Db, token: Uuid, at: i64, kind: DueKind) -> DueMarker {
    DueMarker { pool: pool.clone(), at, kind, id: format!("{db}.{}", token.simple()) }
}

fn receipt_timer(pool: &Pool, db: Db, receipt: &DeadlineReceipt) -> DueMarker {
    DueMarker { pool: pool.clone(), at: receipt.expires_at, kind: DueKind::DeadlineReceiptExpiry,
        id: format!("{db}-{}", receipt.command.token.simple()) }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb.cell/deadline", message) }

fn codec(error: serde_json::Error) -> Anomaly { invalid(error.to_string()) }

struct Deadlines<'a> {
    registers: &'a Registers,
    pool: &'a Pool,
    cell: &'a Cell,
    log: DatabaseLog,
    feed: Option<std::sync::Arc<HeadFeed>>,
    clock: &'static dyn HostClock,
}

impl Deadlines<'_> {
    async fn clear_deadline(&self, db: Db, token: Uuid) -> Result<()> {
        let id = timer(self.pool, db, token, 0, DueKind::Deadline).id;
        let timers = self.registers.timers();
        for marker in timers.markers_of(self.pool, &db.to_string()).await? {
            if marker.kind == DueKind::Deadline && marker.id == id {
                timers.clear(&marker).await?;
            }
        }
        Ok(())
    }

    async fn arm_deadline(&self, db: Db, role: &str, schedule: &DeadlineSchedule) -> Result<()> {
        let marker = timer(self.pool, db, schedule.token, schedule.at, DueKind::Deadline);
        self.registers.timers().arm(&marker, "deadline").await?;
        // A concurrent helper can finish the edit and supersede this generation before this arm returns.
        let observed = self.registers.shared().deadlines().state(self.pool, db).await?;
        if !observed.is_some_and(|state| state.value.armed.get(role) == Some(schedule)
            || matches!(&state.value.pending, Some(DeadlinePending::Due { schedule: due, .. }) if due == schedule))
        {
            self.clear_deadline(db, schedule.token).await?;
        }
        Ok(())
    }

    async fn complete(&self, db: Db, pending: &DeadlinePending) -> Result<()> {
        match pending {
            DeadlinePending::Edited { receipt, superseded } => {
                if let Some(schedule) = superseded {
                    self.clear_deadline(db, schedule.token).await?;
                }
                if receipt.decision == DeadlineDecision::Accepted
                    && let DeadlineEdit::Set(at) | DeadlineEdit::Move(at) = receipt.command.edit
                {
                    let schedule = DeadlineSchedule { at, token: receipt.command.token };
                    self.arm_deadline(db, &receipt.command.role, &schedule).await?;
                }
                if self.clock.unix_millis() < receipt.expires_at {
                    self.registers.timers().arm(&receipt_timer(self.pool, db, receipt), "deadline").await?;
                    self.registers.shared().deadlines().record_receipt(self.cell, db, receipt).await?;
                }
                Ok(())
            }
            DeadlinePending::Due { role, schedule } => {
                let feed = self.feed.as_ref().ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable,
                    "rtdb.cell/deadline-feed", "The pool change feed is unavailable"))?;
                feed.publish_due(&self.log.db, &DeadlineDue { role: role.clone(), at: schedule.at, token: schedule.token }).await
                    .map_err(|error| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/deadline-feed", format!("{error:?}")))
            }
        }
    }

    async fn drive(&self, db: Db, command: Option<&DeadlineCommand>, token: Uuid) -> Result<Option<DeadlineReceipt>> {
        let records = self.registers.shared().deadlines();
        loop {
            let observed = records.state(self.pool, db).await?;
            let (mut value, tag) = observed.map_or_else(|| (Default::default(), None), |state| (state.value, Some(state.tag)));
            if let Some(pending) = value.pending.take() {
                self.complete(db, &pending).await?;
                if records.swap(self.pool, db, tag.as_ref(), &value).await?.applied().is_some()
                    && command.is_some()
                    && let DeadlinePending::Edited { receipt, .. } = pending
                    && receipt.command.token == token
                {
                    return Ok(Some(receipt));
                }
                continue;
            }
            if value.moved_to.is_some() { return Ok(None); }
            if let Some(command) = command {
                if let Some(receipt) = records.receipt(self.cell, db, token).await? { return Ok(Some(receipt)); }
                let expires_at = self.clock.unix_millis().saturating_add(super::millis(crate::control::RETRY_FOR));
                value.edit(command.clone(), expires_at);
            } else if !value.claim(token) {
                return Ok(None);
            }
            records.swap(self.pool, db, tag.as_ref(), &value).await?;
        }
    }
}

impl CellLifecycle {
    fn deadlines(&self, db: Db) -> Deadlines<'_> {
        Deadlines { registers: self.registers(), pool: self.pool(), cell: self.cell(), log: self.db_log(db),
            feed: self.logs.head_feed.clone(), clock: self.clock }
    }

    pub async fn edit_deadline(&self, name: &str, db: Db, command: DeadlineCommand) -> Result<crate::decide::Outcome> {
        use crate::decide::Outcome;
        let (bound, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok(outcome),
        };
        if bound != db { return Ok(Outcome::Gone); }
        match self.head(db).await?.map(|head| head.value) {
            Some(logkeeper_contract::Head::End { cause: logkeeper_contract::EndCause::Moved { to: (pool, _) }, .. }) =>
                return Ok(Outcome::Elsewhere { pool: crate::pool_of(&pool) }),
            Some(logkeeper_contract::Head::End { .. }) | None => return Ok(Outcome::Gone),
            _ => {}
        }
        if !valid_role(&command.role) {
            return Err(invalid("A deadline role uses 1–64 ASCII letters, digits, underscores or hyphens"));
        }
        if matches!(command.edit, DeadlineEdit::Set(at) | DeadlineEdit::Move(at) if at < 0) {
            return Err(invalid("A deadline must be at or after the Unix epoch"));
        }
        let deadlines = self.deadlines(db);
        let marker = timer(deadlines.pool, db, command.token, 0, DueKind::DeadlineEdit);
        let receipt = if let Some(receipt) = deadlines.registers.shared().deadlines().receipt(deadlines.cell, db, command.token).await? {
            receipt
        } else {
            let json = serde_json::to_string(&command).map_err(codec)?;
            let timers = deadlines.registers.timers();
            timers.arm_named(&marker, "deadline", Some(&json)).await?;
            let saved = timers.marker_name(&marker).await?;
            let saved: DeadlineCommand = match saved {
                Some(saved) => serde_json::from_str(&saved).map_err(codec)?,
                None => command.clone(),
            };
            let Some(receipt) = deadlines.drive(db, Some(&saved), command.token).await? else {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/deadline-moving", "The database's deadlines are moving"));
            };
            receipt
        };
        deadlines.registers.timers().clear(&marker).await?;
        if receipt.command != command { return Err(invalid("The deadline retry key records another edit")); }
        match receipt.decision {
            DeadlineDecision::Accepted => Ok(Outcome::Done),
            DeadlineDecision::RoleConflict => Err(invalid("The edit requires an unarmed role for set or an armed role for move")),
            DeadlineDecision::Limit => Err(Anomaly::incorrect(
                "rtdb.cell/deadline-limit", "The database already has 32 armed deadlines",
            )),
        }
    }

    pub(super) async fn move_deadlines_out(&self, db: Db, to: &Pool) -> Result<()> {
        let deadlines = self.deadlines(db);
        let records = self.registers().shared().deadlines();
        loop {
            let observed = records.state(self.pool(), db).await?;
            let (mut value, tag) = observed.map_or_else(|| (DeadlineState::default(), None), |state| (state.value, Some(state.tag)));
            if let Some(pending) = value.pending.take() {
                deadlines.complete(db, &pending).await?;
                records.swap(self.pool(), db, tag.as_ref(), &value).await?;
                continue;
            }
            if value.moved_to.as_ref() == Some(to) { return Ok(()); }
            value.moved_to = Some(to.clone());
            if records.swap(self.pool(), db, tag.as_ref(), &value).await?.applied().is_some() { return Ok(()); }
        }
    }

    pub(super) async fn adopt_deadlines(&self, db: Db, from: &Pool) -> Result<()> {
        let records = self.registers().shared().deadlines();
        let Some(old) = records.state(from, db).await? else { return Ok(()) };
        if old.value.moved_to.as_ref() != Some(self.pool()) { return Ok(()); }
        let mut next = old.value;
        next.moved_to = None;
        loop {
            let observed = records.state(self.pool(), db).await?;
            if observed.as_ref().is_some_and(|state| state.value.moved_to.is_none()) { break; }
            if records.swap(self.pool(), db, observed.as_ref().map(|state| &state.tag), &next).await?.applied().is_some() { break; }
        }
        let deadlines = self.deadlines(db);
        for (role, schedule) in &next.armed {
            deadlines.arm_deadline(db, role, schedule).await?;
        }
        Ok(())
    }

    pub async fn deadline_timer(&self, marker: &DueMarker) -> Result<()> {
        let separator = if marker.kind == DueKind::DeadlineReceiptExpiry { '-' } else { '.' };
        let (db, token) = marker.id.split_once(separator).and_then(|(db, token)| {
            Some((Db(Uuid::try_parse(db).ok()?), Uuid::try_parse(token).ok()?))
        }).ok_or_else(|| invalid("The deadline marker has no database and operation id"))?;
        if marker.kind == DueKind::DeadlineReceiptExpiry {
            let records = self.registers().shared().deadlines();
            let at = self.registers().timers().marker_deadline(marker).await?;
            if records.state(self.pool(), db).await?.is_some_and(|state| {
                matches!(state.value.pending, Some(DeadlinePending::Edited { receipt, .. })
                    if receipt.command.token == token && receipt.expires_at == at)
            }) && self.head(db).await?.is_some_and(|head| !matches!(head.value, logkeeper_contract::Head::End { .. }))
            {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/deadline-pending",
                    "The deadline edit is still settling"));
            }
            return records.expire_receipt(self.cell(), db, token, at).await;
        }
        match self.head(db).await?.map(|head| head.value) {
            Some(logkeeper_contract::Head::End { .. }) => return Ok(()),
            None => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/deadline-placement", "The deadline's head has not arrived")),
            _ => {}
        }
        let deadlines = self.deadlines(db);
        let command = if marker.kind == DueKind::DeadlineEdit {
            let Some(name) = deadlines.registers.timers().marker_name(marker).await? else { return Ok(()) };
            let command: DeadlineCommand = serde_json::from_str(&name).map_err(codec)?;
            Some(command)
        } else {
            None
        };
        deadlines.drive(db, command.as_ref(), token).await?;
        Ok(())
    }
}
