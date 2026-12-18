//! Control resolves a full key in its authenticated actor's namespace before first admission.
//!
//! A perpetual binding is never deleted. A bounded binding may be deleted only after Control has durably
//! recorded a monotone keeper-witnessed lower bound (`PrincipalReceiptBirthFloor`) at or above the key's
//! embedded horizon. Both lookup and bind re-check that durable floor before and after touching the birth
//! register, so a deleted (or concurrently resurrected) expired bounded binding is refused with `KeyExpired`
//! (`prior_use_unknown`) and can never be misread as unused or bound to a fresh database.
//!
//! Reclamation progresses in bounded, restartable pages keyed by a durable cursor and monotone owner tenure
//! stored atomically inside `PrincipalReceiptBirthFloor`. Every deletion verifies the decoded row's bounded
//! horizon against the current floor row's exact `(tag, write_id, tenure)` before issuing a conditional
//! `delete_tagged`, so a stalled or retired owner can never delete a successor's row or overwrite its cursor.

use rtdb_domain::{names::CellName, tenant::TenantSelector};
use rtdb_store::register::{DeleteSendOutcome, DeleteSettlement, Identified, SendOutcome, WriteId, WriteSettlement};
use rtdb_trust::actor::{Purpose, digest};
use rtdb_value::{
    error::{Anomaly, Result},
    lapse::{IrreversibleDeadline, WitnessedLower, lapsed_deadline},
    ordered_hex::hex_bytes,
    retry_identity::RetryIdentity,
};
use serde::{Deserialize, Serialize};

use super::{
    CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Pool, Register, RegisterKey,
    Tag, UpdateAction, Uuid,
};

/// Upper bound on keys listed or deleted in a single bounded `PrincipalReceiptBirth` reclamation step.
pub const MAX_RECEIPT_BIRTH_SWEEP_PAGE: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirth {
    database: Db,
    feed_key: Vec<u8>,
    first_claim: u64,
    namespace: [u8; 32],
    anchor: rtdb_value::id::Place,
}

impl ReceiptBirth {
    pub fn new(database: Db, feed_key: Vec<u8>, first_claim: u64, namespace: [u8; 32], anchor: rtdb_value::id::Place) -> Result<Self> {
        let target = Self { database, feed_key, first_claim, namespace, anchor };
        if !target.valid() {
            return Err(not_admitted());
        }
        Ok(target)
    }

    pub fn database(&self) -> Db { self.database }

    pub fn feed_key(&self) -> &[u8] { &self.feed_key }

    pub fn first_claim(&self) -> u64 { self.first_claim }
    pub fn namespace(&self) -> [u8; 32] { self.namespace }
    pub fn anchor(&self) -> rtdb_value::id::Place { self.anchor }

    fn valid(&self) -> bool {
        !self.database.0.is_nil() && (1..=rtdb_log::feed_key::MAX_FEED_KEY).contains(&self.feed_key.len())
    }
}

/// A claim attributable to the node's authenticated actor, never taken from a client envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirthOwner {
    actor: TenantSelector,
    issued_key: RetryIdentity,
}

impl ReceiptBirthOwner {
    pub fn new(actor: TenantSelector, issued_key: RetryIdentity) -> Self {
        Self { actor, issued_key }
    }

    pub fn key(&self, cell: &Cell) -> Result<RegisterKey> {
        let realm = CellName::try_from(cell.as_str().to_owned())?;
        if self.actor.member_in(&realm).is_none() {
            return Err(not_admitted());
        }
        let owner = digest(Purpose::ReceiptOwner, &self.actor);
        ControlFamily::PrincipalReceiptBirth.key(cell.as_str(), &[&hex_bytes(&owner), &hex_bytes(self.issued_key.as_bytes())])
    }

    async fn claim<T>(&self, control: &ControlRecords, cell: &Cell, prepared: Result<T>) -> Result<T> {
        let floor = control.receipt_birth_floor(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(horizon) = self.issued_key.horizon()
            && lapsed_deadline(IrreversibleDeadline::at(horizon.0), floor)
        {
            return Err(rtdb_tx::ledger::expired_key(horizon).with_prior_use_unknown());
        }
        let actor = digest(Purpose::TerminalRevocation, &self.actor);
        control.claim_with_terminal_revocations(cell, |snapshot| {
            if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
            prepared
        }).await.map_err(Anomaly::with_prior_use_unknown)
    }
}

/// Durable owner tenure for bounded `PrincipalReceiptBirth` reclamation sweeps.
///
/// `epoch` increases monotonically on every claim or takeover so a stalled or retired owner (even if an
/// instance identifier were ever reused) cannot satisfy a successor's tenure.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirthSweepTenure {
    pub epoch: u64,
    pub owner: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthFloorRow {
    witnessed_lo_micros: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sweep: Option<ReceiptBirthSweepTenure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swept_through_micros: Option<i64>,
}

/// Verified, tenure-bound snapshot of the durable `PrincipalReceiptBirthFloor` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptBirthSweepLease {
    floor: WitnessedLower,
    tenure: ReceiptBirthSweepTenure,
    floor_tag: Tag,
    floor_write: WriteId,
    cursor: Option<String>,
    swept_through: Option<WitnessedLower>,
}

impl ReceiptBirthSweepLease {
    pub const fn floor(&self) -> WitnessedLower { self.floor }
    pub const fn tenure(&self) -> ReceiptBirthSweepTenure { self.tenure }
    pub const fn floor_write(&self) -> WriteId { self.floor_write }
    pub fn cursor(&self) -> Option<&str> { self.cursor.as_deref() }
    pub const fn swept_through(&self) -> Option<WitnessedLower> { self.swept_through }

    /// Whether a full pass at `floor` has not yet completed (either a durable cursor is mid-pass or
    /// `floor` has advanced past the last completed pass).
    pub fn has_work(&self) -> bool {
        self.cursor.is_some() || self.swept_through.is_none_or(|done| done < self.floor)
    }

    fn from_identified(identified: Identified<ReceiptBirthFloorRow>) -> Result<Self> {
        let tenure = identified.value.sweep.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::STORE, "Receipt birth floor row is missing sweep tenure")
        })?;
        Ok(Self {
            floor: WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(
                identified.value.witnessed_lo_micros,
            )),
            tenure,
            floor_tag: identified.tag,
            floor_write: identified.write,
            cursor: identified.value.cursor,
            swept_through: identified
                .value
                .swept_through_micros
                .map(|micros| WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(micros))),
        })
    }
}

/// Result of one bounded `PrincipalReceiptBirth` reclamation step.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReceiptBirthSweepOutcome {
    pub deleted: usize,
    pub scanned: usize,
    /// More pages remain in the current pass or the sweep was fenced mid-pass and should retry.
    pub more: bool,
    /// True if the sweeper lost tenure or observed a concurrent floor-row CAS before finishing.
    pub fenced: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthRow {
    owner: ReceiptBirthOwner,
    birth: ReceiptBirth,
}

impl ControlRecords {
    fn receipt_births(&self) -> Register<ReceiptBirthRow> {
        self.store().family(ControlFamily::PrincipalReceiptBirth.declaration())
    }

    fn receipt_birth_floors(&self) -> Register<ReceiptBirthFloorRow> {
        self.store().family(ControlFamily::PrincipalReceiptBirthFloor.declaration())
    }

    fn receipt_birth_floor_key(cell: &Cell) -> Result<RegisterKey> {
        ControlFamily::PrincipalReceiptBirthFloor.key(cell.as_str(), &["floor"])
    }

    /// The cell's durable monotone keeper-witnessed lower bound for bounded `PrincipalReceiptBirth` expiry.
    pub async fn receipt_birth_floor(&self, cell: &Cell) -> Result<Option<WitnessedLower>> {
        let key = Self::receipt_birth_floor_key(cell)?;
        Ok(self.receipt_birth_floors().read(&key).await?.map(|row| {
            WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(row.value.witnessed_lo_micros))
        }))
    }

    /// Advances the cell's durable keeper-witnessed floor monotonically. `witnessed_lo` must be a
    /// keeper-witnessed X-7 [`WitnessedLower`] (`earliest_end_us <= t_end`), never a raw reading or host wall clock.
    pub async fn advance_receipt_birth_floor(&self, cell: &Cell, witnessed_lo: WitnessedLower) -> Result<WitnessedLower> {
        let key = Self::receipt_birth_floor_key(cell)?;
        let outcome = self.receipt_birth_floors().update(&key, DEFAULT_CAS_BUDGET, |current| {
            if current.is_some_and(|row| row.witnessed_lo_micros >= witnessed_lo.as_micros()) {
                Ok(UpdateAction::Noop)
            } else {
                Ok(UpdateAction::Write(ReceiptBirthFloorRow {
                    witnessed_lo_micros: witnessed_lo.as_micros(),
                    sweep: current.and_then(|row| row.sweep),
                    cursor: current.and_then(|row| row.cursor.clone()),
                    swept_through_micros: current.and_then(|row| row.swept_through_micros),
                }))
            }
        }).await?.or_contended(&key)?;
        Ok(outcome.map_or(witnessed_lo, |row| {
            WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(row.value.witnessed_lo_micros))
        }))
    }

    /// Atomically advances the monotone floor (when `witnessed_lo` is `Some`) and claims a fresh monotone
    /// sweep tenure `(epoch, owner)` on `PrincipalReceiptBirthFloor`.
    ///
    /// Returns `Ok(None)` when no durable floor exists yet and `witnessed_lo` is `None`. When `owner`
    /// already holds tenure on an idle, already-swept floor with no new `witnessed_lo` advance and
    /// `force_fresh_tenure == false`, returns the existing lease without issuing a write.
    pub async fn claim_receipt_birth_sweep(
        &self,
        cell: &Cell,
        owner: Uuid,
        witnessed_lo: Option<WitnessedLower>,
        force_fresh_tenure: bool,
    ) -> Result<Option<ReceiptBirthSweepLease>> {
        let key = Self::receipt_birth_floor_key(cell)?;
        let floors = self.receipt_birth_floors();
        for attempt in 0..DEFAULT_CAS_BUDGET {
            let current = floors.read_identified(&key).await?;
            let current_floor = current.as_ref().map(|row| {
                WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(
                    row.value.witnessed_lo_micros,
                ))
            });
            let next_floor = match (current_floor, witnessed_lo) {
                (Some(cur), Some(lo)) => cur.max_floor(lo),
                (Some(cur), None) => cur,
                (None, Some(lo)) => lo,
                (None, None) => return Ok(None),
            };
            if !force_fresh_tenure
                && let Some(existing) = &current
                && existing.value.witnessed_lo_micros >= next_floor.as_micros()
                && existing.value.cursor.is_none()
                && existing.value.swept_through_micros.is_some_and(|done| done >= existing.value.witnessed_lo_micros)
                && existing.value.sweep.is_some_and(|sweep| sweep.owner == owner)
            {
                return Ok(Some(ReceiptBirthSweepLease::from_identified(existing.clone())?));
            }
            let next_epoch = current
                .as_ref()
                .and_then(|row| row.value.sweep.map(|sweep| sweep.epoch))
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| {
                    Anomaly::from_code(rtdb_store::errors::STORE, "Receipt birth sweep tenure epoch overflowed")
                })?;
            let tenure = ReceiptBirthSweepTenure { epoch: next_epoch, owner };
            let next_row = ReceiptBirthFloorRow {
                witnessed_lo_micros: next_floor.as_micros(),
                sweep: Some(tenure),
                cursor: current.as_ref().and_then(|row| row.value.cursor.clone()),
                swept_through_micros: current.as_ref().and_then(|row| row.value.swept_through_micros),
            };
            let mut prepared = floors.prepare_cas(&key, current.as_ref(), &next_row)?;
            match floors.send(&mut prepared).await? {
                SendOutcome::Applied(tag) => {
                    return Ok(Some(ReceiptBirthSweepLease {
                        floor: next_floor,
                        tenure,
                        floor_tag: tag,
                        floor_write: prepared.write_id(),
                        cursor: next_row.cursor,
                        swept_through: next_row.swept_through_micros.map(|micros| {
                            WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(micros))
                        }),
                    }));
                }
                SendOutcome::NotApplied => {
                    if attempt + 1 < DEFAULT_CAS_BUDGET {
                        tokio::time::sleep(std::time::Duration::from_micros(100 << attempt.min(6))).await;
                    }
                }
                SendOutcome::Unknown => match floors.settle(&prepared).await? {
                    WriteSettlement::Applied(landed) => {
                        return Ok(Some(ReceiptBirthSweepLease::from_identified(landed)?));
                    }
                    WriteSettlement::NotApplied(_) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_) => {
                        return Err(Anomaly::from_code(
                            rtdb_store::errors::OUTCOME_UNKNOWN,
                            "Receipt birth sweep tenure CAS outcome is unknown",
                        ));
                    }
                },
            }
        }
        Err(Anomaly::from_code(
            rtdb_store::errors::CAS_CONTENDED,
            format!("Receipt birth sweep tenure claim contended on {key}"),
        ))
    }

    async fn floor_matches_lease(&self, cell: &Cell, lease: &ReceiptBirthSweepLease, deadline: IrreversibleDeadline) -> Result<bool> {
        let key = Self::receipt_birth_floor_key(cell)?;
        let Some(current) = self.receipt_birth_floors().read_identified(&key).await? else {
            return Ok(false);
        };
        let current_floor = WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(
            current.value.witnessed_lo_micros,
        ));
        Ok(current.tag == lease.floor_tag
            && current.write == lease.floor_write
            && current.value.sweep == Some(lease.tenure)
            && lapsed_deadline(deadline, Some(current_floor)))
    }

    /// Executes one bounded, cursor-paginated, tenure-fenced sweep page under `lease`.
    ///
    /// Every delete re-reads the candidate row (`read_identified`), verifies its decoded bounded horizon
    /// against `lease.floor` (preserving all perpetual and unexpired bounded rows), re-checks the durable
    /// `PrincipalReceiptBirthFloor` row's exact `(tag, write_id, tenure)` and floor value, and deletes
    /// conditionally via `delete_tagged`. The durable cursor and completion floor are committed via CAS
    /// against `lease.floor_tag`.
    pub async fn sweep_expired_receipt_births_page(
        &self,
        cell: &Cell,
        lease: &ReceiptBirthSweepLease,
        page_limit: usize,
        delete_limit: usize,
    ) -> Result<ReceiptBirthSweepOutcome> {
        let page_limit = page_limit.min(MAX_RECEIPT_BIRTH_SWEEP_PAGE);
        let delete_limit = delete_limit.min(MAX_RECEIPT_BIRTH_SWEEP_PAGE);
        if page_limit == 0 || delete_limit == 0 {
            return Ok(ReceiptBirthSweepOutcome::default());
        }
        if !self.floor_matches_lease(cell, lease, IrreversibleDeadline::at(lease.floor.as_micros())).await? {
            return Ok(ReceiptBirthSweepOutcome { deleted: 0, scanned: 0, more: true, fenced: true });
        }

        let family = ControlFamily::PrincipalReceiptBirth;
        let prefix = family.prefix(cell.as_str(), &[])?;
        let register = self.receipt_births();
        let page = register.list_page(&prefix, lease.cursor(), page_limit).await?;

        let mut deleted = 0usize;
        let mut scanned = 0usize;
        let mut last_processed: Option<String> = None;
        let mut stopped_early = false;

        for full in &page {
            if let Some(after) = lease.cursor()
                && full.as_str() <= after
            {
                return Err(Anomaly::from_code(
                    rtdb_store::errors::STORE,
                    "Receipt birth listing cursor did not advance strictly",
                ));
            }
            if let Some(prev) = last_processed.as_deref()
                && full.as_str() <= prev
            {
                return Err(Anomaly::from_code(
                    rtdb_store::errors::STORE,
                    "Receipt birth listing returned out-of-order keys",
                ));
            }

            let Some(rest) = full.strip_prefix(prefix.as_str()) else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let mut parts = rest.split('/');
            let (Some(owner_hex), Some(key_hex), None) = (parts.next(), parts.next(), parts.next()) else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Some(issued_key) = decode_hex_bytes(key_hex) else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Some(key_horizon) = RetryIdentity::horizon_of_ledger_bytes(&issued_key)? else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            if !lapsed_deadline(IrreversibleDeadline::at(key_horizon.0), Some(lease.floor)) {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            if deleted >= delete_limit {
                stopped_early = true;
                break;
            }
            let Ok(reg_key) = family.key(cell.as_str(), &[owner_hex, key_hex]) else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let Some(observed) = register.read_identified(&reg_key).await? else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            // Verify decoded row integrity and preserve perpetual or unexpired bounded bindings.
            let Some(horizon) = observed.value.owner.issued_key.horizon() else {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            };
            let row_deadline = IrreversibleDeadline::at(horizon.0);
            if observed.value.owner.key(cell)? != reg_key || !lapsed_deadline(row_deadline, Some(lease.floor)) {
                last_processed = Some(full.clone());
                scanned += 1;
                continue;
            }
            // Re-verify durable floor & owner tenure (tag + WriteId + epoch/owner) immediately before delete.
            if !self.floor_matches_lease(cell, lease, row_deadline).await? {
                return Ok(ReceiptBirthSweepOutcome { deleted, scanned, more: true, fenced: true });
            }
            let mut delete = register.prepare_delete(&reg_key, &observed)?;
            match register.send_delete(&mut delete).await? {
                DeleteSendOutcome::Deleted => deleted += 1,
                DeleteSendOutcome::Absent => {}
                DeleteSendOutcome::Conflict => {
                    // Concurrent replacement changed the row (tag, write); leave cursor before this
                    // key so the next pass re-inspects the successor row rather than deleting or skipping it.
                    stopped_early = true;
                    break;
                }
                DeleteSendOutcome::Unknown => match register.settle_delete(&delete).await? {
                    DeleteSettlement::Absent => deleted += 1,
                    DeleteSettlement::Pending(_) | DeleteSettlement::Superseded(_) => {
                        stopped_early = true;
                        break;
                    }
                },
            }
            last_processed = Some(full.clone());
            scanned += 1;
        }

        let reached_end = !stopped_early && page.len() < page_limit;
        let next_cursor = if reached_end {
            None
        } else {
            last_processed.or_else(|| lease.cursor.clone())
        };
        let next_swept_through = if reached_end {
            Some(lease.swept_through.map_or(lease.floor, |prev| prev.max_floor(lease.floor)))
        } else {
            lease.swept_through
        };
        let floor_key = Self::receipt_birth_floor_key(cell)?;
        let next_row = ReceiptBirthFloorRow {
            witnessed_lo_micros: lease.floor.as_micros(),
            sweep: Some(lease.tenure),
            cursor: next_cursor,
            swept_through_micros: next_swept_through.map(WitnessedLower::as_micros),
        };
        match self.receipt_birth_floors().cas(&floor_key, Some(&lease.floor_tag), &next_row).await? {
            CasOutcome::Applied(_) => Ok(ReceiptBirthSweepOutcome {
                deleted,
                scanned,
                more: !reached_end,
                fenced: false,
            }),
            CasOutcome::Conflict => Ok(ReceiptBirthSweepOutcome {
                deleted,
                scanned,
                more: true,
                fenced: true,
            }),
        }
    }

    /// Claims tenure (advancing the monotone floor when `witnessed_lo` is supplied) and runs one bounded
    /// sweep page. When `skip_if_idle` is true and no cursor or floor advance is pending, performs zero
    /// listing or deletion work.
    pub async fn reclaim_expired_receipt_births_owned(
        &self,
        cell: &Cell,
        owner: Uuid,
        witnessed_lo: Option<WitnessedLower>,
        page_limit: usize,
        delete_limit: usize,
        skip_if_idle: bool,
    ) -> Result<ReceiptBirthSweepOutcome> {
        let Some(lease) = self.claim_receipt_birth_sweep(cell, owner, witnessed_lo, !skip_if_idle).await? else {
            return Ok(ReceiptBirthSweepOutcome::default());
        };
        if skip_if_idle && !lease.has_work() {
            return Ok(ReceiptBirthSweepOutcome::default());
        }
        self.sweep_expired_receipt_births_page(cell, &lease, page_limit, delete_limit).await
    }

    /// Deletes up to `limit` expired bounded `PrincipalReceiptBirth` records behind the cell's durable
    /// floor in one bounded, cursor-paginated, tenure-fenced pass. Perpetual bindings and records above
    /// the floor are never deleted.
    pub async fn reclaim_expired_receipt_births(&self, cell: &Cell, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let outcome = self
            .reclaim_expired_receipt_births_owned(cell, Uuid::new_v4(), None, limit, limit, false)
            .await?;
        Ok(outcome.deleted)
    }

    pub async fn receipt_birth(&self, cell: &Cell, owner: &ReceiptBirthOwner) -> Result<Option<ReceiptBirth>> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let prepared = read_birth(&self.receipt_births(), &key, owner).await;
        owner.claim(self, cell, prepared).await
    }

    pub async fn bind_receipt_birth(
        &self, cell: &Cell, owner: ReceiptBirthOwner, birth: ReceiptBirth, pool: &Pool,
    ) -> Result<ReceiptBirth> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let register = self.receipt_births();
        let prepared = async {
            if let Some(original) = read_birth(&register, &key, &owner).await? {
                return Ok(original);
            }

            let realm = CellName::try_from(cell.as_str().to_owned())?;
            let binding = self.binding(cell, birth.database).await?.ok_or_else(not_admitted)?;
            if !birth.valid() || birth.feed_key != rtdb_log::feed_key::at_birth(&binding.birth.feed_key, birth.database.0)
                || !binding.access.admits(owner.actor.member_in(&realm))
                || !self.read_route(cell, birth.database).await?.is_some_and(|route| route.value.pool == *pool)
            {
                return Err(not_admitted());
            }

            let actor = digest(Purpose::TerminalRevocation, &owner.actor);
            let row = ReceiptBirthRow { owner: owner.clone(), birth };
            let created = self.order_with_terminal_revocations(cell, |snapshot| {
                if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
                Ok(register.create(&key, &row))
            }).await.map_err(Anomaly::with_prior_use_unknown)?;
            match created {
                CasOutcome::Applied(_) => Ok(row.birth),
                CasOutcome::Conflict => read_birth(&register, &key, &owner).await?.ok_or_else(unknown_birth),
            }
        }.await;
        owner.claim(self, cell, prepared).await
    }
}

async fn read_birth(
    register: &Register<ReceiptBirthRow>, key: &RegisterKey, owner: &ReceiptBirthOwner,
) -> Result<Option<ReceiptBirth>> {
    let Some(row) = register.read(key).await.map_err(Anomaly::with_prior_use_unknown)? else { return Ok(None) };
    if row.value.owner != *owner || !row.value.birth.valid() {
        return Err(unknown_birth());
    }
    Ok(Some(row.value.birth))
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(crate::errors::ACCESS_DENIED, "Receipt birth is unavailable to this actor").with_prior_use_unknown()
}

fn unknown_birth() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "The original receipt birth cannot be established").with_prior_use_unknown()
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    for chunk in hex.as_bytes().chunks_exact(2) {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use rtdb_database::attached::TenantAccess;
    use rtdb_store::register::{RegisterStore, encode_envelope};
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    use super::*;

    fn lo(micros: i64) -> WitnessedLower {
        WitnessedLower::from_persisted_widened(Timestamp(micros))
    }

    fn owner(subject: &str, key: u8) -> ReceiptBirthOwner { incarnate(subject, 1, key) }

    fn incarnate(subject: &str, incarnation: u8, key: u8) -> ReceiptBirthOwner {
        ReceiptBirthOwner::new(TenantSelector::Local {
            realm: CellName::try_from("c1".to_owned()).unwrap(), subject: subject.to_owned(),
            incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16]),
        }, RetryIdentity::perpetual([key.max(1); 16]).unwrap())
    }

    async fn publish(records: &ControlRecords, cell: &Cell, pool: &Pool, id: u128, name: &str) -> ReceiptBirth {
        let database = Db(Uuid::from_u128(id));
        let mut birth = super::super::NamedRecord::new(name);
        birth.birth_access = Some(TenantAccess::for_local(CellName::try_from("c1".to_owned()).unwrap(), "ada", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16])).unwrap());
        records.create_named(cell, database, &birth).await.unwrap().applied().unwrap();
        records.claim_route(cell, name, pool, database, false).await.unwrap();
        ReceiptBirth::new(database, database.0.as_bytes().to_vec(), 7, [1; 32], rtdb_value::id::Place::Home).unwrap()
    }

    #[tokio::test]
    async fn a_rebound_name_does_not_replace_the_original_principal_key_birth() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let owner = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), None);
        assert_eq!(records.bind_receipt_birth(&cell, owner.clone(), original.clone(), &pool).await.unwrap(), original);

        let replacement = publish(&records, &cell, &pool, 2, "orders").await;
        assert_ne!(replacement, original);
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), Some(original.clone()));
        assert_eq!(records.bind_receipt_birth(&cell, owner, replacement, &pool).await.unwrap(), original);
    }

    /// N-L2 (I3): the next holder of a name meets no binding its predecessor made under the same key, and binds its own.
    #[tokio::test]
    async fn a_reassigned_name_neither_reads_nor_occupies_its_predecessors_binding() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let (first, second) = (incarnate("ada", 1, 1), incarnate("ada", 2, 1));
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, first.clone(), original.clone(), &pool).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &second).await.unwrap(), None);
        let own = publish(&records, &cell, &pool, 2, "accounts").await;
        assert_eq!(records.bind_receipt_birth(&cell, second.clone(), own.clone(), &pool).await.unwrap(), own);
        assert_eq!(records.receipt_birth(&cell, &second).await.unwrap(), Some(own));
        assert_eq!(records.receipt_birth(&cell, &first).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn racing_births_for_one_key_both_observe_the_same_selection() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let owner = owner("ada", 2);
        let a = publish(&records, &cell, &pool, 1, "orders").await;
        let b = publish(&records, &cell, &pool, 2, "accounts").await;
        let a = ReceiptBirth::new(a.database(), a.feed_key, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let b = ReceiptBirth::new(b.database(), b.feed_key, 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let (left, right) = tokio::join!(
            records.bind_receipt_birth(&cell, owner.clone(), a.clone(), &pool),
            records.bind_receipt_birth(&cell, owner.clone(), b.clone(), &pool),
        );
        let left = left.unwrap();
        assert_eq!(left, right.unwrap());
        assert!([a, b].contains(&left));
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), Some(left));
    }

    #[tokio::test]
    async fn a_binding_outlives_its_keys_horizon_and_another_horizon_is_another_key() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let keyed = |horizon| {
            let key = RetryIdentity::bounded(rtdb_value::timestamp::Timestamp(horizon), [7; 16]).unwrap();
            ReceiptBirthOwner { issued_key: key, ..owner("ada", 1) }
        };
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, keyed(0), original.clone(), &pool).await.unwrap();
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let reopened = ControlRecords::on(store);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(0), replacement.clone(), &pool).await.unwrap(), original);
        assert_eq!(reopened.receipt_birth(&cell, &keyed(0)).await.unwrap(), Some(original));
        assert_eq!(reopened.receipt_birth(&cell, &keyed(1)).await.unwrap(), None);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(1), replacement.clone(), &pool).await.unwrap(), replacement);
    }

    #[tokio::test]
    async fn a_previous_binding_format_is_indeterminate() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let row = serde_json::json!({
            "owner": &holder,
            "birth": { "database": original.database(), "feed_key": original.feed_key() }
        });
        let legacy = encode_envelope(1, &row).unwrap();
        let key = holder.key(&cell).unwrap();
        records.store().create(key.as_str(), legacy).await.unwrap().applied().unwrap();

        let lookup = records.receipt_birth(&cell, &holder).await.unwrap_err();
        let claim = records.bind_receipt_birth(&cell, holder, original, &pool).await.unwrap_err();
        for error in [lookup, claim] {
            assert_eq!(error.code, rtdb_store::errors::FORMAT_UNSUPPORTED);
            assert!(error.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn another_actor_cannot_observe_a_key_or_bind_the_private_birth() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let substitute = ReceiptBirth::new(original.database(), vec![9], 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let denied = records.bind_receipt_birth(&cell, owner("ada", 1), substitute, &pool).await.unwrap_err();
        assert!(denied.prior_use_unknown());
        records.bind_receipt_birth(&cell, owner("ada", 1), original.clone(), &pool).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 2)).await.unwrap(), None);

        let unavailable = ReceiptBirth::new(Db(Uuid::from_u128(2)), vec![1], 7, [1; 32], rtdb_value::id::Place::Home).unwrap();
        let hidden = records.bind_receipt_birth(&cell, owner("basil", 1), original, &pool).await.unwrap_err();
        let absent = records.bind_receipt_birth(&cell, owner("basil", 1), unavailable, &pool).await.unwrap_err();
        assert_eq!((hidden.code, hidden.message), (absent.code, absent.message));
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_revoked_actor_cannot_claim_a_prepared_receipt_birth_or_miss() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool).await.unwrap();
        let prepared = records.receipt_birth(&cell, &holder).await.unwrap();
        assert_eq!(prepared.as_ref(), Some(&original));
        let absent = owner("ada", 2);
        assert_eq!(records.receipt_birth(&cell, &absent).await.unwrap(), None);

        records.revoke_principal(&cell, digest(Purpose::TerminalRevocation, &holder.actor)).await.unwrap();
        let withheld = holder.claim(&records, &cell, Ok(prepared)).await.unwrap_err();
        let withheld_miss = absent.claim(&records, &cell, Ok(None::<ReceiptBirth>)).await.unwrap_err();
        for error in [withheld, withheld_miss] {
            assert_eq!(error.code, crate::errors::ACCESS_DENIED);
            assert!(error.prior_use_unknown());
        }
        assert!(records.bind_receipt_birth(&cell, absent, original, &pool).await.unwrap_err().prior_use_unknown());
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        let key = holder.key(&cell).unwrap();
        assert!(read_birth(&records.receipt_births(), &key, &holder).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn expired_bounded_receipt_births_reclaim_behind_monotone_floor_while_perpetual_bindings_stay() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let bounded_100 = ReceiptBirthOwner {
            issued_key: RetryIdentity::bounded(Timestamp(100), [1; 16]).unwrap(),
            ..owner("ada", 1)
        };
        let bounded_200 = ReceiptBirthOwner {
            issued_key: RetryIdentity::bounded(Timestamp(200), [2; 16]).unwrap(),
            ..owner("ada", 2)
        };
        let perpetual = ReceiptBirthOwner {
            issued_key: RetryIdentity::perpetual([0xff; 16]).unwrap(),
            ..owner("ada", 3)
        };

        records.bind_receipt_birth(&cell, bounded_100.clone(), original.clone(), &pool).await.unwrap();
        records.bind_receipt_birth(&cell, bounded_200.clone(), original.clone(), &pool).await.unwrap();
        records.bind_receipt_birth(&cell, perpetual.clone(), original.clone(), &pool).await.unwrap();

        // Without a durable floor, reclamation deletes nothing.
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 0);

        // Floor advances monotonically and never moves backwards.
        assert_eq!(records.advance_receipt_birth_floor(&cell, lo(100)).await.unwrap(), lo(100));
        assert_eq!(records.advance_receipt_birth_floor(&cell, lo(50)).await.unwrap(), lo(100));
        assert_eq!(records.receipt_birth_floor(&cell).await.unwrap(), Some(lo(100)));

        // Reclamation deletes only bounded_100; bounded_200 and perpetual stay.
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);
        assert_eq!(read_birth(&records.receipt_births(), &bounded_100.key(&cell).unwrap(), &bounded_100).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &bounded_200).await.unwrap(), Some(original.clone()));
        assert_eq!(records.receipt_birth(&cell, &perpetual).await.unwrap(), Some(original.clone()));

        // Post-delete lookup and rebind of the expired bounded key refuse with KeyExpired + prior_use_unknown,
        // never returning None or rebinding to replacement.
        let lookup_err = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(lookup_err.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(lookup_err.prior_use_unknown());
        let bind_err = records.bind_receipt_birth(&cell, bounded_100.clone(), replacement.clone(), &pool).await.unwrap_err();
        assert_eq!(bind_err.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(bind_err.prior_use_unknown());

        // Even if a delayed create resurrects the deleted expired row, lookup/bind still refuse and the next sweep deletes it.
        let resurrected = ReceiptBirthRow { owner: bounded_100.clone(), birth: replacement.clone() };
        records.receipt_births().create(&bounded_100.key(&cell).unwrap(), &resurrected).await.unwrap();
        let after_resurrect = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(after_resurrect.code, rtdb_tx::errors::KEY_EXPIRED);
        assert!(after_resurrect.prior_use_unknown());
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);

        // Even at Timestamp::MAX, the perpetual binding is never deleted or expired.
        let max_lo = WitnessedLower::from_persisted_widened(Timestamp::MAX);
        assert_eq!(records.advance_receipt_birth_floor(&cell, max_lo).await.unwrap(), max_lo);
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);
        assert_eq!(records.receipt_birth(&cell, &perpetual).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn bounded_paginated_sweep_resumes_from_durable_cursor_across_restarts_past_perpetual_rows() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let mut perpetuals = Vec::new();
        for i in 1u8..=8 {
            let holder = ReceiptBirthOwner {
                issued_key: RetryIdentity::perpetual([i; 16]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool).await.unwrap();
            perpetuals.push(holder);
        }
        let mut expired = Vec::new();
        for i in 1u8..=4 {
            let holder = ReceiptBirthOwner {
                issued_key: RetryIdentity::bounded(Timestamp(100), [i; 16]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool).await.unwrap();
            expired.push(holder);
        }
        let live_bounded = ReceiptBirthOwner {
            issued_key: RetryIdentity::bounded(Timestamp(500), [9; 16]).unwrap(),
            ..owner("ada", 9)
        };
        records.bind_receipt_birth(&cell, live_bounded.clone(), original.clone(), &pool).await.unwrap();

        let owner_a = Uuid::from_u128(10);
        let first = records
            .reclaim_expired_receipt_births_owned(&cell, owner_a, Some(lo(100)), 3, 3, true)
            .await
            .unwrap();
        assert!(first.more, "bounded page of 3 must leave cursor for remaining keys");
        assert!(!first.fenced);

        // Simulate Control restart with a fresh ControlRecords handle and new Control instance id,
        // without supplying any new keeper witness (completely idle cell draining durable cursor).
        let restarted = ControlRecords::on(store);
        let owner_b = Uuid::from_u128(20);
        let lease_after_restart = restarted
            .claim_receipt_birth_sweep(&cell, owner_b, None, false)
            .await
            .unwrap()
            .expect("durable floor and cursor survive restart");
        assert!(lease_after_restart.cursor().is_some(), "durable cursor must resume mid-pass");
        assert!(lease_after_restart.has_work());

        let mut total_deleted = first.deleted;
        let mut steps = 0usize;
        loop {
            steps += 1;
            assert!(steps <= 16, "bounded cursor sweep must terminate without rescanning from start");
            let step = restarted
                .reclaim_expired_receipt_births_owned(&cell, owner_b, None, 3, 3, true)
                .await
                .unwrap();
            assert!(!step.fenced);
            total_deleted += step.deleted;
            if !step.more {
                break;
            }
        }
        assert_eq!(total_deleted, expired.len());

        // Once the pass wraps to None, an idle tick with no floor advance has zero work.
        let idle = restarted
            .claim_receipt_birth_sweep(&cell, owner_b, None, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(idle.cursor(), None);
        assert_eq!(idle.swept_through(), Some(lo(100)));
        assert!(!idle.has_work());

        for holder in &expired {
            assert_eq!(read_birth(&restarted.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
            let err = restarted.receipt_birth(&cell, holder).await.unwrap_err();
            assert_eq!(err.code, rtdb_tx::errors::KEY_EXPIRED);
            assert!(err.prior_use_unknown());
        }
        for holder in &perpetuals {
            assert_eq!(restarted.receipt_birth(&cell, holder).await.unwrap(), Some(original.clone()));
        }
        assert_eq!(restarted.receipt_birth(&cell, &live_bounded).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn stalled_retired_owner_cannot_delete_or_clobber_cursor_after_takeover_or_id_reuse() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let expired_a = ReceiptBirthOwner {
            issued_key: RetryIdentity::bounded(Timestamp(100), [1; 16]).unwrap(),
            ..owner("ada", 1)
        };
        let expired_b = ReceiptBirthOwner {
            issued_key: RetryIdentity::bounded(Timestamp(100), [2; 16]).unwrap(),
            ..owner("ada", 2)
        };
        records.bind_receipt_birth(&cell, expired_a.clone(), original.clone(), &pool).await.unwrap();
        records.bind_receipt_birth(&cell, expired_b.clone(), original.clone(), &pool).await.unwrap();

        // Owner o1 acquires epoch 1 lease and stalls before deleting.
        let o1 = Uuid::from_u128(1);
        let o2 = Uuid::from_u128(2);
        let stale_o1_lease = records
            .claim_receipt_birth_sweep(&cell, o1, Some(lo(100)), true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stale_o1_lease.tenure(), ReceiptBirthSweepTenure { epoch: 1, owner: o1 });

        // Replacement owner o2 takes over (epoch 2).
        let o2_lease = records
            .claim_receipt_birth_sweep(&cell, o2, None, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(o2_lease.tenure(), ReceiptBirthSweepTenure { epoch: 2, owner: o2 });
        assert_ne!(o2_lease.floor_write(), stale_o1_lease.floor_write());

        // Stalled o1 wakes up: fenced immediately, zero rows deleted.
        let fenced_after_takeover = records
            .sweep_expired_receipt_births_page(&cell, &stale_o1_lease, 64, 64)
            .await
            .unwrap();
        assert!(fenced_after_takeover.fenced);
        assert_eq!(fenced_after_takeover.deleted, 0);
        assert!(read_birth(&records.receipt_births(), &expired_a.key(&cell).unwrap(), &expired_a).await.unwrap().is_some());
        assert!(read_birth(&records.receipt_births(), &expired_b.key(&cell).unwrap(), &expired_b).await.unwrap().is_some());

        // Even if o1's exact UUID is later reused (epoch 3), stale_o1_lease (epoch 1, old WriteId) is still fenced!
        let reused_o1_lease = records
            .claim_receipt_birth_sweep(&cell, o1, None, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reused_o1_lease.tenure(), ReceiptBirthSweepTenure { epoch: 3, owner: o1 });
        assert_ne!(reused_o1_lease.floor_write(), stale_o1_lease.floor_write());

        let fenced_after_id_reuse = records
            .sweep_expired_receipt_births_page(&cell, &stale_o1_lease, 64, 64)
            .await
            .unwrap();
        assert!(fenced_after_id_reuse.fenced);
        assert_eq!(fenced_after_id_reuse.deleted, 0);
        assert!(read_birth(&records.receipt_births(), &expired_a.key(&cell).unwrap(), &expired_a).await.unwrap().is_some());

        // Only the active epoch 3 lease succeeds and deletes both expired rows.
        let active = records
            .sweep_expired_receipt_births_page(&cell, &reused_o1_lease, 64, 64)
            .await
            .unwrap();
        assert!(!active.fenced);
        assert!(!active.more);
        assert_eq!(active.deleted, 2);
        assert_eq!(read_birth(&records.receipt_births(), &expired_a.key(&cell).unwrap(), &expired_a).await.unwrap(), None);
        assert_eq!(read_birth(&records.receipt_births(), &expired_b.key(&cell).unwrap(), &expired_b).await.unwrap(), None);
    }

    #[tokio::test]
    async fn idle_cell_drains_remaining_cursor_without_new_witness_once_floor_is_durable() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        // Without any durable floor and without a keeper witness, idle sweep does nothing.
        let owner_id = Uuid::from_u128(42);
        let empty = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, 64, 64, true)
            .await
            .unwrap();
        assert_eq!(empty, ReceiptBirthSweepOutcome::default());

        for i in 1u8..=3 {
            let holder = ReceiptBirthOwner {
                issued_key: RetryIdentity::bounded(Timestamp(100), [i; 16]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder, original.clone(), &pool).await.unwrap();
        }
        records.advance_receipt_birth_floor(&cell, lo(100)).await.unwrap();

        // Now even with witnessed_lo == None (e.g. zero live data-pool nodes), bounded steps drain all 3 rows.
        let step1 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step1.deleted, 2);
        assert!(step1.more);

        let step2 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step2.deleted, 1);
        assert!(!step2.more);

        // Next idle call with no new witness sees has_work == false and skips scanning.
        let step3 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step3, ReceiptBirthSweepOutcome::default());
    }
}
