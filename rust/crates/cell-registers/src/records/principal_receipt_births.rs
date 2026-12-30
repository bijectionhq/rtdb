//! Control resolves a full key in its authenticated actor's namespace before first admission.
//!
//! Every key here is a ledger key with a horizon at most an hour ahead of its binding, so every binding ends by itself.
//! Its register name and its row hold the digests of the actor and of the key and no clear text of either. The digests
//! are plain: they do not protect against guessing. They only keep clear text out of names, listings and logs until the
//! horizon.
//!
//! A binding may be deleted only after Control has durably
//! recorded a monotone keeper-witnessed lower bound (`PrincipalReceiptBirthFloor`) at or above the key's
//! embedded horizon. Both lookup and bind re-check that durable floor before and after touching the birth
//! register, so a deleted (or concurrently resurrected) expired bounded binding is refused with `KeyExpired`
//! (`prior_use_unknown`) and can never be misread as unused or bound to a fresh database.
//!
//! Reclamation progresses in bounded, restartable pages keyed by a durable cursor and monotone owner tenure
//! stored atomically inside `PrincipalReceiptBirthFloor`. Every deletion verifies the decoded row's bounded
//! horizon against the current floor row's exact `(tag, write_id, tenure)` before issuing a conditional
//! `delete_tagged`, so a stalled or retired owner can never delete a successor's row or overwrite its cursor.

use std::{convert::Infallible, ops::ControlFlow};

use rtdb_domain::{names::CellName, tenant::PrincipalIdentity};
use rtdb_effects::plan::drive;
use rtdb_store::{removable_family, register::{
    Attempts, Exchanged, Identified, PreparedDelete, RemovableRegister, Ruling, SendOutcome,
    UpdateOutcome, WriteId, WriteSettlement, unsettled,
}};
use rtdb_trust::actor::{Purpose, digest, terminal_revocation};
use {
    rtdb_storage_encoding::hash::Digest as ActorDigest,
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::ordered_hex::hex_bytes,
    rtdb_domain::{lapse::{WitnessedLower, lapsed}, retry_identity::{BoundedIdentity, INVALID_RETRY_IDENTITY, RetryIdentity}},
};
use serde::{Deserialize, Serialize};

use super::{Disorder, KeyPage, ReceiptLeader, drop_row_run::{self, Act, Dropped, Tally, Told}, receipt_clock::Publication};
use super::{
    CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Pool, Register, RegisterKey,
    Tag, Uuid,
};
use super::sweep_step::{is_swept, next_tenure};
use crate::receipt_expiry_step::{advancing, pass_bound, swept_through};
use crate::timing::{ForkTimeWitness, TargetClockPolicy, ValidatedClockBounds};

#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves that nothing here overflows and every index is in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod births_step;
use births_step::{self as step, BirthTurn};

/// Explicit time and policy evidence supplied to birth-floor advancement and sweep claim paths.
///
/// Advancing `PrincipalReceiptBirthFloor` requires a validated [`ForkTimeWitness`] whose
/// `policy_floor` covers the cell's admissible [`TargetClockPolicy`] (joined with any previously
/// persisted `policy_floor`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BirthFloorAdvanceEvidence {
    /// Claim only work already authorized by the durable birth floor.
    DrainOnly,
    /// No live time witness was obtained on this step; never advance `PrincipalReceiptBirthFloor`,
    /// while still permitting bounded cleanup behind an already-persisted durable floor.
    NoWitness { target_policy: TargetClockPolicy },
    /// A verified keeper `ForkTime` witness paired with the cell's admissible clock policy.
    Witness {
        witness: ForkTimeWitness,
        target_policy: TargetClockPolicy,
    },
}

/// Outcome of attempting to advance `PrincipalReceiptBirthFloor` with a [`ForkTimeWitness`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BirthFloorAdvance {
    /// Durable floor is now at least the returned [`WitnessedLower`] under a covering policy.
    Floor(WitnessedLower),
    /// `witness.policy_floor()` did not cover the required policy; the durable floor was NOT advanced.
    UncoveredPolicy {
        witness_policy: ValidatedClockBounds,
        target_policy: ValidatedClockBounds,
    },
}

/// Upper bound on keys listed or deleted in a single bounded `PrincipalReceiptBirth` reclamation step.
pub const MAX_RECEIPT_BIRTH_SWEEP_PAGE: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirth {
    database: Db,
    feed_key: Vec<u8>,
    first_claim: u64,
    namespace: [u8; 32],
    anchor: rtdb_storage_encoding::id::Place,
}

impl ReceiptBirth {
    pub fn new(database: Db, feed_key: Vec<u8>, first_claim: u64, namespace: [u8; 32], anchor: rtdb_storage_encoding::id::Place) -> Result<Self> {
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
    pub fn anchor(&self) -> rtdb_storage_encoding::id::Place { self.anchor }

    fn valid(&self) -> bool {
        step::names_a_feed(self.database.0.is_nil(), self.feed_key.len(), rtdb_domain::birth::MAX_FEED_KEY)
    }
}

/// The actor whose key it is, and the key. Control knows the actor from its chain, or by the word of the node that asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptBirthOwner {
    actor: PrincipalIdentity,
    issued_key: BoundedIdentity,
}

impl ReceiptBirthOwner {
    pub fn new(actor: PrincipalIdentity, issued_key: BoundedIdentity) -> Self {
        Self { actor, issued_key }
    }

    pub fn key(&self, cell: &Cell) -> Result<RegisterKey> {
        let realm = CellName::try_from(cell.as_str().to_owned())?;
        if self.actor.member_in(&realm).is_none() {
            return Err(not_admitted());
        }
        birth_key(cell, &digest(Purpose::ReceiptOwner, &self.actor), &self.issued_key)
    }

    /// Where Control records that this owner's actor is revoked for good.
    fn revocation(&self, cell: &Cell) -> Result<ActorDigest> {
        let realm = CellName::try_from(cell.as_str().to_owned())?;
        Ok(terminal_revocation(&self.actor.actor_key(&realm).ok_or_else(not_admitted)?))
    }

    fn row(&self, birth: ReceiptBirth) -> ReceiptBirthRow {
        ReceiptBirthRow { owner: digest(Purpose::ReceiptOwner, &self.actor), issued_key: self.issued_key.clone(), birth }
    }

    async fn claim<T>(&self, control: &ControlRecords, cell: &Cell, prepared: Result<T>) -> Result<T> {
        let floor = control.receipt_birth_floor(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        let horizon = self.issued_key.horizon();
        if lapsed(horizon, floor) {
            return Err(rtdb_domain::retry_key::expired_key(horizon).with_prior_use_unknown());
        }
        let actor = self.revocation(cell).map_err(Anomaly::with_prior_use_unknown)?;
        control.claim_with_terminal_revocations(cell, |snapshot| {
            if snapshot.get(&actor).is_some() { return Err(not_admitted()); }
            prepared
        }).await.map_err(Anomaly::with_prior_use_unknown)
    }
}

/// Durable owner tenure for bounded `PrincipalReceiptBirth` reclamation sweeps.
///
/// `epoch` increases monotonically on every claim or takeover and `authority` binds the cell's active
/// `AuthorityCut` incarnation, so a stalled or retired owner (even if an instance identifier were ever
/// reused) or an old cursor crossing an authority change cannot satisfy a successor's tenure.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirthSweepTenure {
    pub epoch: u64,
    pub owner: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority: Option<Uuid>,
}

/// Atomic mid-pass state for a bounded `PrincipalReceiptBirth` sweep.
///
/// Keeping `cursor`, `pass_floor_micros`, and `incomplete` as one value makes torn mid-pass state
/// unrepresentable:
/// - `pass_floor_micros` is frozen when a pass starts from `None`; on clean wrap-around,
///   `swept_through` advances only to `pass_floor_micros` (never to a higher floor that arrived
///   mid-pass after earlier keys were already skipped).
/// - `incomplete` records whether any candidate in this pass was deferred (concurrent conflict,
///   ambiguous delete settlement, or unreadable/malformed row) and stepped past to avoid head-of-line
///   starvation; while true, wrap-around resets `pass = None` without advancing `swept_through` so
///   the next pass re-inspects the deferred key.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptBirthSweepPass {
    pub cursor: String,
    pub pass_floor_micros: i64,
    pub incomplete: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthFloorRow {
    witnessed_lo_micros: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sweep: Option<ReceiptBirthSweepTenure>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pass: Option<ReceiptBirthSweepPass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    swept_through_micros: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    policy_floor: Option<ValidatedClockBounds>,
}

/// One sample for clock probe navigation, independent of sweep tenure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReceiptBirthSnapshot {
    pub lower: WitnessedLower,
    pub policy: Option<ValidatedClockBounds>,
    /// Every binding whose horizon lies at or below this bound is deleted, by a full pass that deferred none.
    pub swept_through: Option<WitnessedLower>,
}

/// Verified, tenure-bound snapshot of the durable `PrincipalReceiptBirthFloor` row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptBirthSweepLease {
    floor: WitnessedLower,
    tenure: ReceiptBirthSweepTenure,
    floor_tag: Tag,
    floor_write: WriteId,
    pass: Option<ReceiptBirthSweepPass>,
    swept_through: Option<WitnessedLower>,
    policy_floor: Option<ValidatedClockBounds>,
}

impl ReceiptBirthSweepLease {
    pub const fn floor(&self) -> WitnessedLower { self.floor }
    pub const fn tenure(&self) -> ReceiptBirthSweepTenure { self.tenure }
    pub const fn floor_write(&self) -> WriteId { self.floor_write }
    pub fn cursor(&self) -> Option<&str> { self.pass.as_ref().map(|pass| pass.cursor.as_str()) }
    pub fn pass(&self) -> Option<&ReceiptBirthSweepPass> { self.pass.as_ref() }
    pub const fn swept_through(&self) -> Option<WitnessedLower> { self.swept_through }
    pub const fn policy_floor(&self) -> Option<ValidatedClockBounds> { self.policy_floor }

    /// Whether a clean full pass at `floor` has not yet completed (either a durable pass cursor is
    /// mid-pass or `floor` has advanced past the last completed clean pass).
    pub fn has_work(&self) -> bool {
        !is_swept(self.pass.is_some(), true, self.swept_through.map(WitnessedLower::as_micros), self.floor.as_micros())
    }

    fn as_identified(&self) -> Identified<ReceiptBirthFloorRow> {
        Identified {
            value: ReceiptBirthFloorRow {
                witnessed_lo_micros: self.floor.as_micros(),
                sweep: Some(self.tenure),
                pass: self.pass.clone(),
                swept_through_micros: self.swept_through.map(WitnessedLower::as_micros),
                policy_floor: self.policy_floor,
            },
            tag: self.floor_tag.clone(),
            write: self.floor_write,
        }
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
            pass: identified.value.pass,
            swept_through: identified
                .value
                .swept_through_micros
                .map(|micros| WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(micros))),
            policy_floor: identified.value.policy_floor,
        })
    }
}

/// Result of one bounded `PrincipalReceiptBirth` reclamation step.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReceiptBirthSweepOutcome {
    pub deleted: usize,
    pub scanned: usize,
    /// Candidates deferred due to contention, ambiguous delete settlement, or unreadable row data.
    pub deferred: usize,
    /// More pages remain in the current pass, a newer floor arrived mid-pass, a deferred key needs
    /// retry, or the sweep was fenced mid-pass.
    pub more: bool,
    /// True if the sweeper lost tenure, authority changed, or observed a concurrent floor-row CAS.
    pub fenced: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiptBirthRow {
    owner: ActorDigest,
    issued_key: BoundedIdentity,
    birth: ReceiptBirth,
}

/// The two parts of a binding's register name, and the horizon of the key that the second one spells.
fn birth_parts(rest: &str) -> Option<([&str; 2], Timestamp)> {
    let mut parts = rest.split('/');
    let (Some(owner_hex), Some(key_hex), None) = (parts.next(), parts.next(), parts.next()) else { return None };
    let horizon = RetryIdentity::horizon_of_ledger_bytes(&decode_hex_bytes(key_hex)?).ok()??;
    Some(([owner_hex, key_hex], horizon))
}

/// What becomes of the floor row under the word of `witness`. A refusal names the policy that the witness does not cover.
fn floor_ruling(
    held: Option<&ReceiptBirthFloorRow>, witness: &ForkTimeWitness, target_policy: TargetClockPolicy,
) -> Ruling<ReceiptBirthFloorRow, ValidatedClockBounds> {
    let recorded = held.and_then(|row| row.policy_floor);
    let required = recorded.map_or(target_policy, |recorded| target_policy.join(recorded)).bounds();
    let ruling = advancing(
        held.map(|row| row.witnessed_lo_micros), recorded.is_some_and(|recorded| recorded.covers(required)),
        witness.covers(required.into_inner()), witness.safe_lower().as_micros(),
    );
    match ruling {
        Ruling::Keep => Ruling::Keep,
        Ruling::Write(floor) => Ruling::Write(ReceiptBirthFloorRow {
            witnessed_lo_micros: floor,
            sweep: held.and_then(|row| row.sweep),
            pass: held.and_then(|row| row.pass.clone()),
            swept_through_micros: held.and_then(|row| row.swept_through_micros),
            policy_floor: Some(required),
        }),
        Ruling::Refuse(()) => Ruling::Refuse(required),
    }
}

/// Whether nothing is left to sweep in `row` for an owner under `authority`.
fn is_row_swept(row: &ReceiptBirthFloorRow, same_authority: bool) -> bool {
    is_swept(row.pass.is_some(), same_authority, row.swept_through_micros, row.witnessed_lo_micros)
}

/// The floor row under a fresh tenure of `owner`. What another authority swept is discarded.
fn claimed_row(held: &ReceiptBirthFloorRow, owner: Uuid, authority: Option<Uuid>) -> Result<ReceiptBirthFloorRow> {
    let same_authority = held.sweep.is_none_or(|sweep| sweep.authority == authority);
    let next = next_tenure(held.sweep.map(|sweep| sweep.epoch), same_authority).ok_or_else(|| {
        Anomaly::from_code(rtdb_store::errors::STORE, "Receipt birth sweep tenure epoch overflowed")
    })?;
    let before = Some(held).filter(|_| next.goes_on);
    Ok(ReceiptBirthFloorRow {
        witnessed_lo_micros: held.witnessed_lo_micros,
        sweep: Some(ReceiptBirthSweepTenure { epoch: next.epoch, owner, authority }),
        pass: before.and_then(|row| row.pass.clone()),
        swept_through_micros: before.and_then(|row| row.swept_through_micros),
        policy_floor: held.policy_floor,
    })
}

/// Whether `owner` holds the tenure of `row` already and has nothing to sweep.
fn is_claimed(row: &ReceiptBirthFloorRow, owner: Uuid, authority: Option<Uuid>, fresh: bool) -> bool {
    step::keeps_tenure(
        fresh, row.sweep.is_some_and(|sweep| sweep.owner == owner),
        is_row_swept(row, row.sweep.is_none_or(|sweep| sweep.authority == authority)),
    )
}

/// The pass after a page of `lease`, the bound that is swept, and whether more is left. `cursor` is the last key that the
/// page judged.
fn after_page(
    lease: &ReceiptBirthSweepLease, ended: bool, cursor: Option<String>, incomplete: bool,
) -> (Option<ReceiptBirthSweepPass>, Option<WitnessedLower>, bool) {
    let pass_floor_micros = pass_bound(lease.pass.as_ref().map(|pass| pass.pass_floor_micros), lease.floor.as_micros());
    if !ended {
        return (cursor.map(|cursor| ReceiptBirthSweepPass { cursor, pass_floor_micros, incomplete }), lease.swept_through, true);
    }
    let swept = swept_through(lease.swept_through.map(WitnessedLower::as_micros), pass_floor_micros, !incomplete);
    let more = step::another_pass(incomplete, swept, lease.floor.as_micros());
    (None, swept.map(|micros| WitnessedLower::from_persisted_widened(Timestamp(micros))), more)
}

/// Rests after a lost attempt that another one follows.
async fn rest_after(clock: &dyn bijection_effects::Monotonic, attempt: usize) {
    if step::tries_again(attempt, DEFAULT_CAS_BUDGET) {
        clock.sleep(std::time::Duration::from_micros(100 << attempt.min(6))).await;
    }
}

/// Whether `row` belongs under the register name `key`.
fn stands_under(cell: &Cell, row: &ReceiptBirthRow, key: &RegisterKey) -> bool {
    birth_key(cell, &row.owner, &row.issued_key).is_ok_and(|expected| expected == *key)
}

/// The row of a write whose send had no answer. Nothing but the row itself shows that it landed.
fn settled(settlement: WriteSettlement<ReceiptBirthFloorRow>, unknown: &'static str) -> Result<Identified<ReceiptBirthFloorRow>> {
    match settlement {
        WriteSettlement::Applied(landed) => Ok(landed),
        WriteSettlement::NotApplied(_) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_) => {
            Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, unknown))
        }
    }
}

fn birth_page(tally: Tally, more: bool, fenced: bool) -> ReceiptBirthSweepOutcome {
    ReceiptBirthSweepOutcome { deleted: tally.deleted, scanned: tally.scanned, deferred: tally.deferred, more, fenced }
}

/// The register name of a binding. The nonce of a ledger key is a digest, so a key of another form is a client's own and
/// is refused before it can become a name.
fn birth_key(cell: &Cell, owner: &ActorDigest, issued_key: &BoundedIdentity) -> Result<RegisterKey> {
    if issued_key.nonce().len() != size_of::<ActorDigest>() {
        return Err(Anomaly::from_code(INVALID_RETRY_IDENTITY, "A receipt birth is bound under a derived ledger key"));
    }
    ControlFamily::PrincipalReceiptBirth.key(cell.as_str(), &[&hex_bytes(owner), &hex_bytes(issued_key.as_bytes())])
}

impl ControlRecords {
    fn receipt_births(&self) -> RemovableRegister<ReceiptBirthRow> {
        self.store().removable(removable_family!(ControlFamily::PrincipalReceiptBirth.declaration()))
    }

    fn receipt_birth_floors(&self) -> Register<ReceiptBirthFloorRow> {
        self.store().family(ControlFamily::PrincipalReceiptBirthFloor.declaration())
    }

    fn receipt_birth_floor_key(cell: &Cell) -> Result<RegisterKey> {
        ControlFamily::PrincipalReceiptBirthFloor.key(cell.as_str(), &["floor"])
    }

    /// The cell's durable monotone keeper-witnessed lower bound for bounded `PrincipalReceiptBirth` expiry.
    pub async fn receipt_birth_floor(&self, cell: &Cell) -> Result<Option<WitnessedLower>> {
        Ok(self.receipt_birth_snapshot(cell).await?.map(|sample| sample.lower))
    }

    /// Probe navigation compares against the lower bound from the same row as the policy.
    /// The publication path independently checks the current generation and policy.
    pub async fn receipt_birth_snapshot(
        &self, cell: &Cell,
    ) -> Result<Option<ReceiptBirthSnapshot>> {
        let key = Self::receipt_birth_floor_key(cell)?;
        Ok(self.receipt_birth_floors().read(&key).await?.map(|row| {
            let lower = WitnessedLower::from_persisted_widened(
                rtdb_value::timestamp::Timestamp(row.value.witnessed_lo_micros),
            );
            ReceiptBirthSnapshot {
                lower, policy: row.value.policy_floor,
                swept_through: row.value.swept_through_micros
                    .map(|micros| WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(micros))),
            }
        }))
    }

    /// Advances the cell's durable keeper-witnessed floor monotonically when `witness.policy_floor()`
    /// covers `target_policy` joined with any previously persisted `policy_floor`. Refuses to
    /// advance (performing zero writes) when policy coverage fails.
    pub(super) async fn advance_receipt_birth_floor(
        &self,
        cell: &Cell,
        witness: &ForkTimeWitness,
        target_policy: TargetClockPolicy,
    ) -> Result<BirthFloorAdvance> {
        let key = Self::receipt_birth_floor_key(cell)?;
        let witnessed_lo = witness.safe_lower();
        let answer = self.receipt_birth_floors().exchange(
            &key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| floor_ruling(held, witness, target_policy),
        ).await?;
        let outcome = match answer {
            Exchanged::Refused(required) => {
                return Ok(BirthFloorAdvance::UncoveredPolicy { witness_policy: witness.policy_floor(), target_policy: required });
            }
            Exchanged::Written(row) => UpdateOutcome::Applied(row),
            Exchanged::Kept(row) => UpdateOutcome::Unchanged(row),
            Exchanged::Contended => UpdateOutcome::Contended,
            Exchanged::Unsettled => return Err(unsettled(key.as_str())),
        }.or_contended(&key)?;
        Ok(BirthFloorAdvance::Floor(outcome.map_or(witnessed_lo, |row| {
            WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(row.value.witnessed_lo_micros))
        })))
    }

    async fn authority_matches(&self, cell: &Cell, authority: Option<Uuid>) -> bool {
        let Some(expected) = authority else {
            return true;
        };
        self.active_authority_incarnation(cell).await.is_ok_and(|active| active == expected)
    }

    /// Projects an authorized floor before claiming a fresh monotone sweep tenure `(epoch, owner, authority)` on `PrincipalReceiptBirthFloor`.
    ///
    /// Returns `Ok(None)` when no durable floor exists yet and `advance`
    /// cannot advance the floor (`NoWitness` or uncovered policy). When `authority` changes relative
    /// to the prior tenure, any mid-pass cursor and `swept_through` marker from the old authority are
    /// discarded while `policy_floor` is preserved monotonically.
    async fn claim_receipt_birth_sweep(
        &self,
        cell: &Cell,
        leader: impl ReceiptLeader,
        authority: Option<Uuid>,
        advance: BirthFloorAdvanceEvidence,
        force_fresh_tenure: bool,
    ) -> Result<Option<ReceiptBirthSweepLease>> {
        self.require_authority(cell, authority, "The requested authority epoch is unavailable for receipt birth sweep").await?;
        self.project_receipt_birth_floor(cell, leader, authority, advance).await?;
        for attempt in 0..DEFAULT_CAS_BUDGET {
            match self.try_claim_sweep(cell, leader, authority, force_fresh_tenure).await? {
                ControlFlow::Break(claimed) => return Ok(claimed),
                ControlFlow::Continue(()) => rest_after(self.store.space().monotonic(), attempt).await,
            }
        }
        Err(Anomaly::from_code(
            rtdb_store::errors::CONTENDED,
            format!("Receipt birth sweep tenure claim contended on {}", Self::receipt_birth_floor_key(cell)?),
        ))
    }

    async fn require_authority(&self, cell: &Cell, authority: Option<Uuid>, refusal: &'static str) -> Result<()> {
        if self.authority_matches(cell, authority).await { Ok(()) } else { Err(Anomaly::from_code(rtdb_store::errors::STORE, refusal)) }
    }

    /// Raises the durable floor by the witness of `advance`, where the policy of the cell admits it.
    async fn project_receipt_birth_floor(
        &self, cell: &Cell, leader: impl ReceiptLeader, authority: Option<Uuid>, advance: BirthFloorAdvanceEvidence,
    ) -> Result<()> {
        if let BirthFloorAdvanceEvidence::Witness { witness, target_policy } = advance {
            self.acquire_cell_policy(cell, target_policy.bounds()).await?;
            let snapshot = self.ready_clock(cell).await?;
            if witness.covers(snapshot.value.bounds.into_inner())
                && self.receipt_birth_floor(cell).await?.is_none_or(|prior| prior.as_micros() < witness.lo_micros())
            {
                if !leader.ranked(authority).await? {
                    return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Receipt birth leadership changed"));
                }
                self.decide_clock(cell, &snapshot, Publication::Birth { witness }).await?;
            }
        }
        Ok(())
    }

    /// One attempt to write a fresh tenure into the floor row. It goes on where another write came first, and ends without a
    /// lease where no floor stands yet.
    async fn try_claim_sweep(
        &self, cell: &Cell, leader: impl ReceiptLeader, authority: Option<Uuid>, force_fresh_tenure: bool,
    ) -> Result<ControlFlow<Option<ReceiptBirthSweepLease>>> {
        self.require_authority(cell, authority, "The requested authority epoch changed during receipt birth sweep claim").await?;
        let floors = self.receipt_birth_floors();
        let Some(floor) = floors.read_identified(&Self::receipt_birth_floor_key(cell)?).await? else {
            return Ok(ControlFlow::Break(None));
        };
        let owner = leader.instance();
        if is_claimed(&floor.value, owner, authority, force_fresh_tenure) {
            return Ok(ControlFlow::Break(Some(ReceiptBirthSweepLease::from_identified(floor)?)));
        }
        let value = claimed_row(&floor.value, owner, authority)?;
        let mut prepared = floors.prepare_replace(&floor, &value)?;
        if !leader.ranked(authority).await? {
            return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Receipt birth leadership changed"));
        }
        let landed = match floors.send(&mut prepared).await? {
            SendOutcome::Applied(tag) => Identified { value, tag, write: prepared.write_id() },
            SendOutcome::NotApplied => return Ok(ControlFlow::Continue(())),
            SendOutcome::Unknown => settled(floors.settle(&prepared).await?, "Receipt birth sweep tenure CAS outcome is unknown")?,
        };
        Ok(ControlFlow::Break(Some(ReceiptBirthSweepLease::from_identified(landed)?)))
    }

    async fn floor_matches_lease(&self, cell: &Cell, lease: &ReceiptBirthSweepLease, deadline: Timestamp) -> Result<bool> {
        if !self.authority_matches(cell, lease.tenure.authority).await {
            return Ok(false);
        }
        let key = Self::receipt_birth_floor_key(cell)?;
        let Some(current) = self.receipt_birth_floors().read_identified(&key).await? else {
            return Ok(false);
        };
        let current_floor = WitnessedLower::from_persisted_widened(rtdb_value::timestamp::Timestamp(
            current.value.witnessed_lo_micros,
        ));
        let stands = step::lease_stands(
            current.tag == lease.floor_tag, current.write == lease.floor_write, current.value.sweep == Some(lease.tenure),
        );
        Ok(stands && lapsed(deadline, Some(current_floor)))
    }

    /// Executes one bounded, cursor-paginated, tenure-fenced sweep page under `lease`.
    ///
    /// Every delete re-reads the candidate row (`read_identified`), verifies its decoded bounded horizon
    /// against `lease.floor` (preserving all unexpired rows), re-checks the active
    /// `AuthorityCut` incarnation (when bound) and the durable `PrincipalReceiptBirthFloor` row's exact
    /// `(tag, write_id, tenure)` and floor value, and deletes conditionally via `prepare_delete`/`send_delete`.
    /// Concurrent conflicts, ambiguous delete settlements, and per-row decode anomalies mark the pass
    /// `incomplete` and advance the cursor past the deferred key so remaining expired rows do not starve,
    /// while withholding `swept_through` advancement until a clean pass finishes. The durable pass state
    /// and completion floor commit via `prepare_replace`/`send`/`settle` against `lease`'s exact `(tag, write)`.
    pub async fn sweep_expired_receipt_births_page(
        &self,
        cell: &Cell,
        lease: &ReceiptBirthSweepLease,
        page_limit: usize,
        delete_limit: usize,
    ) -> Result<ReceiptBirthSweepOutcome> {
        let page_limit = step::page_bound(page_limit, MAX_RECEIPT_BIRTH_SWEEP_PAGE);
        let delete_limit = step::page_bound(delete_limit, MAX_RECEIPT_BIRTH_SWEEP_PAGE);
        if step::asks_nothing(page_limit, delete_limit) {
            return Ok(ReceiptBirthSweepOutcome::default());
        }
        if !self.floor_matches_lease(cell, lease, lease.floor.as_timestamp()).await? {
            return Ok(ReceiptBirthSweepOutcome { deleted: 0, scanned: 0, deferred: 0, more: true, fenced: true });
        }

        let prefix = ControlFamily::PrincipalReceiptBirth.prefix(cell.as_str(), &[])?;
        let page = self.receipt_births().list_page(&prefix, lease.cursor(), page_limit).await?;
        let mut walk = KeyPage::begin(lease.cursor(), &page);
        let (tally, fenced) = self.sweep_births(cell, lease, prefix.as_str(), &mut walk, delete_limit).await?;
        if fenced || !self.authority_matches(cell, lease.tenure.authority).await {
            return Ok(birth_page(tally, true, true));
        }
        let ended = walk.is_last();
        let (pass, swept, more) = after_page(lease, ended, walk.into_place(), tally.incomplete);
        let landed = self.commit_birth_pass(cell, lease, pass, swept).await?;
        Ok(birth_page(tally, more || !landed, !landed))
    }

    /// Judges the keys of one page until it ends or `delete_limit` rows went. Answers whether the owner lost its right on the way.
    async fn sweep_births(
        &self, cell: &Cell, lease: &ReceiptBirthSweepLease, prefix: &str, walk: &mut KeyPage<'_>, delete_limit: usize,
    ) -> Result<(Tally, bool)> {
        let mut tally = Tally::resumed(lease.pass.as_ref().is_some_and(|pass| pass.incomplete), false);
        while let Some(next) = walk.asks() {
            let full = next.map_err(|Disorder| Anomaly::from_code(rtdb_store::errors::STORE, "The receipt birth listing gave its keys out of order"))?;
            let how = match self.judge_birth(cell, lease, full.strip_prefix(prefix), tally.deleted, delete_limit).await? {
                None => break,
                Some(Dropped::Fenced) => return Ok((tally, true)),
                Some(how) => how,
            };
            // A successor of a contested row stays, and the page goes on, so later expired keys do not starve behind it.
            tally = tally.with(how);
            walk.take();
        }
        Ok((tally, false))
    }

    /// Judges the binding that a listed name spells, and drops it once its key is over. `None` where the page is full.
    async fn judge_birth(
        &self, cell: &Cell, lease: &ReceiptBirthSweepLease, name: Option<&str>, deleted: usize, delete_limit: usize,
    ) -> Result<Option<Dropped>> {
        let Some((parts, key_horizon)) = name.and_then(birth_parts) else { return Ok(Some(Dropped::Unreadable)) };
        match step::birth_turn(lapsed(key_horizon, Some(lease.floor)), deleted, delete_limit) {
            BirthTurn::Keep => Ok(Some(Dropped::Kept)),
            BirthTurn::Stop => Ok(None),
            BirthTurn::Drop => self.drop_birth(cell, lease, &parts).await.map(Some),
        }
    }

    async fn drop_birth(&self, cell: &Cell, lease: &ReceiptBirthSweepLease, parts: &[&str; 2]) -> Result<Dropped> {
        let Ok(key) = ControlFamily::PrincipalReceiptBirth.key(cell.as_str(), parts) else { return Ok(Dropped::Unreadable) };
        let key = &key;
        let port = |act| async move {
            Ok::<_, Infallible>(self.expired_birth_act(cell, lease, key, act).await.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(drop_row_run::begin(), port).await;
        super::dropped(end)
    }

    /// Writes the place of the next page and the bound that is swept into the floor row of `lease`. Answers whether the row was
    /// still that of the lease.
    async fn commit_birth_pass(
        &self, cell: &Cell, lease: &ReceiptBirthSweepLease, pass: Option<ReceiptBirthSweepPass>, swept: Option<WitnessedLower>,
    ) -> Result<bool> {
        let observed_lease = lease.as_identified();
        let next_row = ReceiptBirthFloorRow {
            pass, swept_through_micros: swept.map(WitnessedLower::as_micros), ..observed_lease.value.clone()
        };
        let floors = self.receipt_birth_floors();
        observed_lease.tag.at(&Self::receipt_birth_floor_key(cell)?)?;
        let mut prepared = floors.prepare_replace(&observed_lease, &next_row)?;
        match floors.send(&mut prepared).await? {
            SendOutcome::Applied(_) => Ok(true),
            SendOutcome::NotApplied => Ok(false),
            SendOutcome::Unknown => {
                settled(floors.settle(&prepared).await?, "Receipt birth sweep cursor commit outcome is unknown").map(|_| true)
            }
        }
    }

    /// Reads the binding under `key` for its sweep. One that does not belong under its name is nobody's to judge.
    async fn read_swept_birth(
        &self, cell: &Cell, lease: &ReceiptBirthSweepLease, key: &RegisterKey,
    ) -> Result<Told<Identified<ReceiptBirthRow>, PreparedDelete, Anomaly>> {
        Ok(match self.receipt_births().read_identified(key).await {
            Ok(None) => Told::Missing,
            Ok(Some(row)) if stands_under(cell, &row.value, key) =>
                Told::Row { over: lapsed(row.value.issued_key.horizon(), Some(lease.floor)), row },
            Ok(Some(_)) => Told::Unreadable,
            Err(error) if super::damaged::is_of_one_row(&error) => Told::Unreadable,
            Err(error) => return Err(error),
        })
    }

    /// Carries out one act of [`drop_row_run`] on the binding under `key`. An error says nothing of whether a delete landed.
    async fn expired_birth_act(
        &self, cell: &Cell, lease: &ReceiptBirthSweepLease, key: &RegisterKey, act: Act<Identified<ReceiptBirthRow>, PreparedDelete>,
    ) -> Result<Told<Identified<ReceiptBirthRow>, PreparedDelete, Anomaly>> {
        let register = self.receipt_births();
        Ok(match act {
            Act::Read => self.read_swept_birth(cell, lease, key).await?,
            // Nothing refers to a binding.
            Act::Refers(row) => Told::Unreferred(row),
            // The authority, the floor and the tenure of this owner, by tag and write.
            Act::Stands(row) => {
                let row_deadline = row.value.issued_key.horizon();
                if !self.floor_matches_lease(cell, lease, row_deadline).await? { Told::Fenced } else { Told::Stands(row) }
            }
            Act::Delete(row) => super::delete_row(&register, &row).await?,
            Act::Settle(delete) => super::settle_row(&register, &delete).await?,
        })
    }

    /// Whether the floor row asks for nothing: no witness raises it under the `acquired` policy, and `authority` swept up to it.
    async fn is_birth_sweep_idle(
        &self, cell: &Cell, authority: Option<Uuid>, advance: BirthFloorAdvanceEvidence, acquired: Option<ValidatedClockBounds>,
    ) -> Result<bool> {
        let floor_key = Self::receipt_birth_floor_key(cell)?;
        let Some(existing) = self.receipt_birth_floors().read_identified(&floor_key).await? else { return Ok(false) };
        let raises = match advance {
            BirthFloorAdvanceEvidence::DrainOnly | BirthFloorAdvanceEvidence::NoWitness { .. } => false,
            BirthFloorAdvanceEvidence::Witness { witness, .. } => step::raises_floor(
                acquired.is_some_and(|bounds| witness.covers(bounds.into_inner())), witness.lo_micros(), existing.value.witnessed_lo_micros,
            ),
        };
        let same_authority = existing.value.sweep.is_some_and(|sweep| sweep.authority == authority);
        Ok(step::may_rest(raises, is_row_swept(&existing.value, same_authority)))
    }

    /// Claims tenure (advancing the monotone floor when `advance` supplies a covering witness) and
    /// runs one bounded sweep page. When `skip_if_idle` is true and no pass cursor, authority
    /// change, policy widening, or floor advance is pending, performs zero register writes and zero
    /// listing or deletion work.
    #[allow(clippy::too_many_arguments)]
    pub async fn reclaim_expired_receipt_births_owned(
        &self,
        cell: &Cell,
        leader: impl ReceiptLeader,
        authority: Option<Uuid>,
        advance: BirthFloorAdvanceEvidence,
        page_limit: usize,
        delete_limit: usize,
        skip_if_idle: bool,
    ) -> Result<ReceiptBirthSweepOutcome> {
        self.require_authority(cell, authority, "The requested authority epoch is unavailable for receipt birth reclamation").await?;
        let acquired = match advance {
            BirthFloorAdvanceEvidence::DrainOnly => None,
            BirthFloorAdvanceEvidence::Witness { target_policy, .. }
            | BirthFloorAdvanceEvidence::NoWitness { target_policy } => {
                Some(self.acquire_cell_policy(cell, target_policy.bounds()).await?)
            }
        };
        if skip_if_idle && self.is_birth_sweep_idle(cell, authority, advance, acquired).await? {
            return Ok(ReceiptBirthSweepOutcome::default());
        }
        let Some(lease) = self
            .claim_receipt_birth_sweep(cell, leader, authority, advance, !skip_if_idle)
            .await?
        else {
            return Ok(ReceiptBirthSweepOutcome::default());
        };
        if skip_if_idle && !lease.has_work() {
            return Ok(ReceiptBirthSweepOutcome::default());
        }
        self.sweep_expired_receipt_births_page(cell, &lease, page_limit, delete_limit).await
    }

    /// Deletes up to `limit` expired bounded `PrincipalReceiptBirth` records behind the cell's durable
    /// floor in one bounded, cursor-paginated, tenure-fenced pass. Records above the floor are never deleted.
    #[cfg(test)]
    async fn reclaim_expired_receipt_births(&self, cell: &Cell, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let outcome = self
            .reclaim_expired_receipt_births_owned(
                cell,
                Uuid::new_v4(),
                None,
                BirthFloorAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::CellWide(ValidatedClockBounds::DEFAULT) },
                limit,
                limit,
                false,
            )
            .await?;
        Ok(outcome.deleted)
    }

    pub async fn receipt_birth(&self, cell: &Cell, owner: &ReceiptBirthOwner) -> Result<Option<ReceiptBirth>> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let prepared = read_birth(&self.receipt_births(), &key, owner).await;
        owner.claim(self, cell, prepared).await
    }

    /// Binds the key of `owner` to `birth`, or answers the birth that it is bound to. `now` is Control's wall clock, which
    /// alone bounds how far ahead the horizon of a new binding may lie.
    pub async fn bind_receipt_birth(
        &self, cell: &Cell, owner: ReceiptBirthOwner, birth: ReceiptBirth, pool: &Pool, now: Timestamp,
    ) -> Result<ReceiptBirth> {
        let key = owner.key(cell)?;
        owner.claim(self, cell, Ok(())).await?;
        let register = self.receipt_births();
        let prepared = async {
            if let Some(original) = read_birth(&register, &key, &owner).await? {
                return Ok(original);
            }
            rtdb_domain::retry_key::admit_binding(owner.issued_key.horizon(), now)?;

            let realm = CellName::try_from(cell.as_str().to_owned())?;
            let binding = self.binding(cell, birth.database).await?.ok_or_else(not_admitted)?;
            if !step::may_bind(
                birth.valid(),
                birth.feed_key == rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, birth.database.0),
                binding.access.admits(owner.actor.member_in(&realm)),
            ) {
                return Err(not_admitted());
            }
            let route = self.read_route(cell, birth.database).await?;
            if !step::routed_here(route.map(|route| route.value.pool == *pool)) {
                return Err(not_admitted());
            }

            let actor = owner.revocation(cell)?;
            let row = owner.row(birth);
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
    if !step::answers_for(row.value == owner.row(row.value.birth.clone()), row.value.birth.valid()) {
        return Err(unknown_birth());
    }
    Ok(Some(row.value.birth))
}

/// The refusal of an actor that owns no key here, or may not bind it.
pub fn not_admitted() -> Anomaly {
    Anomaly::from_code(crate::errors::ACCESS_DENIED, "Receipt birth is unavailable to this actor").with_prior_use_unknown()
}

/// A binding that nobody can establish now, and one that the asker may not hear of.
pub fn unknown_birth() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "The original receipt birth cannot be established").with_prior_use_unknown()
}

fn decode_hex_bytes(hex: &str) -> Option<Vec<u8>> {
    step::hex_decoded(hex.as_bytes())
}

#[cfg(test)]
mod tests {
    use rtdb_history::attachment::tenant_access::TenantAccess;
    use rtdb_store::register::{RegisterStore, encode_envelope};
    use uuid::Uuid;

    use super::*;

    fn lo(micros: i64) -> WitnessedLower {
        WitnessedLower::from_persisted_widened(Timestamp(micros))
    }

    fn default_policy() -> TargetClockPolicy {
        TargetClockPolicy::CellWide(ValidatedClockBounds::DEFAULT)
    }

    fn witness_default(micros: i64) -> ForkTimeWitness {
        ForkTimeWitness::from_validated(
            micros,
            micros,
            ValidatedClockBounds::DEFAULT,
            ValidatedClockBounds::DEFAULT,
        )
        .unwrap()
    }

    fn no_witness() -> BirthFloorAdvanceEvidence {
        BirthFloorAdvanceEvidence::NoWitness { target_policy: default_policy() }
    }

    fn evidence_default(micros: i64) -> BirthFloorAdvanceEvidence {
        BirthFloorAdvanceEvidence::Witness {
            witness: witness_default(micros),
            target_policy: default_policy(),
        }
    }

    /// A horizon that no sweep here reaches, and that a binding made at the epoch may still carry.
    const LIVE: Timestamp = Timestamp(3_600_000_000);

    fn owner(subject: &str, key: u8) -> ReceiptBirthOwner { incarnate(subject, 1, key) }

    fn incarnate(subject: &str, incarnation: u8, key: u8) -> ReceiptBirthOwner {
        ReceiptBirthOwner::new(PrincipalIdentity::Local {
            realm: CellName::try_from("c1".to_owned()).unwrap(), subject: subject.to_owned(),
            incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16]),
        }, BoundedIdentity::new(LIVE, [key.max(1); 32]).unwrap())
    }

    async fn publish(records: &ControlRecords, cell: &Cell, pool: &Pool, id: u128, name: &str) -> ReceiptBirth {
        publish_to(records, cell, pool, id, name, 1).await
    }

    /// Publishes a database that the account `ada` of this incarnation was given at its birth.
    async fn publish_to(records: &ControlRecords, cell: &Cell, pool: &Pool, id: u128, name: &str, incarnation: u8) -> ReceiptBirth {
        let database = Db(Uuid::from_u128(id));
        let mut birth = super::super::NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        birth.birth_access = Some(TenantAccess::for_local(CellName::try_from("c1".to_owned()).unwrap(), "ada", rtdb_domain::tenant::AccountIncarnation::from_bytes([incarnation; 16])).unwrap());
        records.create_named(cell, database, &birth).await.unwrap().applied().unwrap();
        records.claim_route(cell, name, pool, database, false).await.unwrap();
        ReceiptBirth::new(database, database.0.as_bytes().to_vec(), 7, [1; 32], rtdb_storage_encoding::id::Place::Home).unwrap()
    }

    #[tokio::test]
    async fn a_rebound_name_does_not_replace_the_original_principal_key_birth() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let owner = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), None);
        assert_eq!(records.bind_receipt_birth(&cell, owner.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap(), original);

        let replacement = publish(&records, &cell, &pool, 2, "orders").await;
        assert_ne!(replacement, original);
        assert_eq!(records.receipt_birth(&cell, &owner).await.unwrap(), Some(original.clone()));
        assert_eq!(records.bind_receipt_birth(&cell, owner, replacement, &pool, Timestamp(0)).await.unwrap(), original);
    }

    /// N-L2 (I3): the next holder of a name meets no binding its predecessor made under the same key, and binds its own.
    #[tokio::test]
    async fn a_reassigned_name_neither_reads_nor_occupies_its_predecessors_binding() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let (first, second) = (incarnate("ada", 1, 1), incarnate("ada", 2, 1));
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, first.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &second).await.unwrap(), None);
        assert!(records.bind_receipt_birth(&cell, second.clone(), original.clone(), &pool, Timestamp(0)).await.is_err());
        let own = publish_to(&records, &cell, &pool, 2, "accounts", 2).await;
        assert_eq!(records.bind_receipt_birth(&cell, second.clone(), own.clone(), &pool, Timestamp(0)).await.unwrap(), own);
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
        let a = ReceiptBirth::new(a.database(), a.feed_key, 7, [1; 32], rtdb_storage_encoding::id::Place::Home).unwrap();
        let b = ReceiptBirth::new(b.database(), b.feed_key, 7, [1; 32], rtdb_storage_encoding::id::Place::Home).unwrap();
        let (left, right) = tokio::join!(
            records.bind_receipt_birth(&cell, owner.clone(), a.clone(), &pool, Timestamp(0)),
            records.bind_receipt_birth(&cell, owner.clone(), b.clone(), &pool, Timestamp(0)),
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
            let key = BoundedIdentity::new(rtdb_value::timestamp::Timestamp(horizon), [7; 32]).unwrap();
            ReceiptBirthOwner { issued_key: key, ..owner("ada", 1) }
        };
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        records.bind_receipt_birth(&cell, keyed(0), original.clone(), &pool, Timestamp(0)).await.unwrap();
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let reopened = ControlRecords::on(store);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(0), replacement.clone(), &pool, Timestamp(0)).await.unwrap(), original);
        assert_eq!(reopened.receipt_birth(&cell, &keyed(0)).await.unwrap(), Some(original));
        assert_eq!(reopened.receipt_birth(&cell, &keyed(1)).await.unwrap(), None);
        assert_eq!(reopened.bind_receipt_birth(&cell, keyed(1), replacement.clone(), &pool, Timestamp(0)).await.unwrap(), replacement);
    }

    #[tokio::test]
    async fn a_binding_holds_neither_its_actor_nor_a_key_that_is_no_digest() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let holder = owner("ada.lovelace@example.org", 1);
        let row = serde_json::to_string(&holder.row(original.clone())).unwrap();
        assert!(!row.contains("lovelace") && !holder.key(&cell).unwrap().as_str().contains("lovelace"));

        for clear in [&b"ada.lovelace@example.org"[..], &[7; 31], &[7; 33]] {
            let clear = ReceiptBirthOwner { issued_key: BoundedIdentity::new(LIVE, clear).unwrap(), ..owner("ada", 1) };
            assert_eq!(records.receipt_birth(&cell, &clear).await.unwrap_err().code, INVALID_RETRY_IDENTITY);
            let refused = records.bind_receipt_birth(&cell, clear, original.clone(), &pool, Timestamp(0)).await.unwrap_err();
            assert_eq!(refused.code, INVALID_RETRY_IDENTITY);
        }
    }

    #[tokio::test]
    async fn a_horizon_that_no_writer_admits_is_not_bound_and_a_made_binding_still_answers() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let far = ReceiptBirthOwner { issued_key: BoundedIdentity::new(Timestamp(LIVE.0 + 60_000_001), [1; 32]).unwrap(), ..owner("ada", 1) };
        let refused = records.bind_receipt_birth(&cell, far.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_domain::errors::KEY_WINDOW_TOO_LONG);
        assert_eq!(records.receipt_birth(&cell, &far).await.unwrap(), None);

        assert_eq!(records.bind_receipt_birth(&cell, far.clone(), original.clone(), &pool, Timestamp(1)).await.unwrap(), original);
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;
        assert_eq!(records.bind_receipt_birth(&cell, far, replacement, &pool, Timestamp(0)).await.unwrap(), original);
    }

    #[tokio::test]
    async fn a_previous_binding_format_is_indeterminate() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let holder = owner("ada", 1);
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let row = serde_json::json!({
            "owner": { "actor": &holder.actor, "issued_key": &holder.issued_key },
            "birth": { "database": original.database(), "feed_key": original.feed_key() }
        });
        let legacy = encode_envelope(rtdb_effects::system::entropy().as_ref(), 1, &row).unwrap();
        let key = holder.key(&cell).unwrap();
        records.store().create(key.as_str(), legacy).await.unwrap().applied().unwrap();

        let lookup = records.receipt_birth(&cell, &holder).await.unwrap_err();
        let claim = records.bind_receipt_birth(&cell, holder, original, &pool, Timestamp(0)).await.unwrap_err();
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
        let substitute = ReceiptBirth::new(original.database(), vec![9], 7, [1; 32], rtdb_storage_encoding::id::Place::Home).unwrap();
        let denied = records.bind_receipt_birth(&cell, owner("ada", 1), substitute, &pool, Timestamp(0)).await.unwrap_err();
        assert!(denied.prior_use_unknown());
        records.bind_receipt_birth(&cell, owner("ada", 1), original.clone(), &pool, Timestamp(0)).await.unwrap();
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 2)).await.unwrap(), None);

        let unavailable = ReceiptBirth::new(Db(Uuid::from_u128(2)), vec![1], 7, [1; 32], rtdb_storage_encoding::id::Place::Home).unwrap();
        let hidden = records.bind_receipt_birth(&cell, owner("basil", 1), original, &pool, Timestamp(0)).await.unwrap_err();
        let absent = records.bind_receipt_birth(&cell, owner("basil", 1), unavailable, &pool, Timestamp(0)).await.unwrap_err();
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
        records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
        let prepared = records.receipt_birth(&cell, &holder).await.unwrap();
        assert_eq!(prepared.as_ref(), Some(&original));
        let absent = owner("ada", 2);
        assert_eq!(records.receipt_birth(&cell, &absent).await.unwrap(), None);

        records.revoke_principal(&cell, holder.revocation(&cell).unwrap()).await.unwrap();
        let withheld = holder.claim(&records, &cell, Ok(prepared)).await.unwrap_err();
        let withheld_miss = absent.claim(&records, &cell, Ok(None::<ReceiptBirth>)).await.unwrap_err();
        for error in [withheld, withheld_miss] {
            assert_eq!(error.code, crate::errors::ACCESS_DENIED);
            assert!(error.prior_use_unknown());
        }
        assert!(records.bind_receipt_birth(&cell, absent, original, &pool, Timestamp(0)).await.unwrap_err().prior_use_unknown());
        assert_eq!(records.receipt_birth(&cell, &owner("basil", 1)).await.unwrap(), None);
        let key = holder.key(&cell).unwrap();
        assert!(read_birth(&records.receipt_births(), &key, &holder).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn expired_bounded_receipt_births_reclaim_behind_monotone_floor_while_live_bindings_stay() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;
        let replacement = publish(&records, &cell, &pool, 2, "orders").await;

        let bounded_100 = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(100), [1; 32]).unwrap(),
            ..owner("ada", 1)
        };
        let bounded_200 = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(200), [2; 32]).unwrap(),
            ..owner("ada", 2)
        };
        let live = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(LIVE, [0xff; 32]).unwrap(),
            ..owner("ada", 3)
        };

        records.bind_receipt_birth(&cell, bounded_100.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
        records.bind_receipt_birth(&cell, bounded_200.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
        records.bind_receipt_birth(&cell, live.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();

        // Without a durable floor, reclamation deletes nothing.
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 0);

        // Floor advances monotonically and never moves backwards.
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &witness_default(100), default_policy()).await.unwrap(),
            BirthFloorAdvance::Floor(lo(100)),
        );
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &witness_default(50), default_policy()).await.unwrap(),
            BirthFloorAdvance::Floor(lo(100)),
        );
        assert_eq!(records.receipt_birth_floor(&cell).await.unwrap(), Some(lo(100)));

        // Reclamation deletes only bounded_100; bounded_200 and the live one stay.
        let drained = records.reclaim_expired_receipt_births_owned(
            &cell, Uuid::new_v4(), None, BirthFloorAdvanceEvidence::DrainOnly, 64, 64, true,
        ).await.unwrap();
        assert_eq!(drained.deleted, 1);
        assert_eq!(read_birth(&records.receipt_births(), &bounded_100.key(&cell).unwrap(), &bounded_100).await.unwrap(), None);
        assert_eq!(records.receipt_birth(&cell, &bounded_200).await.unwrap(), Some(original.clone()));
        assert_eq!(records.receipt_birth(&cell, &live).await.unwrap(), Some(original.clone()));

        // Post-delete lookup and rebind of the expired bounded key refuse with KeyExpired + prior_use_unknown,
        // never returning None or rebinding to replacement.
        let lookup_err = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(lookup_err.code, rtdb_domain::errors::KEY_EXPIRED);
        assert!(lookup_err.prior_use_unknown());
        let bind_err = records.bind_receipt_birth(&cell, bounded_100.clone(), replacement.clone(), &pool, Timestamp(0)).await.unwrap_err();
        assert_eq!(bind_err.code, rtdb_domain::errors::KEY_EXPIRED);
        assert!(bind_err.prior_use_unknown());

        // Even if a delayed create resurrects the deleted expired row, lookup/bind still refuse and the next sweep deletes it.
        let resurrected = bounded_100.row(replacement.clone());
        records.receipt_births().create(&bounded_100.key(&cell).unwrap(), &resurrected).await.unwrap();
        let after_resurrect = records.receipt_birth(&cell, &bounded_100).await.unwrap_err();
        assert_eq!(after_resurrect.code, rtdb_domain::errors::KEY_EXPIRED);
        assert!(after_resurrect.prior_use_unknown());
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);

        // A floor just below the live horizon takes the other binding and leaves this one.
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &witness_default(LIVE.0 - 1), default_policy()).await.unwrap(),
            BirthFloorAdvance::Floor(lo(LIVE.0 - 1)),
        );
        assert_eq!(records.reclaim_expired_receipt_births(&cell, 64).await.unwrap(), 1);
        assert_eq!(records.receipt_birth(&cell, &live).await.unwrap(), Some(original));
    }

    #[tokio::test]
    async fn bounded_paginated_sweep_resumes_from_durable_cursor_across_restarts_past_live_rows() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let mut live = Vec::new();
        for i in 1u8..=8 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(LIVE, [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            live.push(holder);
        }
        let mut expired = Vec::new();
        for i in 1u8..=4 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(100), [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            expired.push(holder);
        }
        let live_bounded = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(500), [9; 32]).unwrap(),
            ..owner("ada", 9)
        };
        records.bind_receipt_birth(&cell, live_bounded.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();

        let owner_a = Uuid::from_u128(10);
        let first = records
            .reclaim_expired_receipt_births_owned(&cell, owner_a, None, evidence_default(100), 3, 3, true)
            .await
            .unwrap();
        assert!(first.more, "bounded page of 3 must leave cursor for remaining keys");
        assert!(!first.fenced);

        // Simulate Control restart with a fresh ControlRecords handle and new Control instance id,
        // without supplying any new keeper witness (completely idle cell draining durable cursor).
        let restarted = ControlRecords::on(store);
        let owner_b = Uuid::from_u128(20);
        let lease_after_restart = restarted
            .claim_receipt_birth_sweep(&cell, owner_b, None, no_witness(), false)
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
                .reclaim_expired_receipt_births_owned(&cell, owner_b, None, no_witness(), 3, 3, true)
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
            .claim_receipt_birth_sweep(&cell, owner_b, None, no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(idle.cursor(), None);
        assert_eq!(idle.swept_through(), Some(lo(100)));
        assert!(!idle.has_work());

        for holder in &expired {
            assert_eq!(read_birth(&restarted.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
            let err = restarted.receipt_birth(&cell, holder).await.unwrap_err();
            assert_eq!(err.code, rtdb_domain::errors::KEY_EXPIRED);
            assert!(err.prior_use_unknown());
        }
        for holder in &live {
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
            issued_key: BoundedIdentity::new(Timestamp(100), [1; 32]).unwrap(),
            ..owner("ada", 1)
        };
        let expired_b = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(100), [2; 32]).unwrap(),
            ..owner("ada", 2)
        };
        records.bind_receipt_birth(&cell, expired_a.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
        records.bind_receipt_birth(&cell, expired_b.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();

        // Owner o1 acquires epoch 1 lease and stalls before deleting.
        let o1 = Uuid::from_u128(1);
        let o2 = Uuid::from_u128(2);
        let stale_o1_lease = records
            .claim_receipt_birth_sweep(&cell, o1, None, evidence_default(100), true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stale_o1_lease.tenure(), ReceiptBirthSweepTenure { epoch: 1, owner: o1, authority: None });

        // Replacement owner o2 takes over (epoch 2).
        let o2_lease = records
            .claim_receipt_birth_sweep(&cell, o2, None, no_witness(), true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(o2_lease.tenure(), ReceiptBirthSweepTenure { epoch: 2, owner: o2, authority: None });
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
            .claim_receipt_birth_sweep(&cell, o1, None, no_witness(), true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reused_o1_lease.tenure(), ReceiptBirthSweepTenure { epoch: 3, owner: o1, authority: None });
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
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 64, 64, true)
            .await
            .unwrap();
        assert_eq!(empty, ReceiptBirthSweepOutcome::default());

        for i in 1u8..=3 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(100), [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder, original.clone(), &pool, Timestamp(0)).await.unwrap();
        }
        records.advance_receipt_birth_floor(&cell, &witness_default(100), default_policy()).await.unwrap();

        // Now even with NoWitness (e.g. zero live data-pool nodes), bounded steps drain all 3 rows.
        let step1 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step1.deleted, 2);
        assert!(step1.more);

        let step2 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step2.deleted, 1);
        assert!(!step2.more);

        // Next idle call with no new witness sees has_work == false and skips scanning.
        let step3 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step3, ReceiptBirthSweepOutcome::default());
    }

    #[tokio::test]
    async fn mid_pass_floor_advance_does_not_strand_earlier_keys_between_pass_floor_and_new_floor() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        // Six keys at horizon 150: at floor=100, page 1 (limit 3) skips keys 0..3 and records
        // cursor = key[2] with pass_floor_micros = 100. Raising floor to 250 mid-pass must still
        // revisit keys 0..3 after the pass wraps rather than marking swept_through = 250 early.
        let mut h150_holders = Vec::new();
        for i in 1u8..=6 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(150), [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            h150_holders.push(holder);
        }
        h150_holders.sort_by_key(|holder| holder.key(&cell).unwrap().into_string());

        let owner_id = Uuid::from_u128(101);
        // Page 1 starts at floor 100, skipping the first 3 horizon=150 keys and freezing pass_floor = 100.
        let step1 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, evidence_default(100), 3, 3, true)
            .await
            .unwrap();
        assert_eq!(step1.deleted, 0);
        assert_eq!(step1.scanned, 3);
        assert!(step1.more);
        let mid_lease = records
            .claim_receipt_birth_sweep(&cell, owner_id, None, no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mid_lease.pass().expect("mid-pass").pass_floor_micros, 100);
        assert_eq!(mid_lease.cursor(), Some(h150_holders[2].key(&cell).unwrap().as_str()));

        // Floor rises mid-pass to 250; drain remaining pages without supplying any further witness.
        let mut step = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, evidence_default(250), 4, 4, true)
            .await
            .unwrap();
        // Page 2 finishes keys 3..6 (< page_limit 4 => wraps), advancing swept_through ONLY to pass_floor=100,
        // so more MUST stay true because 100 < 250!
        assert_eq!(step.deleted, 3);
        assert!(step.more, "wrap-around after mid-pass floor rise must keep more=true to revisit skipped prefix");
        let after_wrap = records
            .claim_receipt_birth_sweep(&cell, owner_id, None, no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_wrap.cursor(), None);
        assert_eq!(after_wrap.swept_through(), Some(lo(100)));
        assert!(after_wrap.has_work());

        let mut guard = 0usize;
        while step.more {
            guard += 1;
            assert!(guard <= 16, "pass must wrap and re-sweep keys skipped under pass_floor=100");
            step = records
                .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 4, 4, true)
                .await
                .unwrap();
            assert!(!step.fenced);
        }

        // Every horizon=150 key — including keys 0..3 skipped on page 1 — must now be reclaimed.
        for holder in &h150_holders {
            assert_eq!(read_birth(&records.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
        }
        let done = records
            .claim_receipt_birth_sweep(&cell, owner_id, None, no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.cursor(), None);
        assert_eq!(done.swept_through(), Some(lo(250)));
        assert!(!done.has_work());
    }

    #[tokio::test]
    async fn old_cursor_and_lease_cannot_cross_authority_cut_change() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store);
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let super::super::AuthorityEpoch::Active(auth_1) = records.open_authority_epoch(&cell).await.unwrap() else {
            panic!("fresh cell activates authority epoch");
        };
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let mut expired = Vec::new();
        for i in 1u8..=4 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(100), [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            expired.push(holder);
        }

        let owner_1 = Uuid::from_u128(1);
        let step1 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_1, Some(auth_1), evidence_default(100), 2, 2, true)
            .await
            .unwrap();
        assert_eq!(step1.deleted, 2);
        assert!(step1.more);

        // Capture a live lease under auth_1 with an active mid-pass cursor.
        let stale_auth_lease = records
            .claim_receipt_birth_sweep(&cell, owner_1, Some(auth_1), no_witness(), true)
            .await
            .unwrap()
            .unwrap();
        assert!(stale_auth_lease.cursor().is_some());
        assert_eq!(stale_auth_lease.tenure().authority, Some(auth_1));

        // Rotate active AuthorityCut incarnation from auth_1 -> auth_2 before any sweep row changes.
        let auth_2 = Uuid::from_u128(2222);
        assert_ne!(auth_1, auth_2);
        records.rotate_authority_incarnation_for_test(&cell, auth_2).await.unwrap();

        // Stale auth_1 lease must immediately fence with zero deletes and cannot commit a cursor.
        let fenced = records
            .sweep_expired_receipt_births_page(&cell, &stale_auth_lease, 64, 64)
            .await
            .unwrap();
        assert!(fenced.fenced);
        assert_eq!(fenced.deleted, 0);

        // Claiming under auth_2 must discard auth_1's old cursor and swept_through, while keeping floor monotone.
        let owner_2 = Uuid::from_u128(2);
        let fresh_lease = records
            .claim_receipt_birth_sweep(&cell, owner_2, Some(auth_2), no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fresh_lease.floor(), lo(100));
        assert_eq!(fresh_lease.tenure().authority, Some(auth_2));
        assert_eq!(fresh_lease.cursor(), None, "old cursor must reset across authority change");
        assert_eq!(fresh_lease.swept_through(), None);

        let finished = records
            .sweep_expired_receipt_births_page(&cell, &fresh_lease, 64, 64)
            .await
            .unwrap();
        assert!(!finished.fenced);
        assert!(!finished.more);
        assert_eq!(finished.deleted, 2);
        for holder in &expired {
            assert_eq!(read_birth(&records.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn duplicate_observations_and_restarted_idle_owner_perform_zero_writes_and_zero_listings() {
        use std::{ops::Range, sync::{Arc, atomic::{AtomicUsize, Ordering}}};
        use async_trait::async_trait;
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId, ReadContext,
            ReplaceOutcome, StagePayload, Tag, UploadToken, memory::MemoryBlobStore,
        };
        use rtdb_unit_contract::{StorageRoot, error::Result as BlobResult, key::ObjectKey};

        struct CountingStore {
            inner: Arc<dyn BlobStore>,
            writes: Arc<AtomicUsize>,
            lists: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl BlobStore for CountingStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> {
                self.writes.fetch_add(1, Ordering::SeqCst);
                self.inner.create(key, bytes).await
            }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> {
                self.writes.fetch_add(1, Ordering::SeqCst);
                self.inner.replace(key, tag, bytes).await
            }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<DeleteOutcome> {
                self.writes.fetch_add(1, Ordering::SeqCst);
                self.inner.delete_tagged(key, tag).await
            }
            async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> {
                self.inner.read(key, range, ctx).await
            }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> {
                self.inner.head(key, ctx).await
            }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
                self.inner.get_tagged(key, ctx).await
            }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.lists.fetch_add(1, Ordering::SeqCst);
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn list_children(&self, prefix: &ObjectKey, request: rtdb_blob::ChildRequest, ctx: &ReadContext) -> BlobResult<rtdb_blob::ChildPage> {
                self.inner.list_children(prefix, request, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        let blob = MemoryBlobStore::new("receipt-births");
        let writes = Arc::new(AtomicUsize::new(0));
        let lists = Arc::new(AtomicUsize::new(0));
        let (decorated, _) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |inner| {
            Arc::new(CountingStore { inner, writes: Arc::clone(&writes), lists: Arc::clone(&lists) })
        }).unwrap();
        let records = ControlRecords::new(decorated.registers);
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let holder = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(100), [1; 32]).unwrap(),
            ..owner("ada", 1)
        };
        records.bind_receipt_birth(&cell, holder, original, &pool, Timestamp(0)).await.unwrap();

        let owner_1 = Uuid::from_u128(1);
        let first = records
            .reclaim_expired_receipt_births_owned(&cell, owner_1, None, evidence_default(100), 64, 64, true)
            .await
            .unwrap();
        assert_eq!(first.deleted, 1);
        assert!(!first.more);

        writes.store(0, Ordering::SeqCst);
        lists.store(0, Ordering::SeqCst);

        // Duplicate (equal), older, and NoWitness observations — even from a restarted owner UUID — perform 0 writes & 0 list_page calls.
        let owner_2 = Uuid::from_u128(2);
        for obs in [evidence_default(100), evidence_default(50), no_witness()] {
            let idle = records
                .reclaim_expired_receipt_births_owned(&cell, owner_2, None, obs, 64, 64, true)
                .await
                .unwrap();
            assert_eq!(idle, ReceiptBirthSweepOutcome::default());
        }
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        assert_eq!(lists.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn front_of_page_conflict_and_ambiguous_delete_advance_cursor_without_starving_later_keys() {
        use std::{ops::Range, sync::{Arc, Mutex}};
        use async_trait::async_trait;
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId, ReadContext,
            ReplaceOutcome, StagePayload, Tag, UploadToken, memory::MemoryBlobStore,
        };
        use rtdb_unit_contract::{StorageRoot, error::Result as BlobResult, key::ObjectKey};

        #[derive(Clone, Copy)]
        enum Fault { Conflict, UnknownPending }

        struct DeleteFaultStore {
            inner: Arc<dyn BlobStore>,
            fault: Arc<Mutex<Option<(ObjectKey, Fault)>>>,
        }

        #[async_trait]
        impl BlobStore for DeleteFaultStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<DeleteOutcome> {
                if let Some((target, kind)) = self.fault.lock().unwrap().as_ref()
                    && target == key
                {
                    return match kind {
                        Fault::Conflict => Ok(DeleteOutcome::Conflict),
                        Fault::UnknownPending => Err(rtdb_unit_contract::error::Error::Remote {
                            key: key.to_string(),
                            message: "injected unknown delete".into(),
                        }),
                    };
                }
                self.inner.delete_tagged(key, tag).await
            }
            async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn list_children(&self, prefix: &ObjectKey, request: rtdb_blob::ChildRequest, ctx: &ReadContext) -> BlobResult<rtdb_blob::ChildPage> {
                self.inner.list_children(prefix, request, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        let blob = MemoryBlobStore::new("receipt-births");
        let (plain, _) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let fault: Arc<Mutex<Option<(ObjectKey, Fault)>>> = Arc::new(Mutex::new(None));
        let (decorated, _) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |inner| {
            Arc::new(DeleteFaultStore { inner, fault: Arc::clone(&fault) })
        }).unwrap();
        let records = ControlRecords::new(decorated.registers);
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let mut holders = Vec::new();
        for i in 1u8..=4 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(100), [i; 32]).unwrap(),
                ..owner("ada", i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            holders.push(holder);
        }
        // Sort by exact register key order so we target key 0 (the front of page 1).
        holders.sort_by_key(|holder| holder.key(&cell).unwrap().into_string());
        let front_reg = holders[0].key(&cell).unwrap();
        let front_qualified = plain.registers.qualify(&ObjectKey::new(front_reg.as_str()).unwrap()).unwrap();

        // Inject Conflict on key 0: keys 1..3 must still delete without starvation, and swept_through must NOT advance.
        *fault.lock().unwrap() = Some((front_qualified.clone(), Fault::Conflict));
        let owner_id = Uuid::from_u128(77);
        let pass1 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, evidence_default(100), 64, 64, true)
            .await
            .unwrap();
        assert_eq!(pass1.deleted, 3);
        assert_eq!(pass1.deferred, 1);
        assert!(pass1.more, "incomplete pass must keep more=true so key 0 is revisited");
        assert!(read_birth(&records.receipt_births(), &front_reg, &holders[0]).await.unwrap().is_some());
        for holder in &holders[1..] {
            assert_eq!(read_birth(&records.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
        }

        // Next pass injects Unknown -> DeleteSettlement::Pending on key 0: still refuses to claim certainty or mark swept.
        *fault.lock().unwrap() = Some((front_qualified, Fault::UnknownPending));
        let pass2 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 64, 64, true)
            .await
            .unwrap();
        assert_eq!(pass2.deleted, 0);
        assert_eq!(pass2.deferred, 1);
        assert!(pass2.more);
        assert!(read_birth(&records.receipt_births(), &front_reg, &holders[0]).await.unwrap().is_some());

        // Clear fault: next pass deletes key 0 and cleanly settles swept_through = 100.
        *fault.lock().unwrap() = None;
        let pass3 = records
            .reclaim_expired_receipt_births_owned(&cell, owner_id, None, no_witness(), 64, 64, true)
            .await
            .unwrap();
        assert_eq!(pass3.deleted, 1);
        assert_eq!(pass3.deferred, 0);
        assert!(!pass3.more);
        assert_eq!(read_birth(&records.receipt_births(), &front_reg, &holders[0]).await.unwrap(), None);
    }

    #[tokio::test]
    async fn interruption_after_each_irreversible_step_and_malformed_row_preserve_safety_and_progress() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let live = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(LIVE, [0xaa; 32]).unwrap(),
            ..owner("ada", 1)
        };
        records.bind_receipt_birth(&cell, live.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();

        // Seed one legacy/unsupported format row under PrincipalReceiptBirth so it precedes or interleaves bounded rows.
        let malformed_owner = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(50), [0xbb; 32]).unwrap(),
            ..owner("ada", 2)
        };
        let legacy_bytes = encode_envelope(rtdb_effects::system::entropy().as_ref(), 1, &serde_json::json!({ "legacy": true })).unwrap();
        records.store().create(malformed_owner.key(&cell).unwrap().as_str(), legacy_bytes).await.unwrap().applied().unwrap();

        let mut expired = Vec::new();
        for i in 1u8..=4 {
            let holder = ReceiptBirthOwner {
                issued_key: BoundedIdentity::new(Timestamp(100), [i; 32]).unwrap(),
                ..owner("ada", 10 + i)
            };
            records.bind_receipt_birth(&cell, holder.clone(), original.clone(), &pool, Timestamp(0)).await.unwrap();
            expired.push(holder);
        }

        // Step 1: floor advances durably, then process crashes before claiming tenure.
        records.advance_receipt_birth_floor(&cell, &witness_default(100), default_policy()).await.unwrap();
        // Step 2: fresh process claims tenure, then crashes before running any page.
        let r2 = ControlRecords::on(store.clone());
        let _abandoned_lease = r2
            .claim_receipt_birth_sweep(&cell, Uuid::from_u128(2), None, no_witness(), false)
            .await
            .unwrap()
            .unwrap();
        // Step 3: fresh process deletes 1 bounded row per step, restarting with a brand-new owner UUID after every step.
        let mut total_deleted = 0usize;
        let mut saw_deferred = false;
        for step_idx in 0u128..12 {
            let restarted = ControlRecords::on(store.clone());
            let out = restarted
                .reclaim_expired_receipt_births_owned(
                    &cell,
                    Uuid::from_u128(100 + step_idx),
                    None,
                    no_witness(),
                    2,
                    1,
                    true,
                )
                .await
                .unwrap();
            assert!(!out.fenced);
            total_deleted += out.deleted;
            saw_deferred |= out.deferred > 0;
            if total_deleted == expired.len() && saw_deferred {
                break;
            }
        }
        assert_eq!(total_deleted, expired.len(), "every valid expired bounded row must drain despite restarts and malformed row");
        assert!(saw_deferred, "malformed row must be deferred without stalling subsequent expired rows");
        assert_eq!(records.receipt_birth(&cell, &live).await.unwrap(), Some(original));
        for holder in &expired {
            assert_eq!(read_birth(&records.receipt_births(), &holder.key(&cell).unwrap(), holder).await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn birth_floor_enforces_policy_coverage_and_persists_stronger_policy_across_restarts() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let original = publish(&records, &cell, &pool, 1, "orders").await;

        let wide_bounds = ValidatedClockBounds::new(
            rtdb_domain::lapse::ClockBounds::new(120_000_000, 120_000_000, 500).unwrap(),
        )
        .unwrap();
        let wide_policy = TargetClockPolicy::CellWide(wide_bounds);
        let narrow_w = witness_default(500);
        let mixed_w = ForkTimeWitness::from_validated(500, 500, ValidatedClockBounds::DEFAULT, wide_bounds).unwrap();
        let wide_w = ForkTimeWitness::from_validated(500, 500, wide_bounds, wide_bounds).unwrap();

        let bounded = ReceiptBirthOwner {
            issued_key: BoundedIdentity::new(Timestamp(200), [7; 32]).unwrap(),
            ..owner("ada", 7)
        };
        records.bind_receipt_birth(&cell, bounded.clone(), original, &pool, Timestamp(0)).await.unwrap();

        // Narrow witness and mixed-fleet witness (effective=120s, policy=1.5s) MUST NOT advance a 120 s cell floor.
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &narrow_w, wide_policy).await.unwrap(),
            BirthFloorAdvance::UncoveredPolicy {
                witness_policy: ValidatedClockBounds::DEFAULT,
                target_policy: wide_bounds,
            },
        );
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &mixed_w, wide_policy).await.unwrap(),
            BirthFloorAdvance::UncoveredPolicy {
                witness_policy: ValidatedClockBounds::DEFAULT,
                target_policy: wide_bounds,
            },
        );
        assert_eq!(records.receipt_birth_floor(&cell).await.unwrap(), None);

        // Covering 120 s witness advances the floor and durably persists policy_floor = 120 s.
        assert_eq!(
            records.advance_receipt_birth_floor(&cell, &wide_w, wide_policy).await.unwrap(),
            BirthFloorAdvance::Floor(lo(500)),
        );
        let sample = records.receipt_birth_snapshot(&cell).await.unwrap().unwrap();
        assert_eq!(sample.lower, lo(500));
        assert_eq!(sample.policy, Some(wide_bounds));

        // After restart, even if a caller passes a narrower target_policy (1.5 s), the durably persisted
        // 120 s policy_floor still blocks a narrow witness from advancing the floor to 900.
        let restarted = ControlRecords::on(store);
        assert_eq!(
            restarted.advance_receipt_birth_floor(&cell, &witness_default(900), default_policy()).await.unwrap(),
            BirthFloorAdvance::UncoveredPolicy {
                witness_policy: ValidatedClockBounds::DEFAULT,
                target_policy: wide_bounds,
            },
        );
        assert_eq!(restarted.receipt_birth_floor(&cell).await.unwrap(), Some(lo(500)));

        // Meanwhile, bounded cleanup behind the already-durable floor (500) still succeeds with NoWitness!
        let drained = restarted
            .reclaim_expired_receipt_births_owned(
                &cell,
                Uuid::from_u128(99),
                None,
                no_witness(),
                64,
                64,
                true,
            )
            .await
            .unwrap();
        assert_eq!(drained.deleted, 1);
        assert_eq!(restarted.receipt_birth_floor(&cell).await.unwrap(), Some(lo(500)));
    }
}
