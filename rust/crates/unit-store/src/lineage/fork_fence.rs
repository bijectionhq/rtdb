//! A fork family's one fence slot and each descendant stream's hold lease (§2.10-H, H.18, H.19.0).
//!
//! The slot holds every active retention-hold capture and mask publication of the family as a set of instances, changed
//! only by one CAS on the whole record. It is keyed by the family lineage, whatever member issues (H.17), and is never
//! deleted while the lineage exists, so its `gating_gen` is monotonic for the family's life (H.19.0).

use rtdb_value::error::public;
use rtdb_storage_encoding::coord::HOME_OWNER;
use super::{*, unconfirmed_holds::UnconfirmedHolds};
use rtdb_format_keys::log_record::scope::{FreezeAttempt, SLOT_WINDOW_MAX, TURN_CAP};
use rtdb_store::register::DEFAULT_CAS_BUDGET;
use rtdb_storage_encoding::coord::{Lsn, Version};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drain_step;
mod gate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_fence_step;
use drain_step::{SlotPart, enters, settled};
pub use drain_step::{HoldRecord, HoldRuling, ReadMark, hold_over, leaves_slot, releases};
pub use gate::{Closes, GateCheck, GateTicket, FenceGate, FenceMarks, FENCE_LEASE, fence_poll};
use fork_fence_step::{
    AdvancePhaseAction, CasRetryAction, GroupGate, HeldUnitsKind, QueueBusyAction, RestoreEditAction,
};

const SLOT_FORMAT: u8 = 7;
const LEASE_FORMAT: u8 = 2;
/// H.19 U6's TURN_CAP plus X8.
const FENCE_HEAD_GRACE_MICROS: i64 = {
    let micros = TURN_CAP.saturating_add(SLOT_WINDOW_MAX).as_micros();
    assert!(micros <= i64::MAX as u128);
    micros as i64
};

/// The request of an instance that publishes an erase without a retention hold.
const NO_REQUEST: [u8; 32] = [0; 32];

/// One fence instance, unique for ever: its nonce is drawn at each create and compared in full everywhere (H.12, H.17).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceIdentity {
    pub issuer: Uuid,
    pub request_id: [u8; 32],
    pub attempt: FreezeAttempt,
    pub instance: [u8; 16],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FencePhase {
    Arming,
    Capturing,
    Captured,
    Granted { v: Version },
    Publishing { mark: u64 },
}

/// The units an instance gates: a hold's subject digests, or every unit while a mask publishes (H.16.1). A digest is the one
/// under which the erase ledger closes the unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum HeldUnits {
    Units(BTreeSet<[u8; 32]>),
    All,
    /// Every unit, for the publication of a hold's erase. It names the hold's units, because the log can be lost before the
    /// erase ledger names them, and then nothing else says what the hold covers.
    AllFor(BTreeSet<[u8; 32]>),
}

impl HeldUnits {
    /// The units of the retention hold that opened the instance.
    fn of_hold(&self) -> Option<&BTreeSet<[u8; 32]>> {
        match self {
            Self::Units(units) | Self::AllFor(units) => Some(units),
            Self::All => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceInstance {
    pub identity: FenceIdentity,
    /// The `gating_gen` this instance's add produced (H.19 G1).
    pub added_at: u64,
    pub phase: FencePhase,
    pub held: HeldUnits,
    /// The eraser's settle-and-capture worklist only; gating follows each member's own ancestry (H.17.1, H.19 G2).
    pub subtree: Vec<Uuid>,
    /// `None` at N = 1 (H.15.8).
    pub coordinator: Option<(u32, u64)>,
    pub ticket: Option<(u64, u64)>,
}

impl FencePhase {
    /// A hold's phases; a publication is the one other.
    pub fn is_hold(&self) -> bool { !matches!(self, FencePhase::Publishing { .. }) }
}

impl FenceInstance {
    pub fn is_hold(&self) -> bool { self.phase.is_hold() }

    /// Whether a retention hold opened this instance, also where it has become the publication of its erase since
    /// ([`ForkFence::publish_hold`]). The publication of any other erase names no request.
    pub fn is_of_hold(&self) -> bool {
        fork_fence_step::instance_is_of_hold(self.is_hold(), self.identity.request_id != NO_REQUEST)
    }

    /// The units of the retention hold that opened it. Empty where nobody can say which they are.
    pub fn hold_units(&self) -> BTreeSet<[u8; 32]> { self.held.of_hold().cloned().unwrap_or_default() }

    /// Whether the units fit the phase. The publication of a hold names the units of the hold.
    fn is_sound(&self) -> bool {
        let (kind, nonempty) = match &self.held {
            HeldUnits::Units(units) => (HeldUnitsKind::Units, !units.is_empty()),
            HeldUnits::All => (HeldUnitsKind::All, false),
            HeldUnits::AllFor(units) => (HeldUnitsKind::AllFor, !units.is_empty()),
        };
        fork_fence_step::instance_units_sound(kind, self.phase.is_hold(), self.is_of_hold(), nonempty)
    }
}

/// One queue entry for an ordinary hold or an issuer's restore party (H.19 U6, G10).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FenceWaiter {
    issuer: Uuid,
    party: FenceParty,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum FenceParty {
    Create { request_id: [u8; 32], eligibility: FenceEligibility },
    Restore,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum FenceEligibility {
    Unobserved,
    ExpiresAt(i64),
}

impl FenceWaiter {
    fn is_create(&self, issuer: Uuid, request: [u8; 32]) -> bool {
        let (is_create, same_request) = match &self.party {
            FenceParty::Create { request_id, .. } => (true, *request_id == request),
            FenceParty::Restore => (false, false),
        };
        fork_fence_step::waiter_create_matches(self.issuer == issuer, is_create, same_request)
    }

    fn is_restore(&self, issuer: Uuid) -> bool {
        fork_fence_step::waiter_restore_matches(self.issuer == issuer, self.party == FenceParty::Restore)
    }
}

/// What a restore's take of `HOLD(lineage)` came to (§2.10-H.19 G10).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreParty {
    /// The restore heads the hold queue with no hold instance standing: no hold of the family is created until it releases.
    Taken,
    /// A hold instance of `issuer` stands, or `issuer`'s waiter is ahead in the queue: the restore is queued once and waits.
    Busy { issuer: Uuid },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotRecord {
    /// +1 on every change; with the store tag it guards the CAS.
    pub version: u64,
    /// +1 only when the set of instances changes (H.19.0).
    pub gating_gen: u64,
    pub instances: Vec<FenceInstance>,
    fence_queue: Vec<FenceWaiter>,
    /// The ended databases of the family whose instances were settled. None of them adds anything any more, however late its writer
    /// wakes. An id stays for as long as the slot does, because nothing bounds how long a process can stall.
    closed: BTreeSet<Uuid>,
}

/// What one edit of the slot did.
enum SlotEdit<T> {
    /// Nothing changes, and nothing is written.
    Keep(T),
    /// The edited record is written by one CAS.
    Write(T),
}

enum SlotDuty {
    /// Admission may refuse a caller before it takes ownership.
    Admission,
    /// Finish an already-owned transition, including release and close.
    Settlement,
}

impl SlotRecord {
    pub async fn read(store: &UnitStore, family: Uuid) -> Result<Option<(Self, Tag)>> {
        let read = read_fence_record::<Self>(store, &slot_key(family)?, SLOT_FORMAT, "A family fence slot").await?;
        if read.as_ref().is_some_and(|(slot, _)| !slot.is_sound()) { return Err(malformed()); }
        Ok(read)
    }

    fn is_sound(&self) -> bool { self.instances.iter().all(FenceInstance::is_sound) }

    /// The slot as a reader sees it: an absent record has no instance and generation 0.
    pub async fn current(store: &UnitStore, family: Uuid) -> Result<Self> {
        Ok(Self::read(store, family).await?.map(|(slot, _)| slot).unwrap_or_default())
    }

    fn part(&self, issuer: Uuid) -> SlotPart {
        SlotPart {
            stands: self.instances.iter().any(|instance| instance.identity.issuer == issuer),
            closed: self.closed.contains(&issuer),
        }
    }

    /// Refuses whatever `issuer` wants to add once the slot is closed for it. The caller adds by the CAS that this read is part of,
    /// so a settlement either finds it or came first.
    fn admit(&self, issuer: Uuid) -> Result<()> { enters(self.part(issuer)).map(|_| ()).ok_or_else(issuer_ended) }

    pub fn instance(&self, identity: &FenceIdentity) -> Option<&FenceInstance> {
        self.instances.iter().find(|instance| instance.identity == *identity)
    }

    /// One demand observes or expires one blocking ordinary head in the slot version it read.
    /// The caller commits this edit by CAS with admission. A new read after a lost CAS re-evaluates
    /// the head from scratch, and restore parties never acquire deadlines.
    fn advance_fence_queue(&mut self, now_micros: i64, claimant: Option<(Uuid, [u8; 32])>) -> bool {
        let Some(head) = self.fence_queue.first_mut() else { return false };
        if claimant.is_some_and(|(issuer, request)| head.is_create(issuer, request)) {
            return false;
        }
        let FenceParty::Create { eligibility, .. } = &mut head.party else { return false };
        match *eligibility {
            FenceEligibility::Unobserved => {
                *eligibility = FenceEligibility::ExpiresAt(now_micros.saturating_add(FENCE_HEAD_GRACE_MICROS));
                true
            }
            FenceEligibility::ExpiresAt(deadline) if now_micros >= deadline => {
                self.fence_queue.remove(0);
                true
            }
            FenceEligibility::ExpiresAt(_) => false,
        }
    }

    fn stamp_slot_write(slot: &mut Self, before: BTreeSet<FenceIdentity>) -> Result<()> {
        if !slot.is_sound() { return Err(malformed()); }
        slot.version = rtdb_storage_encoding::counter::next_u64(slot.version, malformed)?;
        let after: BTreeSet<FenceIdentity> = slot.instances.iter().map(|instance| instance.identity).collect();
        if after != before {
            slot.gating_gen = rtdb_storage_encoding::counter::next_u64(slot.gating_gen, malformed)?;
            for instance in &mut slot.instances {
                if !before.contains(&instance.identity) {
                    instance.added_at = slot.gating_gen;
                }
            }
        }
        Ok(())
    }

    async fn read_for_update(store: &UnitStore, family: Uuid) -> Result<(Self, Option<Tag>)> {
        Ok(match Self::read(store, family).await? {
            Some((slot, tag)) => (slot, Some(tag)),
            None => (Self::default(), None),
        })
    }

    async fn commit_slot_cas(store: &UnitStore, key: &ObjectKey, tag: Option<&Tag>, slot: &Self) -> Result<bool> {
        if rtdb_buggify::buggify!("lineage::race_slot_cas") {
            rtdb_effects::yield_now().await;
        }
        Ok(write_fence_record(store, key, tag, SLOT_FORMAT, slot).await?.is_some())
    }

    fn record_cas_conflict(duty: &SlotDuty, budget: &mut usize) -> Result<()> {
        match fork_fence_step::cas_conflict_step(matches!(duty, SlotDuty::Admission), *budget) {
            CasRetryAction::RetryUnlimited => Ok(()),
            CasRetryAction::RetryRemaining(next) => { *budget = next; Ok(()) }
            CasRetryAction::Contended => Err(Anomaly::from_code(
                rtdb_store::errors::CONTENDED,
                "The family fence slot changed during each admission CAS attempt",
            )),
        }
    }

    /// Applies `edit` and writes the result by one CAS on the whole record.
    /// Admission spends the register CAS budget, while settlement continues after a conflict.
    /// Answers the record as written or kept. `version` moves on every write; `gating_gen` moves only when an instance is added or
    /// removed, and each added instance records the generation its add produced. The record is never deleted.
    async fn update<T>(
        store: &UnitStore, family: Uuid, duty: SlotDuty, mut edit: impl FnMut(&mut Self) -> Result<SlotEdit<T>>,
    ) -> Result<(T, Self)> {
        let key = slot_key(family)?;
        let mut budget = DEFAULT_CAS_BUDGET;
        let mut backoff = store.cas_backoff();
        loop {
            backoff.wait().await;
            let (mut slot, tag) = Self::read_for_update(store, family).await?;
            let before: BTreeSet<FenceIdentity> = slot.instances.iter().map(|instance| instance.identity).collect();
            let answer = match edit(&mut slot)? {
                SlotEdit::Keep(answer) => return Ok((answer, slot)),
                SlotEdit::Write(answer) => answer,
            };
            Self::stamp_slot_write(&mut slot, before)?;
            if Self::commit_slot_cas(store, &key, tag.as_ref(), &slot).await? {
                return Ok((answer, slot));
            }
            Self::record_cas_conflict(&duty, &mut budget)?;
        }
    }
}

/// One stream's lease: one object per stream, replaced by CAS (H.1.2, H.8, H.19 G1).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceLease {
    pub epoch: u64,
    pub seq: u64,
    pub state: FenceLeaseState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FenceLeaseState {
    /// Announced before the writer reads the slot; no gated append is sent while a lease is `Opening` (H.8).
    Opening { sent_through: Lsn },
    /// `fence_seen` is the slot's `gating_gen` as the writer read it, 0 with no record (H.19 G1).
    Open { fence_seen: u64, sent_through: Lsn },
    Ended { last: Lsn },
}

impl FenceLease {
    pub async fn read(store: &UnitStore, family: Uuid, stream: Uuid) -> Result<Option<(Self, Tag)>> {
        read_fence_record(store, &lease_key(family, stream)?, LEASE_FORMAT, "A stream hold lease").await
    }

    pub async fn write(&self, store: &UnitStore, family: Uuid, stream: Uuid, expected: Option<&Tag>) -> Result<Option<Tag>> {
        if rtdb_buggify::buggify!("lineage::race_lease_write") {
            rtdb_effects::yield_now().await;
        }
        write_fence_record(store, &lease_key(family, stream)?, expected, LEASE_FORMAT, self).await
    }

    /// HG3′ (a)–(c) for `instance`, still present, at a fresh keeper cut `through` (H.19 G1). (d) is the caller's: it
    /// needs the stream's head.
    pub fn settles(lease: Option<&Self>, instance: &FenceInstance, through: logkeeper_contract::Lsn) -> bool {
        match lease.map(|lease| lease.state) {
            None => true,
            Some(FenceLeaseState::Opening { .. }) => false,
            Some(FenceLeaseState::Open { fence_seen, sent_through }) => fence_seen >= instance.added_at && through.0 >= sent_through.0,
            Some(FenceLeaseState::Ended { last }) => fork_fence_step::lease_ended_settles(through.0, last.0),
        }
    }
}

fn slot_key(family: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/fork-fence", family.simple()))?.key().clone())
}

fn lease_key(family: Uuid, stream: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/fence-leases/{}", family.simple(), stream.simple()))?
        .key().clone())
}

async fn read_fence_record<T: serde::de::DeserializeOwned>(
    store: &UnitStore, key: &ObjectKey, format: u8, name: &str,
) -> Result<Option<(T, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    let body = unframed(&bytes, format, rtdb_value::errors::FORMAT_UNSUPPORTED, name)?;
    Ok(Some((serde_json::from_slice(body).map_err(|_| malformed())?, tag)))
}

async fn write_fence_record(
    store: &UnitStore, key: &ObjectKey, expected: Option<&Tag>, format: u8, record: &impl Serialize,
) -> Result<Option<Tag>> {
    let bytes = framed(format, &serde_json::to_vec(record).map_err(|_| malformed())?);
    if let Some(tag) = expected {
        return Ok(match store.replace(key, tag, bytes).await? {
            ReplaceOutcome::Replaced(tag) => Some(tag),
            ReplaceOutcome::Conflict => None,
        });
    }
    Ok(match store.create(key, bytes).await? {
        CreateOutcome::Created(tag) => Some(tag),
        CreateOutcome::Occupied => None,
    })
}

/// What a hold create found (H.2.2, H.19 U6).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HoldOpen {
    /// The instance stands in `Arming`.
    Opened(FenceInstance),
    /// This request's earlier attempt is `Granted { v }`, or already publishing `v`'s mask: the coordinator waits within its
    /// turn for `v` to be decided and its instance removed, then answers from the receipt (H.2.8).
    Wait { v: Version },
    /// Another request's hold stands, or heads the queue. `foreign` when its issuer is another database: this request is
    /// then queued, and the foreign issuer's own due is what removes a stale instance (H.19 U6, U7).
    Busy { issuer: Uuid, foreign: bool },
    /// The slot changed after the version this fence was timed over ([`ForkFence::timed_over`]), so the timer that ends the
    /// fence may be spent. Nothing was written, and the request can come again.
    Overtaken,
}

/// The eraser's handle on its own instance of the family slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkFence {
    family: Uuid,
    issuer: Uuid,
    request_id: [u8; 32],
    attempt: FreezeAttempt,
    nonce: std::sync::Arc<std::sync::OnceLock<[u8; 16]>>,
    held: HeldUnits,
    /// The slot version read before the timer that ends this hold was stored.
    timed_over: Option<u64>,
}

impl ForkFence {
    /// A retention-hold capture of `captures` (hold id, subject digests) by `issuer`, with a fresh instance nonce (H.12).
    pub fn hold(
        family: Uuid, issuer: Uuid, request_id: [u8; 32], attempt: FreezeAttempt,
        captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Self {
        let held = captures.into_iter().flat_map(|(_, units)| units).collect();
        Self { family, issuer, request_id, attempt, nonce: Default::default(), held: HeldUnits::Units(held), timed_over: None }
    }

    /// The publication of `issuer`'s masks through ledger position `mark`, gating every unit (H.16.1).
    pub fn publication(family: Uuid, issuer: Uuid, mark: u64) -> Self {
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 0, h: mark };
        Self { family, issuer, request_id: NO_REQUEST, attempt, nonce: Default::default(), held: HeldUnits::All, timed_over: None }
    }

    /// Bind once before attempting the first slot CAS. A lost reply or cancelled open must reuse the nonce.
    fn bind(&self, entropy: &dyn bijection_effects::Entropy) -> Result<FenceIdentity> {
        if self.nonce.get().is_none() {
            let nonce = super::fresh_uuid(entropy)?.into_bytes();
            self.nonce.get_or_init(|| nonce);
        }
        self.identity()
    }

    fn identity(&self) -> Result<FenceIdentity> {
        let instance = *self.nonce.get().ok_or_else(fenced)?;
        Ok(FenceIdentity { issuer: self.issuer, request_id: self.request_id, attempt: self.attempt, instance })
    }

    fn recovered(family: Uuid, identity: FenceIdentity, held: HeldUnits) -> Self {
        let FenceIdentity { issuer, request_id, attempt, instance } = identity;
        Self { family, issuer, request_id, attempt, nonce: std::sync::Arc::new(instance.into()), held, timed_over: None }
    }

    /// Lets this hold open only while the slot is at `version`, which its issuer read before it stored the timer that ends the
    /// hold. A firing of that timer changes the version first ([`Self::overtake`]), so a writer that stalled in between opens
    /// no fence that nothing would end.
    pub fn timed_over(self, version: u64) -> Self { Self { timed_over: Some(version), ..self } }

    /// Moves the slot to a new version, so that no hold timed over an earlier one opens any more. A firing does it before it
    /// looks for what stands: a hold opened before this is found, and one that comes after it is refused.
    pub async fn overtake(store: &UnitStore, family: Uuid) -> Result<()> {
        SlotRecord::update(store, family, SlotDuty::Settlement, |_| Ok(SlotEdit::Write(()))).await?;
        Ok(())
    }

    pub fn family(&self) -> Uuid { self.family }

    pub fn held(&self) -> &HeldUnits { &self.held }

    fn own_wait_version(slot: &SlotRecord, issuer: Uuid, request: [u8; 32]) -> Option<Version> {
        for instance in slot.instances.iter() {
            if instance.identity.issuer != issuer || instance.identity.request_id != request { continue; }
            match instance.phase {
                FencePhase::Granted { v } => return Some(v),
                FencePhase::Publishing { mark } => return Some(Version(mark)),
                FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured => {}
            }
        }
        None
    }

    fn supersede_own_holds(slot: &mut SlotRecord, issuer: Uuid, request: [u8; 32]) -> bool {
        let before = slot.instances.len();
        slot.instances.retain(|instance| !(instance.identity.issuer == issuer && instance.identity.request_id == request));
        fork_fence_step::slot_retain_changed(before, slot.instances.len())
    }

    /// Adds this hold instance in `Arming`, before any lease is read (H.8), by one CAS on the slot (H.2.2, H.19 U6):
    /// - the same request's instance below `Granted` is superseded (its later CAS to `Granted` fails, H.2.3);
    /// - the same request's `Granted { v }`, or the `Publishing` instance that replaced it, answers [`HoldOpen::Wait`];
    /// - another hold answers [`HoldOpen::Busy`]: hold instances of one family stay mutually exclusive (H.18), and a hold of
    ///   another issuer enqueues this request once in `fence_queue`, with no `gating_gen` change;
    /// - with no hold standing, the create is admitted only while the queue is empty or headed by this request.
    ///
    /// Publications never stand in the way. A database that ended is refused once its slot is closed ([`Self::release_ended`]).
    pub async fn open_hold(
        &self, store: &UnitStore, subtree: Vec<Uuid>, coordinator: Option<(u32, u64)>, ticket: Option<(u64, u64)>,
        now_micros: impl Fn() -> i64,
    ) -> Result<HoldOpen> {
        let identity = self.bind(store.keys().entropy().as_ref())?;
        let issuer = identity.issuer;
        let request = identity.request_id;
        let (open, slot) = SlotRecord::update(store, self.family, SlotDuty::Admission, |slot| {
            slot.admit(issuer)?;
            if slot.instance(&identity).is_some() { return Ok(SlotEdit::Keep(None)); }
            if self.timed_over.is_some_and(|version| version != slot.version) {
                return Ok(SlotEdit::Keep(Some(HoldOpen::Overtaken)));
            }
            if let Some(v) = Self::own_wait_version(slot, issuer, request) {
                return Ok(SlotEdit::Keep(Some(HoldOpen::Wait { v })));
            }
            let superseded = Self::supersede_own_holds(slot, issuer, request);
            self.open_hold_standing_or_admit(slot, identity, &subtree, coordinator, ticket, &now_micros, superseded)
        }).await?;
        match open {
            Some(open) => Ok(open),
            None => slot.instance(&identity).cloned().map(HoldOpen::Opened).ok_or_else(fenced),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn open_hold_standing_or_admit(
        &self, slot: &mut SlotRecord, identity: FenceIdentity, subtree: &[Uuid],
        coordinator: Option<(u32, u64)>, ticket: Option<(u64, u64)>,
        now_micros: &impl Fn() -> i64, superseded: bool,
    ) -> Result<SlotEdit<Option<HoldOpen>>> {
        let (issuer, request) = (identity.issuer, identity.request_id);
        let queued = slot.fence_queue.iter().any(|waiter| waiter.is_create(issuer, request));
        let waiter = FenceWaiter {
            issuer, party: FenceParty::Create { request_id: request, eligibility: FenceEligibility::Unobserved },
        };
        if let Some(standing) = slot.instances.iter().find(|instance| instance.is_hold()) {
            let foreign = standing.identity.issuer != issuer;
            let busy = Some(HoldOpen::Busy { issuer: standing.identity.issuer, foreign });
            if foreign && !queued {
                slot.fence_queue.push(waiter);
                return Ok(SlotEdit::Write(busy));
            }
            return Ok(if superseded { SlotEdit::Write(busy) } else { SlotEdit::Keep(busy) });
        }
        self.open_hold_queue_or_push(slot, identity, subtree, coordinator, ticket, now_micros, superseded, queued, waiter)
    }

    #[allow(clippy::too_many_arguments)]
    fn open_hold_queue_or_push(
        &self, slot: &mut SlotRecord, identity: FenceIdentity, subtree: &[Uuid],
        coordinator: Option<(u32, u64)>, ticket: Option<(u64, u64)>,
        now_micros: &impl Fn() -> i64, superseded: bool, queued: bool, waiter: FenceWaiter,
    ) -> Result<SlotEdit<Option<HoldOpen>>> {
        let (issuer, request) = (identity.issuer, identity.request_id);
        let changed = slot.advance_fence_queue(now_micros(), Some((issuer, request))) || superseded;
        if let Some(head) = slot.fence_queue.first()
            && !head.is_create(issuer, request)
        {
            let busy = Some(HoldOpen::Busy { issuer: head.issuer, foreign: head.issuer != issuer });
            return Ok(match fork_fence_step::queue_head_busy_action(queued, changed) {
                QueueBusyAction::PushAndWrite => { slot.fence_queue.push(waiter); SlotEdit::Write(busy) }
                QueueBusyAction::WriteOnly => SlotEdit::Write(busy),
                QueueBusyAction::KeepOnly => SlotEdit::Keep(busy),
            });
        }
        if !slot.fence_queue.is_empty() { slot.fence_queue.remove(0); }
        slot.instances.push(FenceInstance {
            identity, added_at: 0, phase: FencePhase::Arming, held: self.held.clone(),
            subtree: subtree.to_vec(), coordinator, ticket,
        });
        Ok(SlotEdit::Write(None))
    }

    /// Records the turn this instance now runs in (H.15.4): `false` once the instance is gone or past `Captured`, when the
    /// coordinator re-opens a new instance and captures again.
    pub async fn follow_ticket(&self, store: &UnitStore, ticket: (u64, u64)) -> Result<bool> {
        let identity = self.identity()?;
        let (followed, _) = SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            let Some(instance) = slot.instances.iter_mut().find(|instance| instance.identity == identity) else {
                return Ok(SlotEdit::Keep(false));
            };
            if !matches!(instance.phase, FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured) {
                return Ok(SlotEdit::Keep(false));
            }
            if instance.ticket == Some(ticket) {
                return Ok(SlotEdit::Keep(true));
            }
            instance.ticket = Some(ticket);
            Ok(SlotEdit::Write(true))
        }).await?;
        Ok(followed)
    }

    /// Binds this instance to the decision at `v` (H.2.3, HC2): one CAS from `Captured`, its own full identity, to
    /// `Granted { v }`. Refused [`fenced`] once the instance was closed or superseded: the coordinator then refuses `v`.
    pub async fn grant(&self, store: &UnitStore, v: Version) -> Result<()> {
        if self.advance(store, |phase| *phase == FencePhase::Captured, FencePhase::Granted { v }).await? {
            return Ok(());
        }
        Err(fenced())
    }

    /// Removes this instance only while it is below `Granted` (H.2.2): every non-grant exit of a turn. A `Granted { v }`
    /// instance outlives the turn until `v` is decided (HC2).
    pub async fn close_ungranted(&self, store: &UnitStore) -> Result<()> {
        let identity = self.identity()?;
        SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            let before = slot.instances.len();
            slot.instances.retain(|instance| !(instance.identity == identity
                && matches!(instance.phase, FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured)));
            Ok(if fork_fence_step::slot_retain_changed(before, slot.instances.len()) { SlotEdit::Write(()) } else { SlotEdit::Keep(()) })
        }).await?;
        Ok(())
    }

    fn has_published_mark(slot: &SlotRecord, issuer: Uuid, request: [u8; 32], publishing: FencePhase) -> bool {
        slot.instances.iter().any(|instance| instance.identity.issuer == issuer
            && instance.identity.request_id == request && instance.phase == publishing)
    }

    /// Replaces this hold instance, in a phase `from` admits, by the publication of its erase's mask at `mark` (H.19 G4):
    /// one CAS removes it and adds a fresh `Publishing { mark }` instance of the same issuer and request, gating every unit,
    /// so the gating is never absent in between (H.19 U5). It keeps the units of the hold ([`HeldUnits::AllFor`]).
    /// `true` once that publication stands; `false` if neither does.
    pub async fn publish_hold(&self, store: &UnitStore, from: impl Fn(&FencePhase) -> bool, mark: u64) -> Result<bool> {
        let identity = self.identity()?;
        let publishing = FencePhase::Publishing { mark };
        let issuer = identity.issuer;
        let request = identity.request_id;
        let (replaced, _) = SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            if Self::has_published_mark(slot, issuer, request, publishing) {
                return Ok(SlotEdit::Keep(true));
            }
            let Some(at) = slot.instances.iter().position(|instance| instance.identity == identity && from(&instance.phase)) else {
                return Ok(SlotEdit::Keep(false));
            };
            let hold = slot.instances.remove(at);
            let units = hold.hold_units();
            slot.instances.push(FenceInstance {
                identity: FenceIdentity {
                    instance: super::fresh_uuid(store.keys().entropy().as_ref())?.into_bytes(),
                    ..hold.identity
                },
                added_at: 0, phase: publishing,
                held: HeldUnits::AllFor(units), subtree: hold.subtree, coordinator: None, ticket: None,
            });
            Ok(SlotEdit::Write(true))
        }).await?;
        Ok(replaced)
    }

    fn finish_restore_party_edit(
        slot: &mut SlotRecord, busy: Option<RestoreParty>, queued: bool, progressed: bool, waiter: FenceWaiter,
    ) -> SlotEdit<RestoreParty> {
        let answer = match busy { Some(party) => party, None => RestoreParty::Taken };
        match fork_fence_step::restore_party_edit_action(queued, progressed) {
            RestoreEditAction::Keep => SlotEdit::Keep(answer),
            RestoreEditAction::Write => SlotEdit::Write(answer),
            RestoreEditAction::PushAndWrite => {
                slot.fence_queue.push(waiter);
                SlotEdit::Write(answer)
            }
        }
    }

    /// A restore or rewind at `issuer` takes the virtual party `HOLD(lineage)` (§2.10-H.19 G10, U13): by one CAS it heads the
    /// family's hold queue while no hold instance stands, and stays its head until [`ForkFence::release_restore_party`]. A hold
    /// create is admitted only while the queue is empty or headed by itself ([`ForkFence::open_hold`]), so no hold snapshots while
    /// the restore runs, and no restore lands between a standing hold's snapshot and its decision. Otherwise it is queued once,
    /// FIFO with other issuers' holds (U6), and answers [`RestoreParty::Busy`]. Publications never stand in its way.
    pub async fn take_restore_party(
        store: &UnitStore, family: Uuid, issuer: Uuid, now_micros: impl Fn() -> i64,
    ) -> Result<RestoreParty> {
        let (party, _) = SlotRecord::update(store, family, SlotDuty::Admission, |slot| {
            slot.admit(issuer)?;
            let queued = slot.fence_queue.iter().any(|waiter| waiter.is_restore(issuer));
            let waiter = FenceWaiter { issuer, party: FenceParty::Restore };
            let mut progressed = false;
            let busy = match slot.instances.iter().find(|instance| instance.is_hold()) {
                Some(standing) => Some(RestoreParty::Busy { issuer: standing.identity.issuer }),
                None => {
                    progressed = slot.advance_fence_queue(now_micros(), None);
                    slot.fence_queue.first()
                        .filter(|head| !head.is_restore(issuer))
                        .map(|head| RestoreParty::Busy { issuer: head.issuer })
                }
            };
            Ok(Self::finish_restore_party_edit(slot, busy, queued, progressed, waiter))
        }).await?;
        Ok(party)
    }

    /// Releases `issuer`'s `HOLD(lineage)` (§2.10-H.19 G10): its restore ended, or its issuer's own serialized actor (Home's
    /// `HoldFenceClose` firing, an N = 1 writer's hold or seat open) found it left by a restorer that died; no restore of the
    /// issuer runs beside that actor.
    pub async fn release_restore_party(store: &UnitStore, family: Uuid, issuer: Uuid) -> Result<()> {
        SlotRecord::update(store, family, SlotDuty::Settlement, |slot| {
            let before = slot.fence_queue.len();
            slot.fence_queue.retain(|waiter| !waiter.is_restore(issuer));
            Ok(if fork_fence_step::slot_retain_changed(before, slot.fence_queue.len()) { SlotEdit::Write(()) } else { SlotEdit::Keep(()) })
        }).await?;
        Ok(())
    }

    /// Adds this publication's instance beside whatever stands (H.18), or resumes the issuer's instance publishing the
    /// same mark, which a stopped publisher left (acc6f0928c's recovery, kept).
    pub async fn open_publication(&mut self, store: &UnitStore, subtree: Vec<Uuid>) -> Result<FenceInstance> {
        let identity = self.bind(store.keys().entropy().as_ref())?;
        let FencePhase::Publishing { .. } = self.phase() else { return Err(malformed()) };
        let wanted = self.phase();
        let (identity, slot) = SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            slot.admit(identity.issuer)?;
            if let Some(standing) = slot.instances.iter()
                .find(|instance| instance.identity.issuer == identity.issuer && instance.phase == wanted)
            {
                return Ok(SlotEdit::Keep(standing.identity));
            }
            slot.instances.push(FenceInstance {
                identity, added_at: 0, phase: wanted, held: HeldUnits::All,
                subtree: subtree.clone(), coordinator: None, ticket: None,
            });
            Ok(SlotEdit::Write(identity))
        }).await?;
        *self = Self::recovered(self.family, identity, HeldUnits::All);
        slot.instance(&identity).cloned().ok_or_else(fenced)
    }

    fn phase(&self) -> FencePhase {
        match self.held {
            HeldUnits::All | HeldUnits::AllFor(_) => FencePhase::Publishing { mark: self.attempt.h },
            HeldUnits::Units(_) => FencePhase::Arming,
        }
    }

    /// Moves this instance from a phase `from` admits to `to`, by CAS. `false` once the instance is gone or elsewhere.
    pub async fn advance(&self, store: &UnitStore, from: impl Fn(&FencePhase) -> bool, to: FencePhase) -> Result<bool> {
        let identity = self.identity()?;
        if rtdb_buggify::buggify!("lineage::delay_phase_advance") {
            rtdb_effects::yield_now().await;
        }
        let (moved, _) = SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            let found = slot.instances.iter_mut().find(|instance| instance.identity == identity);
            let already = found.as_ref().is_some_and(|instance| instance.phase == to);
            let admits = found.as_ref().is_some_and(|instance| from(&instance.phase));
            match (fork_fence_step::advance_phase_action(found.is_some(), already, admits), found) {
                (AdvancePhaseAction::AlreadyTarget, _) => Ok(SlotEdit::Keep(true)),
                (AdvancePhaseAction::Transition, Some(instance)) => {
                    instance.phase = to;
                    Ok(SlotEdit::Write(true))
                }
                _ => Ok(SlotEdit::Keep(false)),
            }
        }).await?;
        Ok(moved)
    }

    /// Commits the capture boundary: the members found by the post-create scan are settled and captured (H.19 G7).
    pub async fn seal_capture(&self, store: &UnitStore) -> Result<()> {
        if rtdb_buggify::buggify!("lineage::delay_capture_seal") {
            rtdb_effects::yield_now().await;
        }
        if self.advance(store, |phase| matches!(phase, FencePhase::Arming | FencePhase::Capturing), FencePhase::Captured).await? {
            return Ok(());
        }
        Err(fenced())
    }

    /// Removes exactly this instance (H.12, H.19.0); nothing if it is already gone.
    pub async fn close(&self, store: &UnitStore) -> Result<()> {
        let identity = self.identity()?;
        SlotRecord::update(store, self.family, SlotDuty::Settlement, |slot| {
            let before = slot.instances.len();
            slot.instances.retain(|instance| instance.identity != identity);
            Ok(if fork_fence_step::slot_retain_changed(before, slot.instances.len()) { SlotEdit::Write(()) } else { SlotEdit::Keep(()) })
        }).await?;
        Ok(())
    }

    /// The hold instance an earlier writer of `issuer`, below writer epoch `epoch`, left: a successor's to settle once
    /// its keeper fence fixed that writer's terminal outcome.
    pub async fn previous_writer(store: &UnitStore, family: Uuid, issuer: Uuid, epoch: u64) -> Result<Option<Self>> {
        Self::left_by(store, family, issuer, |held| held < epoch).await
    }

    async fn left_by(store: &UnitStore, family: Uuid, issuer: Uuid, epoch: impl Fn(u64) -> bool) -> Result<Option<Self>> {
        Ok(SlotRecord::current(store, family).await?.instances.into_iter()
            .find(|instance| instance.is_hold() && instance.identity.issuer == issuer && epoch(instance.identity.attempt.epoch))
            .map(|instance| Self::recovered(family, instance.identity, instance.held)))
    }

    /// Removes `issuer`'s publications whose marks at or below `through` already landed: recovery's release of a
    /// publisher that stopped after its mark and before its removal (H.16, HG6).
    pub async fn release_published(store: &UnitStore, family: Uuid, issuer: Uuid, through: u64) -> Result<()> {
        SlotRecord::update(store, family, SlotDuty::Settlement, |slot| {
            let before = slot.instances.len();
            slot.instances.retain(|instance| {
                let (is_pub, mark) = match instance.phase {
                    FencePhase::Publishing { mark } => (true, mark),
                    _ => (false, 0),
                };
                !fork_fence_step::publication_mark_settled(instance.identity.issuer == issuer, is_pub, mark, through)
            });
            Ok(if fork_fence_step::slot_retain_changed(before, slot.instances.len()) { SlotEdit::Write(()) } else { SlotEdit::Keep(()) })
        }).await?;
        Ok(())
    }

    /// Whether the family's slot holds an instance `issuer` issued.
    pub async fn stands(store: &UnitStore, family: Uuid, issuer: Uuid) -> Result<bool> {
        Ok(SlotRecord::current(store, family).await?.instances.iter().any(|instance| instance.identity.issuer == issuer))
    }

    fn issuer_hold_instances(slot: &SlotRecord, issuer: Uuid) -> impl Iterator<Item = &FenceInstance> + Clone {
        slot.instances.iter().filter(move |instance| instance.identity.issuer == issuer && instance.is_of_hold())
    }

    fn drop_issuer_waiters(slot: &mut SlotRecord, issuer: Uuid) {
        slot.fence_queue.retain(|waiter| waiter.issuer != issuer);
    }

    /// Removes every instance and queue entry of `issuer`, whose log has ended by a drop or a loss and whose masking mark is
    /// closed, and answers what is on record about its retention holds. The erase ledger's `ClosedMark` is the one caller: the End
    /// alone proves nothing, because a delayed publisher can still raise an open mark. Another issuer's entries are never touched.
    ///
    /// An instance of a retention hold is on that record before it goes ([`UnconfirmedHolds::hand_over`]). While the record can not be
    /// written, that instance stays and only the rest goes. The same write closes the slot for `issuer`, also where nothing is
    /// found, so a writer of it that wakes later places nothing: what it added before is seen here, and the rest is refused.
    pub async fn release_ended(store: &UnitStore, family: Uuid, issuer: Uuid) -> Result<UnconfirmedHolds> {
        loop {
            let slot = SlotRecord::current(store, family).await?;
            let of_holds = Self::issuer_hold_instances(&slot, issuer);
            let recorded = UnconfirmedHolds::hand_over(store, issuer, of_holds).await;
            let leaves = |instance: &FenceInstance| !instance.is_of_hold()
                || recorded.as_ref().is_ok_and(|record| record.leaves_slot(&instance.identity));
            let (left, _) = SlotRecord::update(store, family, SlotDuty::Settlement, |slot| {
                let before = (slot.part(issuer), slot.instances.len(), slot.fence_queue.len());
                slot.instances.retain(|instance| instance.identity.issuer != issuer || !leaves(instance));
                Self::drop_issuer_waiters(slot, issuer);
                let after = settled(before.0, slot.part(issuer).stands);
                if after.closed { slot.closed.insert(issuer); }
                let unchanged = before == (after, slot.instances.len(), slot.fence_queue.len());
                Ok(if unchanged { SlotEdit::Keep(after.stands) } else { SlotEdit::Write(after.stands) })
            }).await?;
            let record = recorded?;
            // One that came between the two steps is not on record yet.
            if !left { return Ok(record); }
        }
    }
}

pub fn fenced() -> Anomaly {
    Anomaly::from_code(
        public::ERASURE_FENCED.code(),
        "A family retention-hold fence blocks the operation",
    )
}

/// A hold, a publication or a restore of a database that ended. Nothing of it was placed, and no retry changes that.
fn issuer_ended() -> Anomaly {
    Anomaly::from_code(crate::errors::FENCE_ISSUER_ENDED, "Not placed: the database has ended")
}

/// An End of a database refused while the family slot holds an instance it issued (§2.10-H.19 U7, `hold-draining`): retryable,
/// once its instances are removed.
pub fn fence_draining() -> Anomaly {
    Anomaly::from_code(
        public::ERASURE_FENCED.code(),
        "hold-draining: the database's retention-hold or publication instance still stands; its End waits for it",
    )
}

/// A restore at an issuer waited a turn for `HOLD(lineage)` (§2.10-H.19 G10): retryable.
pub fn restore_fence_busy() -> Anomaly {
    Anomaly::from_code(
        public::ERASURE_FENCED.code(),
        "A restore at a retention-hold issuer waits for the family's hold to be decided",
    )
}

/// Another hold instance of the family stands: an internal retry in the erase's turn (H.2.2, H.18).
pub fn hold_busy() -> Anomaly {
    Anomaly::from_code(
        public::ERASURE_FENCED.code(),
        "Another retention hold of the family is capturing",
    )
}

/// The writes a gated frame can expose or mask.
#[derive(Default)]
pub struct FencedWrites {
    pub units: BTreeSet<[u8; 32]>,
    pub masked: BTreeSet<[u8; 32]>,
    pub touches_all: bool,
}

/// The unit-store gate consumes these classes without knowing transaction types.
pub enum GatedFrame {
    Transaction(FencedWrites),
    Commit(FencedWrites),
    Restore,
}

impl GatedFrame {
    fn written_units(&self) -> Option<&BTreeSet<[u8; 32]>> {
        match self {
            Self::Transaction(writes) | Self::Commit(writes) => Some(&writes.units),
            Self::Restore => None,
        }
    }
}

pub trait FrameClass {
    fn gated(&self) -> Result<Option<GatedFrame>>;
}

/// The union a member gates over the instances that apply to it (H.18): every unit while a publication applies.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Gating {
    pub all: bool,
    pub units: BTreeSet<[u8; 32]>,
}

impl Gating {
    pub fn is_open(&self) -> bool { fork_fence_step::gating_is_open(self.all, self.units.is_empty()) }

    fn meets(&self, writes: &FencedWrites) -> bool {
        fork_fence_step::meets_fence(
            self.all, writes.touches_all,
            || !writes.units.is_disjoint(&self.units),
            || !writes.masked.is_disjoint(&self.units),
        )
    }
}

/// A group's gated frames, classified before its first append.
#[derive(Default)]
pub struct GatedFrames {
    frames: Vec<(usize, GatedFrame)>,
}

impl GatedFrames {
    pub fn classify(frames: impl IntoIterator<Item = impl FrameClass>) -> Result<Self> {
        let mut gated = Self::default();
        for (index, frame) in frames.into_iter().enumerate() {
            if let Some(frame) = frame.gated()? {
                gated.frames.push((index, frame));
            }
        }
        Ok(gated)
    }

    pub fn is_exempt(&self) -> bool { fork_fence_step::group_exempt(self.frames.len()) }

    pub fn units(&self) -> BTreeSet<[u8; 32]> {
        self.frames.iter().filter_map(|(_, frame)| frame.written_units()).flatten().copied().collect()
    }

    /// HG2: a committing decision meeting the gating answers `hold-gated`; a transaction or restore `ErasureFenced`.
    fn check_gating(&self, gating: &Gating) -> Result<()> {
        fork_fence_step::gate_group(
            gating.is_open(),
            || self.frames.iter().any(|(_, frame)| matches!(frame, GatedFrame::Commit(writes) if gating.meets(writes))),
            || self.frames.iter().any(|(_, frame)| match frame {
                GatedFrame::Transaction(writes) => gating.meets(writes),
                GatedFrame::Restore => true,
                GatedFrame::Commit(_) => false,
            }),
        ).answer()
    }
}

impl GroupGate {
    fn answer(self) -> Result<()> {
        match self {
            GroupGate::Admit => Ok(()),
            GroupGate::HoldGated => Err(hold_gated()),
            GroupGate::ErasureFenced => Err(fenced()),
        }
    }
}

fn hold_gated() -> Anomaly {
    Anomaly::from_code(crate::errors::HOLD_GATED,
        "A family retention-hold fence blocks the transaction's commit")
}

/// Deletes a disposed stream's lease alongside its other lineage records.
pub async fn delete_lease(store: &UnitStore, family: Uuid, stream: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, &lease_key(family, stream)?).await
}

/// Removes the lease that is stored for `stream`, unless the stream's id is not spent. Answers whether none is left of it.
/// The lease is read first and only that version is deleted. A spent id is permanent and its stream sends nothing any more,
/// so no order of the writes lets this take the lease of a stream that may still send.
async fn release_spent_lease(store: &UnitStore, family: Uuid, stream: Uuid) -> Result<bool> {
    let Some((_, tag)) = FenceLease::read(store, family, stream).await? else { return Ok(true) };
    if !lineage(store, stream).await?.is_spent() { return Ok(false); }
    Ok(store.delete_tagged(&lease_key(family, stream)?, &tag).await?.is_absent())
}

async fn retire_slot_leases(
    store: &UnitStore, family: Uuid, leases: &crate::passthrough::Passthrough,
    occupied: &impl Fn() -> Anomaly,
) -> Result<()> {
    let mut walk = rtdb_blob::ListingWalk::begin();
    while let Some(after) = walk.asks() {
        let page = store.list_page(leases.key(), after, 1).await?;
        walk.advance(page.next, Some(leases.key()))?;
        for object in &page.entries {
            let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
            let stream = Uuid::try_parse(name).map_err(|_| malformed())?;
            if !release_spent_lease(store, family, stream).await? { return Err(occupied()); }
        }
    }
    Ok(())
}

/// Retires a dead family's slot after destroying its lineage secret.
/// The caller has removed the last member and fenced new births.
/// A writer that outlived its database can open a lease after the disposal deleted it ([`release_spent_lease`]). One that it
/// opens after the listing here stays as litter: only an eraser with an instance in the slot reads a lease, and the slot goes.
pub(crate) async fn retire_slot(
    store: &UnitStore, family: Uuid, destroy: impl std::future::Future<Output = Result<()>>,
) -> Result<()> {
    let slot = SlotRecord::read(store, family).await?;
    let leases = Passthrough::register_entry(Register::Lineage, &format!("{}/fence-leases", family.simple()))?;
    let occupied = || Anomaly::from_code(public::ERASURE_FENCED.code(),
        "The family fence cannot retire while an instance, waiter or lease remains");
    let blocked = fork_fence_step::slot_retire_blocked(
        slot.is_some(),
        slot.as_ref().is_some_and(|(s, _)| !s.instances.is_empty()),
        slot.as_ref().is_some_and(|(s, _)| !s.fence_queue.is_empty()),
    );
    if blocked {
        return Err(occupied());
    }
    retire_slot_leases(store, family, &leases, &occupied).await?;
    destroy.await?;
    if let Some((_, tag)) = slot && !store.delete_tagged(&slot_key(family)?, &tag).await?.is_absent() {
        return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED,
            "The family fence changed during retirement"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instance(added_at: u64) -> FenceInstance {
        let fence = ForkFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 }, BTreeSet::new());
        FenceInstance {
            identity: fence.bind(rtdb_effects::system::entropy().as_ref()).unwrap(), added_at, phase: FencePhase::Arming, held: HeldUnits::Units(BTreeSet::new()),
            subtree: Vec::new(), coordinator: None, ticket: None,
        }
    }

    /// Unrun. Neither a publication of a hold without its units nor one of a plain erase with some is ever read or written.
    #[test]
    fn a_publication_of_a_hold_names_the_units_of_the_hold() {
        let published = |request_id, held| FenceInstance {
            identity: FenceIdentity { request_id, ..instance(1).identity }, phase: FencePhase::Publishing { mark: 9 }, held, ..instance(1)
        };
        let units = || HeldUnits::AllFor([[7; 32]].into());
        assert!(published([2; 32], units()).is_sound() && published(NO_REQUEST, HeldUnits::All).is_sound());
        for unsound in [
            published([2; 32], HeldUnits::All), published([2; 32], HeldUnits::AllFor(BTreeSet::new())),
            published([2; 32], HeldUnits::Units([[7; 32]].into())), published(NO_REQUEST, units()),
        ] {
            assert!(!unsound.is_sound(), "{unsound:?}");
        }
    }

    #[tokio::test]
    async fn retirement_waits_for_every_hold_instance_waiter_and_lease() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let stream = Uuid::from_u128(2);
        let key = slot_key(family).unwrap();
        let mut slot = SlotRecord { version: 3, gating_gen: 1, instances: vec![instance(1)], fence_queue: Vec::new(), closed: BTreeSet::from([stream]) };
        let tag = write_fence_record(&store, &key, None, SLOT_FORMAT, &slot).await.unwrap().unwrap();
        let refuse = async || {
            let destroy = async { panic!("a family with outstanding hold work cannot be destroyed") };
            assert!(retire_slot(&store, family, destroy).await.unwrap_err().has_detail(public::ERASURE_FENCED));
        };
        refuse().await;

        slot.instances.clear();
        slot.fence_queue.push(FenceWaiter { issuer: family, party: FenceParty::Restore });
        let tag = write_fence_record(&store, &key, Some(&tag), SLOT_FORMAT, &slot).await.unwrap().unwrap();
        refuse().await;

        slot.fence_queue.clear();
        write_fence_record(&store, &key, Some(&tag), SLOT_FORMAT, &slot).await.unwrap().unwrap();
        FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Ended { last: Lsn(0) } }
            .write(&store, family, stream, None).await.unwrap().unwrap();
        refuse().await;

        delete_lease(&store, family, stream).await.unwrap();
        retire_slot(&store, family, async { Ok(()) }).await.unwrap();
        assert!(SlotRecord::read(&store, family).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_lease_opened_after_its_stream_was_disposed_does_not_hold_the_family_secret() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let stream = Uuid::from_u128(2);
        let late = FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Opening { sent_through: Lsn(0) } };
        late.write(&store, family, stream, None).await.unwrap().unwrap();
        let live = async { panic!("a stream whose id is not spent still holds the family") };
        assert!(retire_slot(&store, family, live).await.unwrap_err().has_detail(public::ERASURE_FENCED));

        assert!(spend(&store, stream).await.unwrap());
        let mut destroyed = false;
        retire_slot(&store, family, async { destroyed = true; Ok(()) }).await.unwrap();
        assert!(destroyed);
        assert!(FenceLease::read(&store, family, stream).await.unwrap().is_none());
    }

    #[test]
    fn hold_gate_refuses_only_matching_writes_and_all_unit_operations() {
        let held = [7; 32];
        let other = [8; 32];
        let gating = Gating { all: false, units: [held].into() };
        let writes = |unit| FencedWrites { units: [unit].into(), ..Default::default() };
        let check = |frame, gating: &Gating| GatedFrames { frames: vec![(0, frame)] }.check_gating(gating);
        assert!(check(GatedFrame::Transaction(writes(other)), &gating).is_ok());
        assert!(check(GatedFrame::Commit(writes(other)), &gating).is_ok());
        assert_eq!(check(GatedFrame::Transaction(writes(held)), &gating).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Commit(writes(held)), &gating).unwrap_err().code, crate::errors::HOLD_GATED);
        assert_eq!(check(GatedFrame::Restore, &gating).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Transaction(FencedWrites { touches_all: true, ..Default::default() }), &gating).unwrap_err().code, fenced().code);
        let publishing = Gating { all: true, units: BTreeSet::new() };
        assert_eq!(check(GatedFrame::Transaction(writes(other)), &publishing).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Commit(writes(other)), &publishing).unwrap_err().code, crate::errors::HOLD_GATED);
        assert!(check(GatedFrame::Restore, &Gating::default()).is_ok());
    }

    #[test]
    fn a_masked_commit_takes_priority_over_a_restore_in_either_order() {
        let held = [7; 32];
        let gating = Gating { all: false, units: [held].into() };
        assert!(GatedFrames::default().is_exempt());
        for commit_first in [false, true] {
            let commit = GatedFrame::Commit(FencedWrites { masked: [held].into(), ..Default::default() });
            let frames = if commit_first { [commit, GatedFrame::Restore] } else { [GatedFrame::Restore, commit] };
            let group = GatedFrames { frames: frames.into_iter().enumerate().collect() };
            assert!(!group.is_exempt());
            assert!(group.check_gating(&Gating::default()).is_ok());
            assert_eq!(group.check_gating(&gating).unwrap_err().code, crate::errors::HOLD_GATED);
            assert!(group.units().is_empty());
        }
    }

    #[test]
    fn hold_lease_round_trips_the_opening_boundary_and_generation() {
        for state in [
            FenceLeaseState::Opening { sent_through: Lsn(13) },
            FenceLeaseState::Open { fence_seen: 9, sent_through: Lsn(17) },
            FenceLeaseState::Ended { last: Lsn(19) },
        ] {
            let lease = FenceLease { epoch: 4, seq: 3, state };
            let encoded = serde_json::to_vec(&lease).unwrap();
            assert_eq!(serde_json::from_slice::<FenceLease>(&encoded).unwrap(), lease);
        }
    }

    #[test]
    fn a_lease_settles_an_instance_it_saw_at_or_after_the_add() {
        let added = instance(5);
        let through = logkeeper_contract::Lsn(4);
        let open = |fence_seen, sent_through| FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Open { fence_seen, sent_through: Lsn(sent_through) } };
        assert!(FenceLease::settles(None, &added, through));
        assert!(FenceLease::settles(Some(&open(5, 4)), &added, through));
        assert!(FenceLease::settles(Some(&open(8, 4)), &added, through), "slot churn after the add never resets a settle");
        assert!(!FenceLease::settles(Some(&open(4, 4)), &added, through), "an instance added after g is not settled by g");
        assert!(!FenceLease::settles(Some(&open(5, 5)), &added, through));
        assert!(!FenceLease::settles(Some(&FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Opening { sent_through: Lsn(0) } }), &added, through));
        assert!(FenceLease::settles(Some(&FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Ended { last: Lsn(4) } }), &added, through));
        assert!(!FenceLease::settles(Some(&FenceLease { epoch: 1, seq: 1, state: FenceLeaseState::Ended { last: Lsn(5) } }), &added, through));
    }

    #[tokio::test]
    async fn a_hold_whose_timer_fired_before_it_opened_opens_no_fence() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        let version = SlotRecord::current(&store, family).await.unwrap().version;
        let stalled = ForkFence::hold(family, family, [2; 32], attempt, BTreeSet::new()).timed_over(version);
        ForkFence::overtake(&store, family).await.unwrap();
        assert_eq!(stalled.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Overtaken);
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert!(slot.instances.is_empty());
        assert_eq!(slot.gating_gen, 0, "a firing that finds nothing gates nobody");
        let again = ForkFence::hold(family, family, [2; 32], attempt, BTreeSet::new()).timed_over(slot.version);
        assert!(matches!(again.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Opened(_)));
        assert!(matches!(again.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Opened(_)), "its own fence stands");
    }

    /// Unrun. The writer stalls before it reads the slot, and wakes after the last settlement. A slot that was merely empty would let
    /// it in at whatever version it reads. Another database of the family is not concerned.
    #[tokio::test]
    async fn an_ended_database_places_nothing_after_its_settlement() {
        let store = crate::memory::units();
        let (ended, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        let hold = |issuer, version| ForkFence::hold(ended, issuer, [2; 32], attempt, BTreeSet::new()).timed_over(version);
        UnconfirmedHolds::open(&store, ended, false).await.unwrap();
        ForkFence::release_ended(&store, ended, ended).await.unwrap();
        let settled = SlotRecord::current(&store, ended).await.unwrap();
        assert!(settled.instances.is_empty());
        let refused = hold(ended, settled.version).open_hold(&store, Vec::new(), None, None, || 0).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FENCE_ISSUER_ENDED);
        let refused = ForkFence::take_restore_party(&store, ended, ended, || 0).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FENCE_ISSUER_ENDED);
        let refused = ForkFence::publication(ended, ended, 7).open_publication(&store, Vec::new()).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FENCE_ISSUER_ENDED);
        ForkFence::release_ended(&store, ended, ended).await.unwrap();
        assert_eq!(SlotRecord::current(&store, ended).await.unwrap(), settled, "a second settlement has nothing to write");
        assert!(matches!(
            hold(other, settled.version).open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Opened(_),
        ));
    }

    #[tokio::test]
    async fn the_slot_generation_moves_only_when_its_instance_set_changes() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        let hold = ForkFence::hold(family, family, [2; 32], attempt, [(b"hold".to_vec(), [[7; 32]].into())].into());
        let HoldOpen::Opened(held) = hold.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("opened") };
        assert_eq!(held.added_at, 1);
        let mut publication = ForkFence::publication(family, family, 9);
        let published = publication.open_publication(&store, Vec::new()).await.unwrap();
        assert_eq!(published.added_at, 2, "a publication is added beside a standing hold (H.18)");
        let other = ForkFence::hold(family, Uuid::from_u128(2), [3; 32], attempt, BTreeSet::new());
        assert_eq!(other.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Busy { issuer: family, foreign: true });
        let queued = SlotRecord::current(&store, family).await.unwrap();
        assert_eq!((queued.fence_queue.len(), queued.gating_gen), (1, 2), "a foreign waiter is queued once, with no gating change (H.19 U6)");
        assert!(hold.advance(&store, |phase| *phase == FencePhase::Arming, FencePhase::Capturing).await.unwrap());
        hold.seal_capture(&store).await.unwrap();
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert_eq!((slot.gating_gen, slot.version), (2, 5), "phase moves change the version, never the generation (H.19 G1)");
        let mut resumed = ForkFence::publication(family, family, 9);
        assert_eq!(resumed.open_publication(&store, Vec::new()).await.unwrap().identity, published.identity);
        ForkFence::release_published(&store, family, family, 9).await.unwrap();
        hold.close(&store).await.unwrap();
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert!(slot.instances.is_empty());
        assert_eq!(slot.gating_gen, 4, "the record stays, and its generation only grows (H.19.0)");
        let reopened = ForkFence::hold(family, family, [2; 32], attempt, BTreeSet::new());
        assert_eq!(reopened.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Busy { issuer: Uuid::from_u128(2), foreign: true },
            "the queue's head goes first (H.19 U6)");
        let HoldOpen::Opened(first) = other.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("the head opens") };
        assert_eq!(first.added_at, 5);
    }

    /// §2.10-H.19 G10, U13: an issuer's restore takes `HOLD(lineage)` in the hold queue. It waits behind a standing hold, then
    /// heads the queue, so no hold of the family is created while it runs; its waiter is never dropped by age, and its release
    /// admits the next hold.
    #[tokio::test]
    async fn an_issuer_restore_takes_the_hold_party_in_the_queue() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let attempt = FreezeAttempt { coordinator: 1, epoch: 1, h: 0 };
        let hold = ForkFence::hold(family, family, [2; 32], attempt, [(b"hold".to_vec(), [[7; 32]].into())].into());
        let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), Some((1, 1)), Some((1, 1)), || 0).await.unwrap() else { panic!() };
        assert_eq!(ForkFence::take_restore_party(&store, family, family, || 0).await.unwrap(), RestoreParty::Busy { issuer: family },
            "an issuer restore requested during a hold turn waits in the FIFO");
        hold.close_ungranted(&store).await.unwrap();
        assert_eq!(ForkFence::take_restore_party(&store, family, family, || 0).await.unwrap(), RestoreParty::Taken);
        let next = ForkFence::hold(family, family, [3; 32], attempt, BTreeSet::new());
        assert_eq!(next.open_hold(&store, Vec::new(), Some((1, 1)), Some((1, 2)), || 0).await.unwrap(),
            HoldOpen::Busy { issuer: family, foreign: false }, "no hold snapshots while the restore runs");
        assert_eq!(
            next.open_hold(&store, Vec::new(), Some((1, 1)), Some((1, 2)), || i64::MAX).await.unwrap(),
            HoldOpen::Busy { issuer: family, foreign: false },
        );
        ForkFence::release_restore_party(&store, family, family).await.unwrap();
        let HoldOpen::Opened(_) = next.open_hold(&store, Vec::new(), Some((1, 1)), Some((1, 2)), || 0).await.unwrap() else {
            panic!("the queued hold opens once the restore released")
        };
    }

    #[tokio::test]
    async fn either_writer_can_expire_an_abandoned_ordinary_head() {
        let store = crate::memory::units();
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        for placed in [false, true] {
            let family = Uuid::from_u128(if placed { 1 } else { 2 });
            let abandoned_issuer = Uuid::from_u128(3);
            let coordinator = placed.then_some((1, 1));
            let ticket = placed.then_some((1, 1));
            let hold = ForkFence::hold(family, family, [1; 32], attempt, BTreeSet::new());
            let abandoned = ForkFence::hold(family, abandoned_issuer, [2; 32], attempt, BTreeSet::new());
            let next = ForkFence::hold(family, Uuid::from_u128(4), [3; 32], attempt, BTreeSet::new());
            assert!(matches!(
                hold.open_hold(&store, Vec::new(), coordinator, ticket, || 0).await.unwrap(),
                HoldOpen::Opened(_),
            ));
            assert_eq!(
                abandoned.open_hold(&store, Vec::new(), coordinator, ticket, || 1).await.unwrap(),
                HoldOpen::Busy { issuer: family, foreign: true },
            );
            assert_eq!(
                next.open_hold(&store, Vec::new(), coordinator, ticket, || 1).await.unwrap(),
                HoldOpen::Busy { issuer: family, foreign: true },
            );
            hold.close_ungranted(&store).await.unwrap();
            for now in [2, FENCE_HEAD_GRACE_MICROS + 1] {
                assert_eq!(
                    next.open_hold(&store, Vec::new(), coordinator, ticket, || now).await.unwrap(),
                    HoldOpen::Busy { issuer: abandoned_issuer, foreign: true },
                );
            }
            assert!(matches!(
                next.open_hold(&store, Vec::new(), coordinator, ticket, || FENCE_HEAD_GRACE_MICROS + 2).await.unwrap(),
                HoldOpen::Opened(_),
            ));
            let slot = SlotRecord::current(&store, family).await.unwrap();
            assert!(slot.fence_queue.is_empty());
            assert_eq!(slot.gating_gen, 3);
        }
    }

    /// §2.10-H.2.2, H.2.3, H.15.4, H.19 G4: a hold follows its ticket, binds to `v` by one CAS of its own identity, survives
    /// a non-grant close once granted, and becomes a fresh publication of `v`'s mark in one CAS.
    #[tokio::test]
    async fn a_hold_is_bound_to_its_decision_and_replaced_by_its_publication() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let attempt = FreezeAttempt { coordinator: 1, epoch: 1, h: 0 };
        let hold = ForkFence::hold(family, family, [2; 32], attempt, [(b"hold".to_vec(), [[7; 32]].into())].into());
        let HoldOpen::Opened(_) = hold.open_hold(&store, Vec::new(), Some((1, 1)), Some((1, 1)), || 0).await.unwrap() else { panic!() };
        assert!(hold.follow_ticket(&store, (2, 7)).await.unwrap(), "a home failover's new ticket is recorded (H.15.4)");
        assert_eq!(hold.grant(&store, Version(9)).await.unwrap_err().code, fenced().code, "only a Captured instance is granted");
        hold.seal_capture(&store).await.unwrap();
        let superseded = ForkFence::hold(family, family, [2; 32], attempt, [(b"hold".to_vec(), [[7; 32]].into())].into());
        let HoldOpen::Opened(_) = superseded.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("same request supersedes") };
        assert_eq!(hold.grant(&store, Version(9)).await.unwrap_err().code, fenced().code, "the superseded attempt's CAS fails (H.2.3)");
        superseded.seal_capture(&store).await.unwrap();
        superseded.grant(&store, Version(9)).await.unwrap();
        superseded.close_ungranted(&store).await.unwrap();
        assert!(!superseded.follow_ticket(&store, (2, 8)).await.unwrap());
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert_eq!(slot.instance(&superseded.identity().unwrap()).unwrap().phase, FencePhase::Granted { v: Version(9) },
            "a non-grant close never removes Granted{{v}} (HC2)");
        let retry = ForkFence::hold(family, family, [2; 32], attempt, BTreeSet::new());
        assert_eq!(retry.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Wait { v: Version(9) });
        let before = slot.gating_gen;
        assert!(superseded.publish_hold(&store, |phase| *phase == FencePhase::Granted { v: Version(9) }, 9).await.unwrap());
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert_eq!(slot.instances.len(), 1);
        let publishing = &slot.instances[0];
        assert_eq!((publishing.phase, publishing.held.clone(), publishing.added_at), (FencePhase::Publishing { mark: 9 }, HeldUnits::AllFor([[7; 32]].into()), before + 1),
            "one CAS replaces the hold by a fresh Publishing instance gating every unit, with the units of the hold (H.19 G4, U5)");
        assert_ne!(publishing.identity, superseded.identity().unwrap());
        assert!(superseded.publish_hold(&store, |_| true, 9).await.unwrap(), "the loser of the replace finds its request publishing");
        assert_eq!(retry.open_hold(&store, Vec::new(), None, None, || 0).await.unwrap(), HoldOpen::Wait { v: Version(9) });
    }

    #[test]
    fn instances_differ_by_nonce_even_for_one_request_and_attempt() {
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        let first = ForkFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], attempt, BTreeSet::new());
        let second = ForkFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], attempt, BTreeSet::new());
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
        let effects = runtime.effects();
        let entropy = effects.entropy().as_ref();
        let retry = first.clone();
        let identity = first.bind(entropy).unwrap();
        assert_eq!(identity, retry.bind(entropy).unwrap());
        assert_ne!(identity, second.bind(entropy).unwrap());
    }

    #[test]
    fn the_slot_rejects_an_earlier_fence_format() {
        let bytes = framed(3, b"{}");
        let error = unframed(&bytes, SLOT_FORMAT, rtdb_value::errors::FORMAT_UNSUPPORTED, "A family fence slot").unwrap_err();
        assert_eq!(error.code, rtdb_value::errors::FORMAT_UNSUPPORTED);
    }
}
