//! A fork family's one fence slot and each descendant stream's hold lease (§2.10-H, H.18, H.19.0).
//!
//! The slot holds every active legal-hold capture and mask publication of the family as a set of instances, changed
//! only by one CAS on the whole record. It is keyed by the family lineage, whatever member issues (H.17), and is never
//! deleted while the lineage exists, so its `gating_gen` is monotonic for the family's life (H.19.0).

use super::*;
use rtdb_format::log_record::shard::{FreezeAttempt, ShardId};
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::error::{BusyKind, Kind};

mod gate;
pub use gate::{Closes, GateCheck, GateTicket, HoldGate, HoldMarks, HOLD_LEASE, hold_poll};

const SLOT_FORMAT: u8 = 4;
const LEASE_FORMAT: u8 = 2;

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
pub enum FencePhase {
    Arming,
    Capturing,
    Captured,
    Granted { v: Version },
    Publishing { mark: u64 },
}

/// The units an instance gates: a hold's subject digests, or every unit while a mask publishes (H.16.1).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum HeldUnits {
    Units(BTreeSet<[u8; 32]>),
    All,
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
    pub coordinator: Option<(ShardId, u64)>,
    pub ticket: Option<(u64, u64)>,
}

impl FenceInstance {
    pub fn is_hold(&self) -> bool { !matches!(self.phase, FencePhase::Publishing { .. }) }
}

/// A hold create waiting behind another issuer's hold (H.19 U6).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldWaiter {
    pub issuer: Uuid,
    pub request_id: [u8; 32],
    pub enqueued_version: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotRecord {
    /// +1 on every change; with the store tag it guards the CAS.
    pub version: u64,
    /// +1 only when the set of instances changes (H.19.0).
    pub gating_gen: u64,
    pub instances: Vec<FenceInstance>,
    pub hold_queue: Vec<HoldWaiter>,
}

/// What one edit of the slot did.
pub enum SlotEdit<T> {
    /// Nothing changes, and nothing is written.
    Keep(T),
    /// The edited record is written by one CAS.
    Write(T),
}

impl SlotRecord {
    pub async fn read(store: &UnitStore, family: Uuid) -> Result<Option<(Self, Tag)>> {
        read_hold_record(store, &slot_key(family)?, SLOT_FORMAT, "A family fence slot").await
    }

    /// The slot as a reader sees it: an absent record has no instance and generation 0.
    pub async fn current(store: &UnitStore, family: Uuid) -> Result<Self> {
        Ok(Self::read(store, family).await?.map(|(slot, _)| slot).unwrap_or_default())
    }

    pub fn instance(&self, identity: &FenceIdentity) -> Option<&FenceInstance> {
        self.instances.iter().find(|instance| instance.identity == *identity)
    }

    /// Applies `edit` and writes the result by one CAS on the whole record, retrying on a lost race; answers the
    /// record as written or kept. `version` moves on every write; `gating_gen` moves only when an instance is added or
    /// removed, and each added instance records the generation its add produced. The record is never deleted.
    pub async fn update<T>(
        store: &UnitStore, family: Uuid, mut edit: impl FnMut(&mut Self) -> Result<SlotEdit<T>>,
    ) -> Result<(T, Self)> {
        let key = slot_key(family)?;
        loop {
            let read = read_hold_record::<Self>(store, &key, SLOT_FORMAT, "A family fence slot").await?;
            let (mut slot, tag) = match read {
                Some((slot, tag)) => (slot, Some(tag)),
                None => (Self::default(), None),
            };
            let before: BTreeSet<FenceIdentity> = slot.instances.iter().map(|instance| instance.identity).collect();
            let answer = match edit(&mut slot)? {
                SlotEdit::Keep(answer) => return Ok((answer, slot)),
                SlotEdit::Write(answer) => answer,
            };
            slot.version = slot.version.checked_add(1).ok_or_else(malformed)?;
            let after: BTreeSet<FenceIdentity> = slot.instances.iter().map(|instance| instance.identity).collect();
            if after != before {
                slot.gating_gen = slot.gating_gen.checked_add(1).ok_or_else(malformed)?;
                for instance in &mut slot.instances {
                    if !before.contains(&instance.identity) {
                        instance.added_at = slot.gating_gen;
                    }
                }
            }
            if write_hold_record(store, &key, tag.as_ref(), SLOT_FORMAT, &slot).await?.is_some() {
                return Ok((answer, slot));
            }
        }
    }
}

/// One stream's lease: one object per stream, replaced by CAS (H.1.2, H.8, H.19 G1).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldLease {
    pub epoch: u64,
    pub seq: u64,
    pub state: HoldLeaseState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum HoldLeaseState {
    /// Announced before the writer reads the slot; no gated append is sent while a lease is `Opening` (H.8).
    Opening { sent_through: Lsn },
    /// `fence_seen` is the slot's `gating_gen` as the writer read it, 0 with no record (H.19 G1).
    Open { fence_seen: u64, sent_through: Lsn },
    Ended { last: Lsn },
}

impl HoldLease {
    pub async fn read(store: &UnitStore, family: Uuid, stream: Uuid) -> Result<Option<(Self, Tag)>> {
        read_hold_record(store, &lease_key(family, stream)?, LEASE_FORMAT, "A stream hold lease").await
    }

    pub async fn write(&self, store: &UnitStore, family: Uuid, stream: Uuid, expected: Option<&Tag>) -> Result<Option<Tag>> {
        write_hold_record(store, &lease_key(family, stream)?, expected, LEASE_FORMAT, self).await
    }

    /// HG3′ (a)–(c) for `instance`, still present, at a fresh keeper cut `through` (H.19 G1). (d) is the caller's: it
    /// needs the stream's head.
    pub fn settles(lease: Option<&Self>, instance: &FenceInstance, through: logkeeper_contract::Lsn) -> bool {
        match lease.map(|lease| lease.state) {
            None => true,
            Some(HoldLeaseState::Opening { .. }) => false,
            Some(HoldLeaseState::Open { fence_seen, sent_through }) => fence_seen >= instance.added_at && through.0 >= sent_through.0,
            Some(HoldLeaseState::Ended { last }) => through.0 >= last.0,
        }
    }
}

fn slot_key(family: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/hold-fence", family.simple()))?.key().clone())
}

fn lease_key(family: Uuid, stream: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/hold-leases/{}", family.simple(), stream.simple()))?
        .key().clone())
}

async fn read_hold_record<T: serde::de::DeserializeOwned>(
    store: &UnitStore, key: &ObjectKey, format: u8, name: &str,
) -> Result<Option<(T, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None) };
    let body = unframed(&bytes, format, crate::errors::FORMAT_UNSUPPORTED, name)?;
    Ok(Some((serde_json::from_slice(body).map_err(|_| malformed())?, tag)))
}

async fn write_hold_record(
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

/// The eraser's handle on its own instance of the family slot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HoldFence {
    family: Uuid,
    identity: FenceIdentity,
    held: HeldUnits,
}

impl HoldFence {
    /// A legal-hold capture of `captures` (hold id, subject digests) by `issuer`, with a fresh instance nonce (H.12).
    pub fn hold(
        family: Uuid, issuer: Uuid, request_id: [u8; 32], attempt: FreezeAttempt,
        captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Self {
        let held = captures.into_iter().flat_map(|(_, units)| units).collect();
        Self { family, identity: fresh_identity(issuer, request_id, attempt), held: HeldUnits::Units(held) }
    }

    /// The publication of `issuer`'s masks through ledger position `mark`, gating every unit (H.16.1).
    pub fn publication(family: Uuid, issuer: Uuid, mark: u64) -> Self {
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 0, h: mark };
        Self { family, identity: fresh_identity(issuer, [0; 32], attempt), held: HeldUnits::All }
    }

    pub fn identity(&self) -> FenceIdentity { self.identity }

    pub fn family(&self) -> Uuid { self.family }

    pub fn held(&self) -> &HeldUnits { &self.held }

    /// Adds this hold instance in `Arming`, before any lease is read (H.8). Hold instances of one family stay mutually
    /// exclusive (H.18): another hold answers [`hold_busy`]. Publications never stand in the way.
    pub async fn open_hold(
        &self, store: &UnitStore, subtree: Vec<Uuid>, coordinator: Option<(ShardId, u64)>, ticket: Option<(u64, u64)>,
    ) -> Result<FenceInstance> {
        let (_, slot) = SlotRecord::update(store, self.family, |slot| {
            if slot.instance(&self.identity).is_some() {
                return Ok(SlotEdit::Keep(()));
            }
            if slot.instances.iter().any(FenceInstance::is_hold) {
                return Err(hold_busy());
            }
            slot.instances.push(FenceInstance {
                identity: self.identity, added_at: 0, phase: FencePhase::Arming, held: self.held.clone(),
                subtree: subtree.clone(), coordinator, ticket,
            });
            Ok(SlotEdit::Write(()))
        }).await?;
        slot.instance(&self.identity).cloned().ok_or_else(fenced)
    }

    /// Adds this publication's instance beside whatever stands (H.18), or resumes the issuer's instance publishing the
    /// same mark, which a stopped publisher left (acc6f0928c's recovery, kept).
    pub async fn open_publication(&mut self, store: &UnitStore, subtree: Vec<Uuid>) -> Result<FenceInstance> {
        let FencePhase::Publishing { .. } = self.phase() else { return Err(malformed()) };
        let wanted = self.phase();
        let (identity, slot) = SlotRecord::update(store, self.family, |slot| {
            if let Some(standing) = slot.instances.iter()
                .find(|instance| instance.identity.issuer == self.identity.issuer && instance.phase == wanted)
            {
                return Ok(SlotEdit::Keep(standing.identity));
            }
            slot.instances.push(FenceInstance {
                identity: self.identity, added_at: 0, phase: wanted, held: HeldUnits::All,
                subtree: subtree.clone(), coordinator: None, ticket: None,
            });
            Ok(SlotEdit::Write(self.identity))
        }).await?;
        self.identity = identity;
        slot.instance(&identity).cloned().ok_or_else(fenced)
    }

    fn phase(&self) -> FencePhase {
        match self.held {
            HeldUnits::All => FencePhase::Publishing { mark: self.identity.attempt.h },
            HeldUnits::Units(_) => FencePhase::Arming,
        }
    }

    /// Moves this instance from a phase `from` admits to `to`, by CAS. `false` once the instance is gone or elsewhere.
    pub async fn advance(&self, store: &UnitStore, from: impl Fn(&FencePhase) -> bool, to: FencePhase) -> Result<bool> {
        let (moved, _) = SlotRecord::update(store, self.family, |slot| {
            let Some(instance) = slot.instances.iter_mut().find(|instance| instance.identity == self.identity) else {
                return Ok(SlotEdit::Keep(false));
            };
            if instance.phase == to {
                return Ok(SlotEdit::Keep(true));
            }
            if !from(&instance.phase) {
                return Ok(SlotEdit::Keep(false));
            }
            instance.phase = to;
            Ok(SlotEdit::Write(true))
        }).await?;
        Ok(moved)
    }

    /// Commits the capture boundary: the members found by the post-create scan are settled and captured (H.19 G7).
    pub async fn seal_capture(&self, store: &UnitStore) -> Result<()> {
        if self.advance(store, |phase| matches!(phase, FencePhase::Arming | FencePhase::Capturing), FencePhase::Captured).await? {
            return Ok(());
        }
        Err(fenced())
    }

    /// Removes exactly this instance (H.12, H.19.0); nothing if it is already gone.
    pub async fn close(&self, store: &UnitStore) -> Result<()> {
        SlotRecord::update(store, self.family, |slot| {
            let before = slot.instances.len();
            slot.instances.retain(|instance| instance.identity != self.identity);
            Ok(if slot.instances.len() == before { SlotEdit::Keep(()) } else { SlotEdit::Write(()) })
        }).await?;
        Ok(())
    }

    /// The hold instance an earlier writer of `issuer`, below writer epoch `epoch`, left: a successor's to settle once
    /// its keeper fence fixed that writer's terminal outcome.
    pub async fn previous_writer(store: &UnitStore, family: Uuid, issuer: Uuid, epoch: u64) -> Result<Option<Self>> {
        Self::left_by(store, family, issuer, |held| held < epoch).await
    }

    /// The hold instance a writer of `issuer` at or below writer epoch `epoch` left.
    pub async fn through_writer(store: &UnitStore, family: Uuid, issuer: Uuid, epoch: u64) -> Result<Option<Self>> {
        Self::left_by(store, family, issuer, |held| held <= epoch).await
    }

    async fn left_by(store: &UnitStore, family: Uuid, issuer: Uuid, epoch: impl Fn(u64) -> bool) -> Result<Option<Self>> {
        Ok(SlotRecord::current(store, family).await?.instances.into_iter()
            .find(|instance| instance.is_hold() && instance.identity.issuer == issuer && epoch(instance.identity.attempt.epoch))
            .map(|instance| Self { family, identity: instance.identity, held: instance.held }))
    }

    /// Removes `issuer`'s publications whose marks at or below `through` already landed: recovery's release of a
    /// publisher that stopped after its mark and before its removal (H.16, HG6).
    pub async fn release_published(store: &UnitStore, family: Uuid, issuer: Uuid, through: u64) -> Result<()> {
        SlotRecord::update(store, family, |slot| {
            let before = slot.instances.len();
            slot.instances.retain(|instance| !(instance.identity.issuer == issuer
                && matches!(instance.phase, FencePhase::Publishing { mark } if mark <= through)));
            Ok(if slot.instances.len() == before { SlotEdit::Keep(()) } else { SlotEdit::Write(()) })
        }).await?;
        Ok(())
    }
}

fn fresh_identity(issuer: Uuid, request_id: [u8; 32], attempt: FreezeAttempt) -> FenceIdentity {
    FenceIdentity { issuer, request_id, attempt, instance: *Uuid::new_v4().as_bytes() }
}

pub fn fenced() -> Anomaly {
    Anomaly::from_code(
        Kind::Busy(BusyKind::ErasureFenced).code(),
        "A family legal-hold fence blocks the operation",
    )
}

/// Another hold instance of the family stands: an internal retry in the erase's turn (H.2.2, H.18).
pub fn hold_busy() -> Anomaly {
    Anomaly::from_code(
        Kind::Busy(BusyKind::ErasureFenced).code(),
        "Another legal hold of the family is capturing",
    )
}

/// Only `issuer`'s scoped erase under this request and Home tenure may use its captured hold instance.
pub async fn require_erase_turn(store: &UnitStore, issuer: Uuid, id: [u8; 32], epoch: u64) -> Result<()> {
    let family = crate::crypt::lineage_secrets::lineage_of(store, issuer).await?;
    let slot = SlotRecord::current(store, family).await?;
    if slot.instances.iter().any(|instance| {
        instance.identity.issuer == issuer && instance.identity.request_id == id
            && instance.identity.attempt.epoch == epoch && instance.phase == FencePhase::Captured
    }) {
        return Ok(());
    }
    Err(fenced())
}

/// The writes a gated frame can expose or mask.
#[derive(Default)]
pub struct HoldWrites {
    pub units: BTreeSet<[u8; 32]>,
    pub masked: BTreeSet<[u8; 32]>,
    pub touches_all: bool,
}

/// The unit-store gate consumes these classes without knowing transaction types.
pub enum GatedFrame {
    Transaction(HoldWrites),
    Commit(HoldWrites),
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
    pub fn is_open(&self) -> bool { !self.all && self.units.is_empty() }

    fn meets(&self, writes: &HoldWrites) -> bool {
        self.all || writes.touches_all || !writes.units.is_disjoint(&self.units) || !writes.masked.is_disjoint(&self.units)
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

    pub fn is_exempt(&self) -> bool { self.frames.is_empty() }

    pub fn units(&self) -> BTreeSet<[u8; 32]> {
        self.frames.iter().filter_map(|(_, frame)| frame.written_units()).flatten().copied().collect()
    }

    /// HG2: a committing decision meeting the gating answers `hold-gated`; a transaction or restore `ErasureFenced`.
    fn check_gating(&self, gating: &Gating) -> Result<()> {
        if gating.is_open() {
            return Ok(());
        }
        if self.frames.iter().any(|(_, frame)| matches!(frame, GatedFrame::Commit(writes) if gating.meets(writes))) {
            return Err(hold_gated());
        }
        for (_, frame) in &self.frames {
            match frame {
                GatedFrame::Transaction(writes) if gating.meets(writes) => return Err(fenced()),
                GatedFrame::Restore => return Err(fenced()),
                GatedFrame::Commit(_) | GatedFrame::Transaction(_) => (),
            }
        }
        Ok(())
    }
}

fn hold_gated() -> Anomaly {
    Anomaly::from_code(crate::errors::HOLD_GATED,
        "A family legal-hold fence blocks the transaction's commit")
}

/// Deletes a disposed stream's lease alongside its other lineage records.
pub async fn delete_lease(store: &UnitStore, family: Uuid, stream: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, &lease_key(family, stream)?).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instance(added_at: u64) -> FenceInstance {
        let fence = HoldFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], FreezeAttempt { coordinator: ShardId::HOME, epoch: 1, h: 0 }, BTreeSet::new());
        FenceInstance {
            identity: fence.identity(), added_at, phase: FencePhase::Arming, held: HeldUnits::Units(BTreeSet::new()),
            subtree: Vec::new(), coordinator: None, ticket: None,
        }
    }

    #[test]
    fn hold_gate_refuses_only_matching_writes_and_all_unit_operations() {
        let held = [7; 32];
        let other = [8; 32];
        let gating = Gating { all: false, units: [held].into() };
        let writes = |unit| HoldWrites { units: [unit].into(), ..Default::default() };
        let check = |frame, gating: &Gating| GatedFrames { frames: vec![(0, frame)] }.check_gating(gating);
        assert!(check(GatedFrame::Transaction(writes(other)), &gating).is_ok());
        assert!(check(GatedFrame::Commit(writes(other)), &gating).is_ok());
        assert_eq!(check(GatedFrame::Transaction(writes(held)), &gating).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Commit(writes(held)), &gating).unwrap_err().code, crate::errors::HOLD_GATED);
        assert_eq!(check(GatedFrame::Restore, &gating).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Transaction(HoldWrites { touches_all: true, ..Default::default() }), &gating).unwrap_err().code, fenced().code);
        let publishing = Gating { all: true, units: BTreeSet::new() };
        assert_eq!(check(GatedFrame::Transaction(writes(other)), &publishing).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Commit(writes(other)), &publishing).unwrap_err().code, crate::errors::HOLD_GATED);
        assert!(check(GatedFrame::Restore, &Gating::default()).is_ok());
    }

    #[test]
    fn hold_lease_round_trips_the_opening_boundary_and_generation() {
        for state in [
            HoldLeaseState::Opening { sent_through: Lsn(13) },
            HoldLeaseState::Open { fence_seen: 9, sent_through: Lsn(17) },
            HoldLeaseState::Ended { last: Lsn(19) },
        ] {
            let lease = HoldLease { epoch: 4, seq: 3, state };
            let encoded = serde_json::to_vec(&lease).unwrap();
            assert_eq!(serde_json::from_slice::<HoldLease>(&encoded).unwrap(), lease);
        }
    }

    #[test]
    fn a_lease_settles_an_instance_it_saw_at_or_after_the_add() {
        let added = instance(5);
        let through = logkeeper_contract::Lsn(4);
        let open = |fence_seen, sent_through| HoldLease { epoch: 1, seq: 1, state: HoldLeaseState::Open { fence_seen, sent_through: Lsn(sent_through) } };
        assert!(HoldLease::settles(None, &added, through));
        assert!(HoldLease::settles(Some(&open(5, 4)), &added, through));
        assert!(HoldLease::settles(Some(&open(8, 4)), &added, through), "slot churn after the add never resets a settle");
        assert!(!HoldLease::settles(Some(&open(4, 4)), &added, through), "an instance added after g is not settled by g");
        assert!(!HoldLease::settles(Some(&open(5, 5)), &added, through));
        assert!(!HoldLease::settles(Some(&HoldLease { epoch: 1, seq: 1, state: HoldLeaseState::Opening { sent_through: Lsn(0) } }), &added, through));
        assert!(HoldLease::settles(Some(&HoldLease { epoch: 1, seq: 1, state: HoldLeaseState::Ended { last: Lsn(4) } }), &added, through));
        assert!(!HoldLease::settles(Some(&HoldLease { epoch: 1, seq: 1, state: HoldLeaseState::Ended { last: Lsn(5) } }), &added, through));
    }

    #[tokio::test]
    async fn the_slot_generation_moves_only_when_its_instance_set_changes() {
        let store = crate::memory::units();
        let family = Uuid::from_u128(1);
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 1, h: 0 };
        let hold = HoldFence::hold(family, family, [2; 32], attempt, [(b"hold".to_vec(), [[7; 32]].into())].into());
        let held = hold.open_hold(&store, Vec::new(), None, None).await.unwrap();
        assert_eq!(held.added_at, 1);
        let mut publication = HoldFence::publication(family, family, 9);
        let published = publication.open_publication(&store, Vec::new()).await.unwrap();
        assert_eq!(published.added_at, 2, "a publication is added beside a standing hold (H.18)");
        let other = HoldFence::hold(family, Uuid::from_u128(2), [3; 32], attempt, BTreeSet::new());
        assert_eq!(other.open_hold(&store, Vec::new(), None, None).await.unwrap_err().code, hold_busy().code);
        assert!(hold.advance(&store, |phase| *phase == FencePhase::Arming, FencePhase::Capturing).await.unwrap());
        hold.seal_capture(&store).await.unwrap();
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert_eq!((slot.gating_gen, slot.version), (2, 4), "phase moves change the version, never the generation (H.19 G1)");
        let mut resumed = HoldFence::publication(family, family, 9);
        assert_eq!(resumed.open_publication(&store, Vec::new()).await.unwrap().identity, published.identity);
        HoldFence::release_published(&store, family, family, 9).await.unwrap();
        hold.close(&store).await.unwrap();
        let slot = SlotRecord::current(&store, family).await.unwrap();
        assert!(slot.instances.is_empty());
        assert_eq!(slot.gating_gen, 4, "the record stays, and its generation only grows (H.19.0)");
        let reopened = HoldFence::hold(family, family, [2; 32], attempt, BTreeSet::new());
        assert_eq!(reopened.open_hold(&store, Vec::new(), None, None).await.unwrap().added_at, 5);
    }

    #[test]
    fn instances_differ_by_nonce_even_for_one_request_and_attempt() {
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 1, h: 0 };
        let first = HoldFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], attempt, BTreeSet::new());
        let second = HoldFence::hold(Uuid::nil(), Uuid::nil(), [2; 32], attempt, BTreeSet::new());
        assert_ne!(first.identity(), second.identity());
    }

    #[test]
    fn the_slot_rejects_an_earlier_fence_format() {
        let bytes = framed(3, b"{}");
        let error = unframed(&bytes, SLOT_FORMAT, crate::errors::FORMAT_UNSUPPORTED, "A family fence slot").unwrap_err();
        assert_eq!(error.code, crate::errors::FORMAT_UNSUPPORTED);
    }
}
