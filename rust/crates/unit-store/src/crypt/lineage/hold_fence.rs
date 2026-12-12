//! A family root's open legal-hold fence. It contains selectors, never row images.

use super::*;
use rtdb_format::log_record::shard::{FreezeAttempt, ShardId};
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::error::{BusyKind, Kind};
use std::sync::Arc;

const FORMAT: u8 = 1;
const FENCE_FORMAT: u8 = 2;
const LEASE_FORMAT: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FenceIdentity {
    pub request_id: [u8; 32],
    pub attempt: FreezeAttempt,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record2 {
    pub fence: HoldFence,
    pub identity: FenceIdentity,
    pub coordinator: (ShardId, u64),
    pub ticket: (u64, u64),
    pub phase: FencePhase,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FencePhase {
    Arming,
    Capturing { births: BTreeSet<Uuid> },
    Captured { members: BTreeSet<Uuid> },
    Granted { v: Version },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldLease {
    pub epoch: u64,
    pub seq: u64,
    pub state: HoldLeaseState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum HoldLeaseState {
    Opening { sent_through: Lsn },
    Open { fence_seen: Option<FenceIdentity>, sent_through: Lsn },
    Ended { last: Lsn },
}

impl Record2 {
    pub async fn read(store: &UnitStore, root: Uuid) -> Result<Option<(Self, Tag)>> {
        read_hold_record(store, &key(root)?, FENCE_FORMAT, "A family hold fence").await
    }

    pub async fn write(&self, store: &UnitStore, root: Uuid, expected: Option<&Tag>) -> Result<Option<Tag>> {
        write_hold_record(store, &key(root)?, expected, FENCE_FORMAT, self).await
    }
}

impl HoldLease {
    pub async fn read(store: &UnitStore, root: Uuid, stream: Uuid) -> Result<Option<(Self, Tag)>> {
        read_hold_record(store, &lease_key(root, stream)?, LEASE_FORMAT, "A stream hold lease").await
    }

    pub async fn write(&self, store: &UnitStore, root: Uuid, stream: Uuid, expected: Option<&Tag>) -> Result<Option<Tag>> {
        write_hold_record(store, &lease_key(root, stream)?, expected, LEASE_FORMAT, self).await
    }
}

fn lease_key(root: Uuid, stream: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/hold-leases/{}", root.simple(), stream.simple()))?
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldFence {
    id: [u8; 32],
    writer_epoch: u64,
    captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    fence: HoldFence,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
enum Phase {
    Capturing { births: BTreeSet<Uuid> },
    Captured { members: BTreeSet<Uuid> },
}

impl HoldFence {
    pub fn new(
        id: [u8; 32],
        writer_epoch: u64,
        captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Self {
        Self {
            id,
            writer_epoch,
            captures,
        }
    }

    /// The successor may settle once its keeper fence fixes the old writer's terminal outcome.
    pub async fn previous_writer(
        store: &UnitStore,
        root: Uuid,
        epoch: u64,
    ) -> Result<Option<Self>> {
        let Some(previous) = epoch.checked_sub(1) else {
            return Ok(None);
        };
        Self::through_writer(store, root, previous).await
    }

    pub async fn through_writer(store: &UnitStore, root: Uuid, epoch: u64) -> Result<Option<Self>> {
        Ok(read(store, &key(root)?)
            .await?
            .map(|(record, _)| record.fence)
            .filter(|fence| fence.writer_epoch <= epoch))
    }

    /// Commits the fence before any member cut is read. An identical request can resume it.
    pub async fn open(&self, store: &UnitStore, root: Uuid) -> Result<()> {
        let key = key(root)?;
        let record = Record {
            fence: self.clone(),
            phase: Phase::Capturing {
                births: BTreeSet::new(),
            },
        };
        match store.create(&key, encode(&record)?).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => match read(store, &key).await? {
                Some((held, _)) if held.fence == *self => Ok(()),
                _ => Err(fenced()),
            },
        }
    }

    /// Commits the capture boundary. Every birth admitted while it was open must be in the protected cut.
    pub async fn seal_capture(
        &self,
        store: &UnitStore,
        root: Uuid,
        members: &BTreeSet<Uuid>,
    ) -> Result<()> {
        let key = key(root)?;
        loop {
            let Some((mut held, tag)) = read(store, &key).await? else {
                return Err(fenced());
            };
            if held.fence != *self {
                return Err(fenced());
            }
            match &held.phase {
                Phase::Captured { members: captured } => {
                    return if captured.is_subset(members) {
                        Ok(())
                    } else {
                        Err(fenced())
                    };
                }
                Phase::Capturing { births } if !births.is_subset(members) => return Err(fenced()),
                Phase::Capturing { .. } => {
                    held.phase = Phase::Captured {
                        members: members.clone(),
                    }
                }
            }
            if matches!(
                store.replace(&key, &tag, encode(&held)?).await?,
                ReplaceOutcome::Replaced(_)
            ) {
                return Ok(());
            }
        }
    }

    /// Removes only this request's fence, after the mask publication or a definite refusal.
    pub async fn close(&self, store: &UnitStore, root: Uuid) -> Result<()> {
        let key = key(root)?;
        loop {
            let Some((held, tag)) = read(store, &key).await? else {
                return Ok(());
            };
            if held.fence != *self {
                return Err(fenced());
            }
            if store.delete_tagged(&key, &tag).await? {
                return Ok(());
            }
        }
    }
}

fn key(root: Uuid) -> Result<ObjectKey> {
    Ok(
        Passthrough::register_entry(Register::Lineage, &format!("{}/hold-fence", root.simple()))?
            .key()
            .clone(),
    )
}

fn encode(record: &Record) -> Result<Bytes> {
    Ok(framed(
        FORMAT,
        &serde_json::to_vec(record).map_err(|_| malformed())?,
    ))
}

async fn read(store: &UnitStore, key: &ObjectKey) -> Result<Option<(Record, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else {
        return Ok(None);
    };
    let body = unframed(
        &bytes,
        FORMAT,
        crate::errors::LINEAGE_MANIFEST_FORMAT,
        "A family hold fence",
    )?;
    let fence = serde_json::from_slice(body).map_err(|_| malformed())?;
    Ok(Some((fence, tag)))
}

/// Registers a birth's capture obligation after its family link is visible and before publishing its head.
pub async fn admit_birth(store: &UnitStore, root: Uuid, child: Uuid) -> Result<()> {
    let key = key(root)?;
    loop {
        let Some((mut held, tag)) = read(store, &key).await? else {
            return Ok(());
        };
        match &mut held.phase {
            Phase::Captured { members } => {
                return if members.contains(&child) {
                    Ok(())
                } else {
                    Err(fenced())
                };
            }
            Phase::Capturing { births } => {
                if !births.insert(child) {
                    return Ok(());
                }
            }
        }
        if matches!(
            store.replace(&key, &tag, encode(&held)?).await?,
            ReplaceOutcome::Replaced(_)
        ) {
            return Ok(());
        }
    }
}

pub fn fenced() -> Anomaly {
    Anomaly::from_code(
        Kind::Busy(BusyKind::ErasureFenced).code(),
        "A family legal-hold fence blocks the operation",
    )
}

pub async fn require_unfenced(store: &UnitStore, root: Uuid) -> Result<()> {
    if read(store, &key(root)?).await?.is_some() {
        return Err(fenced());
    }
    Ok(())
}

/// Only the root's scoped erase under this request and Home tenure may use the fence.
pub async fn require_erase_turn(
    store: &UnitStore,
    database: Uuid,
    id: [u8; 32],
    epoch: u64,
) -> Result<()> {
    let Some((record, _)) = read(store, &key(database)?).await? else {
        return Err(fenced());
    };
    if record.fence.id != id
        || record.fence.writer_epoch != epoch
        || !matches!(record.phase, Phase::Captured { .. })
    {
        return Err(fenced());
    }
    Ok(())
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

/// Classifies a group before its first append or claim.
#[derive(Default)]
pub struct HoldGate {
    frames: Vec<(usize, GatedFrame)>,
}

impl HoldWrites {
    fn touches(&self, held: &BTreeSet<[u8; 32]>) -> bool {
        self.touches_all || !self.units.is_disjoint(held) || !self.masked.is_disjoint(held)
    }
}

impl HoldGate {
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

    pub fn has_units(&self) -> bool {
        self.frames.iter().filter_map(|(_, frame)| frame.written_units()).any(|units| !units.is_empty())
    }

    pub fn units(&self) -> BTreeSet<[u8; 32]> { self.units_where(|_| true) }

    pub fn units_where(&self, mut include: impl FnMut(usize) -> bool) -> BTreeSet<[u8; 32]> {
        self.frames.iter().filter(|(index, _)| include(*index))
            .filter_map(|(_, frame)| frame.written_units()).flatten().copied().collect()
    }

    fn check_fence(&self, fence: &HoldFence) -> Result<()> {
        let held: BTreeSet<_> = fence.captures.iter().flat_map(|(_, units)| units.iter().copied()).collect();
        if self.frames.iter().any(|(_, frame)| matches!(frame, GatedFrame::Commit(writes) if writes.touches(&held))) {
            return Err(hold_gated());
        }
        for (_, frame) in &self.frames {
            match frame {
                GatedFrame::Transaction(writes) if writes.touches(&held) => return Err(fenced()),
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

/// Passive admission of a physical log belonging to a descendant. The claim is published
/// before reading the fence so any batch that can still land is discoverable by the eraser.
#[derive(Clone)]
pub struct AppendGate {
    store: Arc<UnitStore>,
    root: Uuid,
    stream: Uuid,
}

pub struct AppendClaim {
    store: Arc<UnitStore>,
    key: ObjectKey,
    tag: Tag,
}

impl AppendClaim {
    /// Only call after a definitive result. Unknown appends leave evidence for recovery.
    pub async fn settle(self) {
        let _ = self.store.delete_tagged(&self.key, &self.tag).await;
    }
}

impl AppendGate {
    pub fn descendant(
        store: Arc<UnitStore>,
        root: Uuid,
        member: Uuid,
        stream: Uuid,
    ) -> Option<Self> {
        (member != root).then_some(Self {
            store,
            root,
            stream,
        })
    }

    pub fn root(&self) -> Uuid {
        self.root
    }

    pub fn store(&self) -> &Arc<UnitStore> {
        &self.store
    }

    pub async fn admit(&self, epoch: u64, first: u64, last: u64, gated: &HoldGate) -> Result<Option<AppendClaim>> {
        if gated.is_exempt() { return Ok(None); }
        let name = format!(
            "{}/hold-appends/{epoch:016x}-{first:016x}-{last:016x}-{}",
            self.stream.simple(),
            Uuid::new_v4().simple()
        );
        let claim_key = Passthrough::register_entry(Register::Lineage, &name)?
            .key()
            .clone();
        let CreateOutcome::Created(tag) = self.store.create(&claim_key, framed(FORMAT, &[])).await?
        else {
            return Err(fenced());
        };
        let claim = AppendClaim {
            store: Arc::clone(&self.store),
            key: claim_key,
            tag,
        };
        let verdict = read(&self.store, &key(self.root)?).await.and_then(|record| {
            if let Some((record, _)) = record { gated.check_fence(&record.fence)?; }
            Ok(())
        });
        if let Err(error) = verdict {
            claim.settle().await;
            return Err(error);
        }
        Ok(Some(claim))
    }
}

/// Read before sampling the physical log. A later registration must see the open fence.
pub async fn append_claims(store: &UnitStore, stream: Uuid) -> Result<Vec<(u64, u64)>> {
    let prefix = format!(
        "{}/{}/hold-appends",
        Register::Lineage.root(),
        stream.simple()
    );
    let directory = ObjectKey::new(prefix)?;
    let mut after = None;
    let mut claims = Vec::new();
    loop {
        let page = store
            .list_page(&directory, after.as_ref(), CHILD_PAGE_SIZE)
            .await?;
        for object in &page {
            let name = object
                .key
                .as_str()
                .rsplit('/')
                .next()
                .ok_or_else(malformed)?;
            let mut fields = name.split('-');
            let (Some(epoch), Some(first), Some(last), Some(nonce), None) = (
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
            ) else {
                return Err(malformed());
            };
            let number = |field: &str| u64::from_str_radix(field, 16).map_err(|_| malformed());
            let (epoch, first, last) = (number(epoch)?, number(first)?, number(last)?);
            if first == 0 || last < first || Uuid::try_parse(nonce).is_err() {
                return Err(malformed());
            }
            claims.push((epoch, last));
        }
        if page.len() < CHILD_PAGE_SIZE {
            return Ok(claims);
        }
        after = page.into_iter().last().map(|object| object.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hold_gate_refuses_only_matching_writes_and_all_unit_operations() {
        let held = [7; 32];
        let other = [8; 32];
        let fence = HoldFence::new([2; 32], 1, [(b"hold".to_vec(), [held].into())].into());
        let writes = |unit| HoldWrites { units: [unit].into(), ..Default::default() };
        let check = |frame| HoldGate { frames: vec![(0, frame)] }.check_fence(&fence);
        assert!(check(GatedFrame::Transaction(writes(other))).is_ok());
        assert!(check(GatedFrame::Commit(writes(other))).is_ok());
        assert_eq!(check(GatedFrame::Transaction(writes(held))).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Commit(writes(held))).unwrap_err().code, crate::errors::HOLD_GATED);
        assert_eq!(check(GatedFrame::Restore).unwrap_err().code, fenced().code);
        assert_eq!(check(GatedFrame::Transaction(HoldWrites { touches_all: true, ..Default::default() })).unwrap_err().code, fenced().code);
    }

    #[test]
    fn hold_lease_round_trips_the_opening_boundary_and_fence_identity() {
        let identity = FenceIdentity {
            request_id: [7; 32],
            attempt: FreezeAttempt { coordinator: ShardId(2), epoch: 5, h: 12 },
        };
        for state in [
            HoldLeaseState::Opening { sent_through: Lsn(13) },
            HoldLeaseState::Open { fence_seen: Some(identity), sent_through: Lsn(17) },
            HoldLeaseState::Ended { last: Lsn(19) },
        ] {
            let lease = HoldLease { epoch: 4, seq: 3, state };
            let encoded = serde_json::to_vec(&lease).unwrap();
            assert_eq!(serde_json::from_slice::<HoldLease>(&encoded).unwrap(), lease);
        }
    }

    #[test]
    fn format_two_fence_rejects_the_legacy_record() {
        let legacy = Record {
            fence: HoldFence::new([7; 32], 2, BTreeSet::new()),
            phase: Phase::Capturing { births: BTreeSet::new() },
        };
        let bytes = encode(&legacy).unwrap();
        let error = unframed(&bytes, FENCE_FORMAT, crate::errors::FORMAT_UNSUPPORTED, "A family hold fence").unwrap_err();
        assert_eq!(error.code, crate::errors::FORMAT_UNSUPPORTED);
    }
}
