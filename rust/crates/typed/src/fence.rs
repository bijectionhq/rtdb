//! The ordered predecessor's tenure-fence register (R84).

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::Arc;

use rtdb_value::{
    coord::{DatabaseId, Version},
    hash::Digest,
};
use serde::{Deserialize, Serialize};

mod authority;
mod mark;
pub use authority::{FenceAuthority, FenceAuthorityRefusal, FenceIssuer, FenceWrite, LineageStamp};

/// Identifies the database incarnation even when a name has moved to a different history line.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct FenceIncarnation {
    pub database: DatabaseId,
    pub marker: Version,
}

impl FenceIncarnation {
    pub fn from_bytes(bytes: [u8; 24]) -> Self {
        let (mut database, mut marker) = ([0; 16], [0; 8]);
        database.copy_from_slice(&bytes[..16]);
        marker.copy_from_slice(&bytes[16..]);
        Self { database: DatabaseId(database), marker: Version(u64::from_be_bytes(marker)) }
    }

    pub fn bytes(self) -> [u8; 24] {
        let mut bytes = [0; 24];
        bytes[..16].copy_from_slice(&self.database.0);
        bytes[16..].copy_from_slice(&self.marker.0.to_be_bytes());
        bytes
    }
}

/// The authenticated, stable actor that owns fence lineages and owner counters: the digest `rtdb_auth::Principal::fence_actor` derives
/// from the proved actor (a key-only chain's `CapabilityKey { cell, first-delegated key }`, or a proved account's
/// issuer-qualified identity). It never comes from a data-plane request; only the cell operator names one explicitly.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceActor(Digest);

impl FenceActor {
    pub const fn new(digest: Digest) -> Self { Self(digest) }

    pub const fn digest(self) -> Digest { self.0 }
}

/// One fence lineage: the canonical digest of an authenticated actor and the lineage name it chose.
/// Every Cell register, enrollment, drain, stamp mark and folded authority is keyed by this value.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceNamespace(pub Digest);

impl FenceNamespace {
    /// A request supplies only the name, so no caller can address another actor's lineage.
    pub fn of_lineage(actor: FenceActor, name: &FenceLineageName) -> Self {
        use sha2::{Digest as _, Sha256};

        let mut hash = Sha256::new();
        hash.update(b"rtdb/fence-lineage/v1\0");
        hash.update(actor.0);
        hash.update([name.0.len() as u8]);
        hash.update(name.0.as_bytes());
        Self(hash.finalize().into())
    }
}

/// A caller-chosen stable lineage name: 1 to 64 bytes of `[0-9A-Za-z._-]`, compared as its exact bytes.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct FenceLineageName(String);

impl TryFrom<String> for FenceLineageName {
    type Error = &'static str;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::new(&name).ok_or("a fence lineage name is 1 to 64 bytes of [0-9A-Za-z._-]")
    }
}

impl FenceLineageName {
    pub const MAX_BYTES: usize = 64;

    pub fn new(name: &str) -> Option<Self> {
        (!name.is_empty() && name.len() <= Self::MAX_BYTES
            && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')))
            .then(|| Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceLineage {
    pub ledger: DatabaseId,
    pub marker: u64,
    pub epoch: u32,
}

impl FenceLineage {
    pub const fn first(ledger: DatabaseId) -> Self {
        Self {
            ledger,
            marker: 0,
            epoch: 0,
        }
    }

    pub fn from_bytes(bytes: [u8; 28]) -> Self {
        let (mut ledger, mut marker, mut epoch) = ([0; 16], [0; 8], [0; 4]);
        ledger.copy_from_slice(&bytes[..16]);
        marker.copy_from_slice(&bytes[16..24]);
        epoch.copy_from_slice(&bytes[24..]);
        Self { ledger: DatabaseId(ledger), marker: u64::from_be_bytes(marker), epoch: u32::from_be_bytes(epoch) }
    }

    pub fn bytes(self) -> [u8; 28] {
        let mut bytes = [0; 28];
        bytes[..16].copy_from_slice(&self.ledger.0);
        bytes[16..24].copy_from_slice(&self.marker.to_be_bytes());
        bytes[24..].copy_from_slice(&self.epoch.to_be_bytes());
        bytes
    }

    pub fn upper(self) -> FenceUpper {
        let next = if let Some(epoch) = self.epoch.checked_add(1) {
            Self { epoch, ..self }
        } else if let Some(marker) = self.marker.checked_add(1) {
            Self {
                marker,
                epoch: 0,
                ..self
            }
        } else {
            return FenceUpper::IdEnd;
        };
        FenceUpper::To(next)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceKey {
    pub lineage: FenceLineage,
    pub slot: u32,
}

impl FenceKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        let (mut lineage, mut slot) = ([0; 28], [0; 4]);
        lineage.copy_from_slice(&bytes[..28]);
        slot.copy_from_slice(&bytes[28..]);
        Self { lineage: FenceLineage::from_bytes(lineage), slot: u32::from_be_bytes(slot) }
    }

    pub fn bytes(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[..28].copy_from_slice(&self.lineage.bytes());
        bytes[28..].copy_from_slice(&self.slot.to_be_bytes());
        bytes
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FenceId {
    pub namespace: FenceNamespace,
    pub key: FenceKey,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum FenceValue {
    At(NonZeroU64),
    Sealed,
}

impl FenceValue {
    pub fn at(value: u64) -> Option<Self> {
        NonZeroU64::new(value).map(Self::At)
    }

    fn mark(self, raised_at: Version) -> mark::Mark {
        let held = match self {
            Self::At(value) => mark::Held::At(value.get()),
            Self::Sealed => mark::Held::Sealed,
        };
        mark::Mark { held, raised_at: raised_at.0 }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FenceClaim {
    pub fence: FenceId,
    pub value: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FenceState {
    pub fence: FenceId,
    pub value: FenceValue,
    pub raised_at: Version,
}

/// The exclusive endpoint of a range on one ledger.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub enum FenceUpper {
    To(FenceLineage),
    IdEnd,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct FenceSpan {
    from: FenceLineage,
    upper: FenceUpper,
}

impl FenceSpan {
    pub fn new(from: FenceLineage, upper: FenceUpper) -> Option<Self> {
        match upper {
            FenceUpper::To(to) if to.ledger == from.ledger && to > from => {
                Some(Self { from, upper })
            }
            FenceUpper::To(to)
                if to == FenceLineage::first(to.ledger)
                    && from.ledger.log_number().checked_add(1) == Some(to.ledger.log_number()) =>
            {
                Some(Self {
                    from,
                    upper: FenceUpper::IdEnd,
                })
            }
            FenceUpper::To(_) => None,
            FenceUpper::IdEnd => Some(Self { from, upper }),
        }
    }

    pub fn lineage(lineage: FenceLineage) -> Self {
        Self {
            from: lineage,
            upper: lineage.upper(),
        }
    }

    pub const fn from(self) -> FenceLineage {
        self.from
    }
    pub const fn upper(self) -> FenceUpper {
        self.upper
    }

    pub fn contains(self, lineage: FenceLineage) -> bool {
        lineage.ledger == self.from.ledger
            && self.from <= lineage
            && FenceUpper::To(lineage) < self.upper
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceRange {
    pub namespace: FenceNamespace,
    pub span: FenceSpan,
    pub raised_at: Version,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceConfirmation {
    pub range: FenceRange,
    pub incarnation: FenceIncarnation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceMutation {
    Raise {
        key: FenceKey,
        value: FenceValue,
    },
    Seal(FenceSpan),
    /// Confirmation covers all the slots of exactly one lineage.
    Confirm(FenceLineage),
}

impl FenceMutation {
    pub const fn ledger(self) -> DatabaseId {
        match self {
            Self::Raise { key, .. } => key.lineage.ledger,
            Self::Seal(span) => span.from().ledger,
            Self::Confirm(lineage) => lineage.ledger,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FenceRefusal {
    FencesUnenrolled {
        fence: FenceId,
    },
    FencesUnconfirmed {
        fence: FenceId,
    },
    Fenced {
        fence: FenceId,
        current: Option<FenceState>,
    },
}

impl FenceRefusal {
    pub fn fence(self) -> FenceId {
        match self {
            Self::FencesUnenrolled { fence }
            | Self::FencesUnconfirmed { fence }
            | Self::Fenced { fence, .. } => fence,
        }
    }

    pub fn anomaly(self) -> rtdb_value::error::Anomaly {
        let (code, message) = match self {
            Self::FencesUnenrolled { .. } => (
                crate::errors::FENCES_UNENROLLED,
                "Fence enrollment has not been installed",
            ),
            Self::FencesUnconfirmed { .. } => (
                crate::errors::FENCES_UNCONFIRMED,
                "The fence lineage is unconfirmed in this incarnation",
            ),
            Self::Fenced { .. } => (
                crate::errors::FENCED,
                "The current fence does not equal the claimed value",
            ),
        };
        rtdb_value::error::Anomaly::from_code(code, message)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct LedgerFences {
    enrollment: Option<FenceIssuer>,
    active_enrollment: bool,
    entries: BTreeMap<FenceKey, (FenceValue, Version)>,
    sealed: BTreeMap<FenceLineage, (FenceUpper, Version)>,
    confirmed: BTreeMap<FenceLineage, (FenceIncarnation, Version)>,
}

impl LedgerFences {
    fn seal_at(&self, lineage: FenceLineage) -> Option<Version> {
        let (_, &(upper, at)) = self.sealed.range(..=lineage).next_back()?;
        (FenceUpper::To(lineage) < upper).then_some(at)
    }

    /// Partition at the old and new endpoints, coalescing adjacent pieces with the same receipt.
    fn put_seal(&mut self, span: FenceSpan, at: Version, join: bool) -> bool {
        let touching = self
            .sealed
            .range(..span.from)
            .next_back()
            .filter(|(_, (upper, _))| *upper >= FenceUpper::To(span.from))
            .into_iter()
            .chain(
                self.sealed
                    .range(span.from..)
                    .take_while(|(from, _)| FenceUpper::To(**from) <= span.upper),
            )
            .map(|(&from, &entry)| (from, entry))
            .collect::<Vec<_>>();
        let mut cuts = BTreeSet::from([FenceUpper::To(span.from), span.upper]);
        for &(from, (upper, _)) in &touching {
            cuts.extend([FenceUpper::To(from), upper]);
        }
        let mut pieces: Vec<(FenceSpan, Version)> = Vec::new();
        let mut cuts = cuts.into_iter().peekable();
        while let (Some(FenceUpper::To(from)), Some(&upper)) = (cuts.next(), cuts.peek()) {
            let old = self.seal_at(from);
            let raised_at = if span.contains(from) {
                Some(Version(mark::sealed_at(old.map(|old| old.0), at.0, join)))
            } else {
                old
            };
            if let Some(raised_at) = raised_at {
                if let Some((previous, previous_at)) = pieces.last_mut()
                    && previous.upper == FenceUpper::To(from)
                    && *previous_at == raised_at
                {
                    previous.upper = upper;
                } else {
                    pieces.push((FenceSpan { from, upper }, raised_at));
                }
            }
        }
        let sealed = pieces
            .into_iter()
            .map(|(span, at)| (span.from, (span.upper, at)))
            .collect::<Vec<_>>();
        if touching == sealed {
            return false;
        }
        for (from, _) in touching {
            self.sealed.remove(&from);
        }
        self.sealed.extend(sealed);
        true
    }

    fn join_entry(&mut self, key: FenceKey, value: FenceValue, at: Version) {
        if let Some(sealed_at) = self.seal_at(key.lineage) {
            if at > sealed_at {
                self.put_seal(FenceSpan::lineage(key.lineage), at, true);
            }
        } else {
            let entry = self.entries.entry(key).or_insert((value, at));
            let (takes, raised_at) = mark::joined(entry.0.mark(entry.1), value.mark(at));
            *entry = (if takes { value } else { entry.0 }, Version(raised_at));
        }
    }

    fn seal(&mut self, span: FenceSpan, at: Version, join: bool) -> bool {
        let start = Included(FenceKey {
            lineage: span.from,
            slot: 0,
        });
        let end = match span.upper {
            FenceUpper::To(lineage) => Excluded(FenceKey { lineage, slot: 0 }),
            FenceUpper::IdEnd => Unbounded,
        };
        let covered: Vec<_> = self
            .entries
            .range((start, end))
            .map(|(&key, &(value, at))| (key, value, at))
            .collect();
        let changed = self.put_seal(span, at, join);
        for (key, value, at) in covered {
            self.entries.remove(&key);
            self.join_entry(key, value, at);
        }
        changed
    }
}

/// A passive value owned by the ordered fold. Saved heads share unchanged ledgers.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct FenceRegister {
    ledgers: Arc<BTreeMap<(FenceNamespace, DatabaseId), Arc<LedgerFences>>>,
    authorities: Arc<BTreeMap<FenceNamespace, FenceAuthority>>,
}

impl FenceRegister {
    fn ledger_mut(&mut self, namespace: FenceNamespace, ledger: DatabaseId) -> &mut LedgerFences {
        Arc::make_mut(
            Arc::make_mut(&mut self.ledgers)
                .entry((namespace, ledger))
                .or_default(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.ledgers.is_empty() && self.authorities.is_empty()
    }

    pub fn is_enrolled(&self, namespace: FenceNamespace, ledger: DatabaseId) -> bool {
        self.enrollment(namespace, ledger).is_some()
    }

    pub fn enrollment(&self, namespace: FenceNamespace, ledger: DatabaseId) -> Option<FenceIssuer> {
        self.ledgers
            .get(&(namespace, ledger))
            .and_then(|group| group.enrollment)
    }

    /// The tag this database's latest enrollment record allows the ordered judge to use.
    pub fn claim_enrollment(&self, namespace: FenceNamespace, ledger: DatabaseId) -> Option<FenceIssuer> {
        self.ledgers.get(&(namespace, ledger))
            .filter(|group| group.active_enrollment)
            .and_then(|group| group.enrollment)
    }

    pub fn ledgers(&self) -> impl Iterator<Item = (FenceNamespace, DatabaseId, Option<FenceIssuer>)> + '_ {
        self.ledgers
            .iter()
            .map(|(&(namespace, ledger), group)| (namespace, ledger, group.enrollment))
    }

    /// Record the enrollment acknowledged before the ordered append.
    pub fn mark_enrolled(
        &mut self, namespace: FenceNamespace, ledger: DatabaseId, issuer: FenceIssuer,
    ) -> Result<bool, FenceAuthorityRefusal> {
        self.store_enrollment(namespace, ledger, issuer, true)
    }

    pub fn store_enrollment(
        &mut self, namespace: FenceNamespace, ledger: DatabaseId, issuer: FenceIssuer, active: bool,
    ) -> Result<bool, FenceAuthorityRefusal> {
        let current = self.enrollment(namespace, ledger);
        let current_active = self.claim_enrollment(namespace, ledger).is_some();
        let chosen = match current {
            Some(current) => authority::pick_issuer(current, issuer)?,
            None => issuer,
        };
        let next_active = (current == Some(chosen) && current_active) || (issuer == chosen && active);
        if current == Some(chosen) && current_active == next_active {
            return Ok(false);
        }
        let group = self.ledger_mut(namespace, ledger);
        group.enrollment = Some(chosen);
        group.active_enrollment = next_active;
        Ok(true)
    }

    pub fn clear_claim_enrollments(&mut self) {
        for group in Arc::make_mut(&mut self.ledgers).values_mut() {
            if group.active_enrollment {
                Arc::make_mut(group).active_enrollment = false;
            }
        }
    }

    /// Remember a ledger that must be enrolled when its inherited image opens.
    pub fn remember_ledger(&mut self, namespace: FenceNamespace, ledger: DatabaseId) {
        self.ledger_mut(namespace, ledger);
    }

    pub fn get(&self, fence: FenceId) -> Option<FenceState> {
        let group = self
            .ledgers
            .get(&(fence.namespace, fence.key.lineage.ledger))?;
        let (value, raised_at) = match group.seal_at(fence.key.lineage) {
            Some(raised_at) => (FenceValue::Sealed, raised_at),
            None => *group.entries.get(&fence.key)?,
        };
        Some(FenceState {
            fence,
            value,
            raised_at,
        })
    }

    pub fn entries(&self) -> impl Iterator<Item = FenceState> + '_ {
        self.ledgers.iter().flat_map(|(&(namespace, _), group)| {
            group
                .entries
                .iter()
                .map(move |(&key, &(value, raised_at))| FenceState {
                    fence: FenceId { namespace, key },
                    value,
                    raised_at,
                })
        })
    }

    pub fn seals(&self) -> impl Iterator<Item = FenceRange> + '_ {
        self.ledgers.iter().flat_map(|(&(namespace, _), group)| {
            group
                .sealed
                .iter()
                .map(move |(&from, &(upper, raised_at))| FenceRange {
                    namespace,
                    span: FenceSpan { from, upper },
                    raised_at,
                })
        })
    }

    pub fn confirmations(&self) -> impl Iterator<Item = FenceConfirmation> + '_ {
        self.ledgers.iter().flat_map(|(&(namespace, _), group)| {
            group
                .confirmed
                .iter()
                .map(
                    move |(&lineage, &(incarnation, raised_at))| FenceConfirmation {
                        range: FenceRange {
                            namespace,
                            span: FenceSpan::lineage(lineage),
                            raised_at,
                        },
                        incarnation,
                    },
                )
        })
    }

    pub fn confirms(&self, fence: FenceId, incarnation: FenceIncarnation) -> bool {
        let lineage = fence.key.lineage;
        self.ledgers
            .get(&(fence.namespace, lineage.ledger))
            .and_then(|group| group.confirmed.get(&lineage))
            .is_some_and(|(current, _)| *current == incarnation)
    }

    /// Fold a decided mutation. A no-op keeps the receipt of the actual change.
    pub fn apply(
        &mut self,
        namespace: FenceNamespace,
        mutation: FenceMutation,
        incarnation: FenceIncarnation,
        at: Version,
    ) -> bool {
        match mutation {
            FenceMutation::Raise { key, value } => {
                self.raise(FenceId { namespace, key }, value, at)
            }
            FenceMutation::Seal(span) => self.seal(namespace, span, at),
            FenceMutation::Confirm(lineage) => self.confirm(namespace, lineage, incarnation, at),
        }
    }

    pub fn raise(&mut self, fence: FenceId, value: FenceValue, at: Version) -> bool {
        let current = self.get(fence).map(|current| current.value.mark(current.raised_at));
        let Some(raised_at) = mark::raised(current, value.mark(at).held, at.0) else { return false };
        self.ledger_mut(fence.namespace, fence.key.lineage.ledger)
            .entries
            .insert(fence.key, (value, Version(raised_at)));
        true
    }

    pub fn seal(&mut self, namespace: FenceNamespace, span: FenceSpan, at: Version) -> bool {
        self.ledger_mut(namespace, span.from.ledger)
            .seal(span, at, false)
    }

    pub fn confirm(
        &mut self,
        namespace: FenceNamespace,
        lineage: FenceLineage,
        incarnation: FenceIncarnation,
        at: Version,
    ) -> bool {
        let fence = FenceId {
            namespace,
            key: FenceKey { lineage, slot: 0 },
        };
        if self.confirms(fence, incarnation) {
            return false;
        }
        self.ledger_mut(namespace, lineage.ledger)
            .confirmed
            .insert(lineage, (incarnation, at));
        true
    }

    /// RC7 joins durable floors and lineage tags. Claim permission is installed by the new open.
    pub fn join(&mut self, other: &Self) -> Result<(), FenceAuthorityRefusal> {
        let mut joined = self.clone();
        for (namespace, authority) in other.authorities() {
            joined.restore_authority(namespace, authority.clone())?;
        }
        for (&(namespace, ledger), incoming) in other.ledgers.iter() {
            if let Some(issuer) = incoming.enrollment {
                joined.store_enrollment(namespace, ledger, issuer, false)?;
            }
            let group = joined.ledger_mut(namespace, ledger);
            for (&from, &(upper, at)) in &incoming.sealed {
                group.seal(FenceSpan { from, upper }, at, true);
            }
            for (&key, &(value, at)) in &incoming.entries {
                group.join_entry(key, value, at);
            }
        }
        *self = joined;
        Ok(())
    }

    pub fn authority(&self, namespace: FenceNamespace) -> Option<&FenceAuthority> {
        self.authorities.get(&namespace)
    }

    pub fn authorities(&self) -> impl Iterator<Item = (FenceNamespace, &FenceAuthority)> + '_ {
        self.authorities
            .iter()
            .map(|(&namespace, authority)| (namespace, authority))
    }

    pub fn restore_authority(
        &mut self,
        namespace: FenceNamespace,
        authority: FenceAuthority,
    ) -> Result<(), FenceAuthorityRefusal> {
        let authority = match self.authority(namespace) {
            Some(known) => known.join(&authority)?,
            None => authority,
        };
        Arc::make_mut(&mut self.authorities).insert(namespace, authority);
        Ok(())
    }

    /// Advance the floor at the ordered append, keeping the lineage needed for cell rebuild.
    pub fn record_issuer(
        &mut self,
        namespace: FenceNamespace,
        write: &FenceWrite,
    ) -> Result<bool, FenceAuthorityRefusal> {
        let Some(issuer) = write.issuer() else {
            return Ok(false);
        };
        if let Some(authority) = self.authority(namespace) {
            authority.admit_floor(issuer)?;
        }
        let stamp = match write {
            FenceWrite::Stamp { stamp, .. } => Some(stamp.clone()),
            _ => None,
        };
        let observed = FenceAuthority::new(issuer, stamp)?;
        let authority = match self.authority(namespace) {
            Some(current) => current.join(&observed)?,
            None => observed,
        };
        if self.authority(namespace) == Some(&authority) {
            return Ok(false);
        }
        Arc::make_mut(&mut self.authorities).insert(namespace, authority);
        Ok(true)
    }

    pub fn reset_confirmations(&mut self) {
        for group in Arc::make_mut(&mut self.ledgers).values_mut() {
            Arc::make_mut(group).confirmed.clear();
        }
    }

}

#[cfg(test)]
mod tests;
