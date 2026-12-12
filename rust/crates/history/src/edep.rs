//! Shared erasure dependency evidence for one installation's custody domain.

use rtdb_crypto::cover_floor::floor_unwitnessed;
pub use rtdb_crypto::cover_floor::{
    CoverDomain, CoverFloor, CoverFloorVerifier, RecordedCoverFloor, VerifiedCoverFloor,
};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};

pub const MAX_EDEP_ENTRIES: usize = 4;

/// A prefix of the 32-bit survivor hash, with its significant bits left aligned.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SurvivorPrefix {
    bits: u32,
    depth: u8,
}

impl SurvivorPrefix {
    pub const ROOT: Self = Self { bits: 0, depth: 0 };

    pub fn new(bits: u32, depth: u8) -> Result<Self> {
        if u32::from(depth) > u32::BITS || bits & Self::mask(depth) != bits {
            return Err(invalid(
                "An erasure dependency requires a canonical survivor prefix",
            ));
        }
        Ok(Self { bits, depth })
    }

    pub fn bits(self) -> u32 {
        self.bits
    }

    pub fn depth(self) -> u8 {
        self.depth
    }

    pub fn contains(self, other: Self) -> bool {
        self.depth <= other.depth && other.bits & Self::mask(self.depth) == self.bits
    }

    fn mask(depth: u8) -> u32 {
        u32::MAX
            .checked_shl(u32::BITS - u32::from(depth))
            .unwrap_or(0)
    }

    fn common_ancestor(self, other: Self) -> Self {
        let depth = ((self.bits ^ other.bits).leading_zeros() as u8)
            .min(self.depth)
            .min(other.depth);
        Self {
            bits: self.bits & Self::mask(depth),
            depth,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EdepEntry {
    pub prefix: SurvivorPrefix,
    pub version: u64,
}

/// A witnessed all-seat minimum and a canonical antichain of at most four outstanding dependencies.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EdepCoverStamp {
    floor: Option<VerifiedCoverFloor>,
    entries: Vec<EdepEntry>,
}

impl EdepCoverStamp {
    /// Admit a client's requested floor against the exact floor already verified for this installation.
    pub fn from_client(
        c: u64,
        entries: &[EdepEntry],
        witnessed: Option<&VerifiedCoverFloor>,
    ) -> Result<Self> {
        let floor = if c == 0 {
            None
        } else {
            Some(
                witnessed
                    .filter(|witness| witness.floor().c == c)
                    .ok_or_else(floor_unwitnessed)?
                    .clone(),
            )
        };
        if entries.len() > MAX_EDEP_ENTRIES {
            return Err(invalid("An erasure dependency exceeds the four-entry cap"));
        }
        Ok(Self::canonical(floor, entries.iter().copied()))
    }

    /// Decode from authenticated owner history using the verifier recorded at admission.
    pub fn replay_authenticated(
        c: u64,
        record: Option<RecordedCoverFloor>,
        entries: Vec<EdepEntry>,
    ) -> Result<Self> {
        let floor = match (c, record) {
            (0, None) => None,
            (0, Some(_)) | (_, None) => return Err(floor_unwitnessed()),
            (c, Some(record)) => {
                let floor = VerifiedCoverFloor::replay_authenticated(record)?;
                if floor.floor().c != c {
                    return Err(floor_unwitnessed());
                }
                Some(floor)
            }
        };
        if entries.len() > MAX_EDEP_ENTRIES
            || entries.iter().any(|entry| entry.version <= c)
            || !entries.windows(2).all(|pair| {
                pair[0].prefix < pair[1].prefix && !pair[0].prefix.contains(pair[1].prefix)
            })
        {
            return Err(invalid(
                "An erasure dependency record requires a canonical bounded prefix map",
            ));
        }
        Ok(Self { floor, entries })
    }

    pub fn c(&self) -> u64 {
        self.floor.as_ref().map_or(0, |floor| floor.floor().c)
    }

    pub fn witness(&self) -> Option<&VerifiedCoverFloor> {
        self.floor.as_ref()
    }

    pub fn entries(&self) -> &[EdepEntry] {
        &self.entries
    }

    /// Whether this stamp is below or equal to `upper` in the cover-plus-floor preorder.
    pub fn covered_by(&self, upper: &Self) -> bool {
        if let (Some(left), Some(right)) = (&self.floor, &upper.floor)
            && left.floor().domain != right.floor().domain
        {
            return false;
        }
        self.c() <= upper.c()
            && self.entries.iter().all(|entry| {
                entry.version <= upper.c()
                    || upper.entries.iter().any(|cover| {
                        cover.prefix.contains(entry.prefix) && cover.version >= entry.version
                    })
            })
    }

    pub fn strictly_covered_by(&self, upper: &Self) -> bool {
        self.covered_by(upper) && !upper.covered_by(self)
    }

    /// A commutative, idempotent upper bound of both inputs under cover-plus-floor.
    pub fn join(&self, other: &Self) -> Result<Self> {
        let floor = match (&self.floor, &other.floor) {
            (Some(left), Some(right)) => {
                if left.floor().domain != right.floor().domain {
                    return Err(floor_unwitnessed());
                }
                // The digest breaks ties between different witnesses of the same minimum.
                let rank =
                    |floor: &VerifiedCoverFloor| (floor.floor().c, floor.recorded().witness_digest);
                Some(
                    if rank(left) >= rank(right) {
                        left
                    } else {
                        right
                    }
                    .clone(),
                )
            }
            (left, right) => left.as_ref().or(right.as_ref()).cloned(),
        };
        Ok(Self::canonical(
            floor,
            self.entries.iter().chain(&other.entries).copied(),
        ))
    }

    /// Reduce raw contributions in their supplied order, preserving an absent enrollment.
    pub fn join_all<'a>(mut stamps: impl Iterator<Item = &'a Self>) -> Result<Option<Self>> {
        let Some(first) = stamps.next() else { return Ok(None) };
        stamps.try_fold(first.clone(), |joined, stamp| joined.join(stamp)).map(Some)
    }

    /// A commitment to the canonical evidence and the exact floor witness backing it.
    pub fn commitment(&self) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut digest = Sha256::new_with_prefix(b"rtdb.read/edep-cover/v1\0");
        digest.update(self.c().to_be_bytes());
        if let Some(floor) = self.witness() {
            digest.update(floor.recorded().witness_digest);
        }
        for entry in self.entries() {
            digest.update(entry.prefix.bits().to_be_bytes());
            digest.update([entry.prefix.depth()]);
            digest.update(entry.version.to_be_bytes());
        }
        digest.finalize().into()
    }

    fn canonical(
        floor: Option<VerifiedCoverFloor>,
        entries: impl Iterator<Item = EdepEntry>,
    ) -> Self {
        let c = floor.as_ref().map_or(0, |floor| floor.floor().c);
        let mut entries: Vec<_> = entries.filter(|entry| entry.version > c).collect();
        absorb_nested(&mut entries);
        while entries.len() > MAX_EDEP_ENTRIES {
            // Some adjacent pair in prefix order has the deepest common ancestor.
            // Keep the first adjacent pair at that depth to break ties.
            let mut deepest = (0, SurvivorPrefix::ROOT);
            for (left, pair) in entries.windows(2).enumerate() {
                let ancestor = pair[0].prefix.common_ancestor(pair[1].prefix);
                if ancestor.depth() > deepest.1.depth() {
                    deepest = (left, ancestor);
                }
            }
            let (left, prefix) = deepest;
            let version = entries[left].version.max(entries.remove(left + 1).version);
            entries[left] = EdepEntry { prefix, version };
            absorb_nested(&mut entries);
        }
        Self { floor, entries }
    }
}

fn absorb_nested(entries: &mut Vec<EdepEntry>) {
    entries.sort_unstable_by_key(|entry| entry.prefix);
    let mut kept = 0;
    for index in 0..entries.len() {
        let entry = entries[index];
        if kept > 0 && entries[kept - 1].prefix.contains(entry.prefix) {
            entries[kept - 1].version = entries[kept - 1].version.max(entry.version);
        } else {
            entries[kept] = entry;
            kept += 1;
        }
    }
    entries.truncate(kept);
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}
