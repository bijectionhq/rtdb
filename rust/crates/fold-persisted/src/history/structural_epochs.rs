//! The monotonic structural epochs of a database's committed head (spec/writer.allium `StructuralEpochs`).
//!
//! Each epoch counts the committed changes to one family of structural state: the catalog (definitions and
//! `sys.catalog*`), programs (`sys.program*`), erasure (erases, lineage masks and `sys.erasure*`), control
//! (`sys.stops`, `sys.limits` and `sys.host_entries`), and 64 hashed buckets of `sys.grants*` rows.
//! The head advances them as it folds each committed record, on the leader's resolve and on every replica's apply
//! alike, and its root images persist them, so they never restart from zero on a reopen, a failover or a follower.
//! A restore advances every epoch, because the state it rewinds to differs from the state a client last observed.
//!
//! The register keeps a bounded history of its advances, so a read at an earlier cut checks an expectation against
//! the epochs in force at that cut rather than the head's.

use std::{collections::VecDeque, sync::Arc};

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Schema, SchemaId},
};

use super::snapshots::{invalid, malformed};
use crate::{
    proto::{self, structural_epoch_history as wire},
    schemas::{STRUCTURAL_EPOCHS_ID, STRUCTURAL_EPOCHS_NAME},
};

/// The number of hashed `sys.grants*` epoch buckets.
pub const GRANT_BUCKETS: usize = 64;

/// The advances the history keeps beyond its base point.
pub const STRUCTURAL_HISTORY: usize = 128;

const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV1A_PRIME: u64 = 0x0000_0100_0000_01b3;

/// One of the [`GRANT_BUCKETS`] grant epoch buckets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GrantBucket(u8);

impl GrantBucket {
    /// The bucket numbered `index`, when it is below [`GRANT_BUCKETS`].
    pub fn new(index: u32) -> Option<Self> {
        u8::try_from(index).ok().filter(|index| usize::from(*index) < GRANT_BUCKETS).map(Self)
    }

    /// The bucket of the `sys.grants*` rows at the place `key`: 64-bit FNV-1a of the place, modulo 64.
    pub fn of_key(key: &[u8]) -> Self {
        let hash = key.iter().fold(FNV1A_OFFSET_BASIS, |hash, byte| (hash ^ u64::from(*byte)).wrapping_mul(FNV1A_PRIME));
        Self((hash % GRANT_BUCKETS as u64) as u8)
    }

    pub fn index(self) -> usize { usize::from(self.0) }
}

/// The structural epochs in force at one cut.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StructuralEpochs {
    pub catalog: u64,
    pub program: u64,
    pub erasure: u64,
    pub control: u64,
    pub grant_buckets: [u64; GRANT_BUCKETS],
}

impl Default for StructuralEpochs {
    fn default() -> Self { Self { catalog: 0, program: 0, erasure: 0, control: 0, grant_buckets: [0; GRANT_BUCKETS] } }
}

impl StructuralEpochs {
    pub fn grant(&self, bucket: GrantBucket) -> u64 { self.grant_buckets[bucket.index()] }

    /// These epochs with every field `mask` names advanced by one.
    pub fn advanced(&self, mask: StructuralMask) -> Self {
        let step = |epoch: u64, field: u8| epoch + u64::from(mask.fields & field != 0);
        let mut next = Self {
            catalog: step(self.catalog, StructuralMask::CATALOG),
            program: step(self.program, StructuralMask::PROGRAM),
            erasure: step(self.erasure, StructuralMask::ERASURE),
            control: step(self.control, StructuralMask::CONTROL),
            grant_buckets: self.grant_buckets,
        };
        for bucket in mask.grant_buckets() {
            next.grant_buckets[bucket.index()] += 1;
        }
        next
    }

    /// Checks `expected` against these epochs: every field it names must equal its epoch here.
    pub fn check(&self, expected: &EpochExpectation) -> std::result::Result<(), EpochMismatch> {
        let mut changed = StructuralMask::default();
        let scalars = [
            (expected.catalog, self.catalog, StructuralMask::CATALOG),
            (expected.program, self.program, StructuralMask::PROGRAM),
            (expected.erasure, self.erasure, StructuralMask::ERASURE),
            (expected.control, self.control, StructuralMask::CONTROL),
        ];
        for (want, have, field) in scalars {
            if want.is_some_and(|want| want != have) {
                changed.fields |= field;
            }
        }
        for &(bucket, want) in &expected.grants {
            if self.grant(bucket) != want {
                changed.grants |= 1 << bucket.0;
            }
        }
        if changed.is_empty() { Ok(()) } else { Err(EpochMismatch { observed: *self, changed }) }
    }

    fn wire(&self) -> wire::Epochs {
        wire::Epochs {
            catalog: self.catalog, program: self.program, erasure: self.erasure, control: self.control,
            grant_buckets: self.grant_buckets.to_vec(),
        }
    }

    fn of_wire(epochs: wire::Epochs) -> Result<Self> {
        let grant_buckets = epochs.grant_buckets.try_into()
            .map_err(|_| invalid("Structural epochs carry exactly 64 grant buckets"))?;
        Ok(Self { catalog: epochs.catalog, program: epochs.program, erasure: epochs.erasure, control: epochs.control, grant_buckets })
    }
}

/// A set of structural epoch fields: those a committed change advances, or those an expectation found changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StructuralMask {
    fields: u8,
    grants: u64,
}

impl StructuralMask {
    const CATALOG: u8 = 1;
    const PROGRAM: u8 = 1 << 1;
    const ERASURE: u8 = 1 << 2;
    const CONTROL: u8 = 1 << 3;
    const FIELDS: u8 = Self::CATALOG | Self::PROGRAM | Self::ERASURE | Self::CONTROL;

    pub const CATALOG_ONLY: Self = Self { fields: Self::CATALOG, grants: 0 };
    pub const PROGRAM_ONLY: Self = Self { fields: Self::PROGRAM, grants: 0 };
    pub const ERASURE_ONLY: Self = Self { fields: Self::ERASURE, grants: 0 };
    pub const CONTROL_ONLY: Self = Self { fields: Self::CONTROL, grants: 0 };
    /// Every epoch, which a restore advances.
    pub const ALL: Self = Self { fields: Self::FIELDS, grants: u64::MAX };

    /// The mask whose scalar bits are `fields` (bit 0 catalog, 1 program, 2 erasure, 3 control) and whose grant
    /// bits are `grants`; `None` when `fields` names a bit beyond control.
    pub fn from_bits(fields: u32, grants: u64) -> Option<Self> {
        u8::try_from(fields).ok().filter(|fields| fields & !Self::FIELDS == 0).map(|fields| Self { fields, grants })
    }

    pub fn grant(bucket: GrantBucket) -> Self { Self { fields: 0, grants: 1 << bucket.0 } }

    /// The epochs a committed write to a row of `table` advances; `place` buckets a `sys.grants*` row.
    pub fn of_row_write(table: &TableRef, place: &[u8]) -> Self {
        if table.schema != "sys" {
            return Self::default();
        }
        let name = table.table.as_str();
        let family = |stem: &str| name == stem || name.strip_prefix(stem).is_some_and(|rest| rest.starts_with(['_', '.']));
        if family("catalog") {
            Self::CATALOG_ONLY
        } else if family("program") || family("programs") {
            Self::PROGRAM_ONLY
        } else if family("erasure") || family("erasures") {
            Self::ERASURE_ONLY
        } else if matches!(name, "stops" | "limits" | "host_entries") {
            Self::CONTROL_ONLY
        } else if family("grants") {
            Self::grant(GrantBucket::of_key(place))
        } else {
            Self::default()
        }
    }

    pub fn union(self, other: Self) -> Self { Self { fields: self.fields | other.fields, grants: self.grants | other.grants } }

    pub fn is_empty(&self) -> bool { self.fields == 0 && self.grants == 0 }

    pub fn catalog(&self) -> bool { self.fields & Self::CATALOG != 0 }
    pub fn program(&self) -> bool { self.fields & Self::PROGRAM != 0 }
    pub fn erasure(&self) -> bool { self.fields & Self::ERASURE != 0 }
    pub fn control(&self) -> bool { self.fields & Self::CONTROL != 0 }

    /// Its scalar bits: bit 0 catalog, 1 program, 2 erasure, 3 control.
    pub fn field_bits(&self) -> u32 { u32::from(self.fields) }

    /// Its grant bits: bit i names grant bucket i.
    pub fn grant_bits(&self) -> u64 { self.grants }

    pub fn grant_buckets(self) -> impl Iterator<Item = GrantBucket> {
        (0..GRANT_BUCKETS as u8).filter(move |bucket| self.grants & (1 << bucket) != 0).map(GrantBucket)
    }

    /// The fields of `self` that `other` does not name.
    fn without(self, other: Self) -> Self { Self { fields: self.fields & !other.fields, grants: self.grants & !other.grants } }
}

/// A caller's expectation of the structural epochs a read or a fresh write decision is judged under: each field it
/// names must equal the epoch in force.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpochExpectation {
    pub catalog: Option<u64>,
    pub program: Option<u64>,
    pub erasure: Option<u64>,
    pub control: Option<u64>,
    /// Ascending, one entry per bucket.
    grants: Vec<(GrantBucket, u64)>,
}

impl EpochExpectation {
    /// An expectation of the named scalar epochs and grant buckets; `None` when it names nothing or a bucket twice.
    pub fn new(
        catalog: Option<u64>, program: Option<u64>, erasure: Option<u64>, control: Option<u64>,
        grants: impl IntoIterator<Item = (GrantBucket, u64)>,
    ) -> Option<Self> {
        let mut grants: Vec<_> = grants.into_iter().collect();
        grants.sort_unstable_by_key(|(bucket, _)| *bucket);
        if grants.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return None;
        }
        let expectation = Self { catalog, program, erasure, control, grants };
        (expectation.catalog.is_some() || expectation.program.is_some() || expectation.erasure.is_some()
            || expectation.control.is_some() || !expectation.grants.is_empty()).then_some(expectation)
    }

    pub fn grants(&self) -> &[(GrantBucket, u64)] { &self.grants }
}

/// An expectation that differed from the epochs in force: those epochs, and the fields that differed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochMismatch {
    pub observed: StructuralEpochs,
    pub changed: StructuralMask,
}

const MISMATCH_CONTEXT: &str = "structural_epochs_mismatch";

impl EpochMismatch {
    /// The refusal of a fresh write decision whose expectation differed: it is not applied, and carries this mismatch.
    pub fn into_anomaly(self) -> Anomaly {
        let epochs = self.observed;
        let observed: Vec<u64> = [epochs.catalog, epochs.program, epochs.erasure, epochs.control].into_iter()
            .chain(epochs.grant_buckets).collect();
        Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_MOVED, "The structural epochs differ from the expectation")
            .with_context(MISMATCH_CONTEXT, serde_json::json!({
                "observed": observed, "fields": self.changed.field_bits(), "grants": self.changed.grants,
            }))
    }

    /// The mismatch [`EpochMismatch::into_anomaly`] carried, when `error` is that refusal.
    pub fn of_anomaly(error: &Anomaly) -> Option<Self> {
        if error.code != crate::errors::STRUCTURAL_EPOCHS_MOVED {
            return None;
        }
        let carried = error.context.get(MISMATCH_CONTEXT)?;
        let observed = carried.get("observed")?.as_array()?.iter().map(serde_json::Value::as_u64).collect::<Option<Vec<_>>>()?;
        let [catalog, program, erasure, control, grants @ ..] = observed.as_slice() else { return None };
        let observed = StructuralEpochs {
            catalog: *catalog, program: *program, erasure: *erasure, control: *control, grant_buckets: grants.try_into().ok()?,
        };
        let changed = StructuralMask::from_bits(
            u32::try_from(carried.get("fields")?.as_u64()?).ok()?, carried.get("grants")?.as_u64()?,
        )?;
        Some(Self { observed, changed })
    }
}

/// The structural epochs register: the epochs at the head and the bounded history of their advances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StructuralEpochHistory(Arc<EpochLine>);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct EpochLine {
    /// The epochs in force from `base_version` until the first kept change.
    base_version: Version,
    base: StructuralEpochs,
    /// Ascending, each at a version above the last.
    changes: VecDeque<(Version, StructuralMask)>,
    head: StructuralEpochs,
}

impl StructuralEpochHistory {
    /// A history that starts at `epochs`, which a fork child takes from its parent.
    pub(crate) fn inherited(epochs: StructuralEpochs) -> Self {
        Self(Arc::new(EpochLine { base_version: Version(0), base: epochs, changes: VecDeque::new(), head: epochs }))
    }

    /// The epochs at the head.
    pub fn head(&self) -> &StructuralEpochs { &self.0.head }

    /// The epochs in force at `version`; `None` when the history no longer reaches back to it.
    pub fn at(&self, version: Version) -> Option<StructuralEpochs> {
        let line = &self.0;
        if version < line.base_version {
            return None;
        }
        Some(line.changes.iter().take_while(|(at, _)| *at <= version)
            .fold(line.base, |epochs, (_, mask)| epochs.advanced(*mask)))
    }

    /// Advances every field `mask` names, by a change committed at `version`. A version advances each field at most
    /// once: a change at the newest change's version advances only the fields that change did not already advance.
    /// Changes never go back in version, so one naming an earlier version than the newest joins the newest.
    pub(crate) fn advance(&mut self, version: Version, mask: StructuralMask) {
        if mask.is_empty() {
            return;
        }
        let line = Arc::make_mut(&mut self.0);
        match line.changes.back_mut() {
            Some((at, folded)) if *at >= version => {
                let fresh = mask.without(*folded);
                *folded = folded.union(mask);
                line.head = line.head.advanced(fresh);
            }
            _ => {
                line.changes.push_back((version, mask));
                line.head = line.head.advanced(mask);
                if line.changes.len() > STRUCTURAL_HISTORY {
                    let (at, oldest) = line.changes.pop_front().expect("over the cap");
                    line.base = line.base.advanced(oldest);
                    line.base_version = at;
                }
            }
        }
    }

    fn is_genesis(&self) -> bool { self.0.changes.is_empty() && self.0.base_version == Version(0) && self.0.base == StructuralEpochs::default() }
}

impl Schema for StructuralEpochHistory {
    const NAME: &'static str = STRUCTURAL_EPOCHS_NAME;
    const ID: SchemaId = STRUCTURAL_EPOCHS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.is_genesis() {
            return Err(invalid("A genesis structural epoch history must be absent"));
        }
        let line = &self.0;
        Ok(proto::StructuralEpochHistory {
            base_version: line.base_version.0,
            base: Some(line.base.wire()),
            changes: line.changes.iter().map(|(at, mask)| wire::Change {
                version: at.0, fields: mask.field_bits(), grant_buckets: mask.grants,
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::StructuralEpochHistory::decode(bytes).map_err(malformed)?;
        let base = StructuralEpochs::of_wire(message.base.ok_or_else(|| invalid("A structural epoch history requires its base"))?)?;
        if message.changes.len() > STRUCTURAL_HISTORY {
            return Err(invalid("A structural epoch history keeps at most 128 changes"));
        }
        let base_version = Version(message.base_version);
        let mut changes = VecDeque::with_capacity(message.changes.len());
        let mut head = base;
        let mut newest = None;
        for change in message.changes {
            let mask = StructuralMask::from_bits(change.fields, change.grant_buckets)
                .filter(|mask| !mask.is_empty())
                .ok_or_else(|| invalid("A structural epoch change names no known epoch"))?;
            let at = Version(change.version);
            if at < base_version || newest.is_some_and(|newest| at <= newest) {
                return Err(invalid("Structural epoch changes must ascend from their base"));
            }
            newest = Some(at);
            head = head.advanced(mask);
            changes.push_back((at, mask));
        }
        let history = Self(Arc::new(EpochLine { base_version, base, changes, head }));
        if history.is_genesis() {
            return Err(invalid("A genesis structural epoch history must be absent"));
        }
        Ok(history)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::schema::Framed;

    use super::*;

    fn sys(name: &str) -> TableRef { TableRef::new("sys", name) }

    #[test]
    fn grant_buckets_hash_keys_with_fnv1a_and_refuse_out_of_range_indexes() {
        assert_eq!(GrantBucket::of_key(b""), GrantBucket((0xcbf2_9ce4_8422_2325u64 % 64) as u8));
        assert_eq!(GrantBucket::of_key(b"principal:alice"), GrantBucket::of_key(b"principal:alice"));
        assert_eq!(GrantBucket::new(63).map(GrantBucket::index), Some(63));
        assert_eq!(GrantBucket::new(64), None);
    }

    #[test]
    fn row_writes_classify_by_sys_table_family() {
        assert_eq!(StructuralMask::of_row_write(&sys("catalog"), b"k"), StructuralMask::CATALOG_ONLY);
        assert_eq!(StructuralMask::of_row_write(&sys("catalog_tables"), b"k"), StructuralMask::CATALOG_ONLY);
        assert_eq!(StructuralMask::of_row_write(&sys("programs"), b"k"), StructuralMask::PROGRAM_ONLY);
        assert_eq!(StructuralMask::of_row_write(&sys("erasure_ledger"), b"k"), StructuralMask::ERASURE_ONLY);
        for control in ["stops", "limits", "host_entries"] {
            assert_eq!(StructuralMask::of_row_write(&sys(control), b"k"), StructuralMask::CONTROL_ONLY);
        }
        assert_eq!(StructuralMask::of_row_write(&sys("grants"), b"alice"), StructuralMask::grant(GrantBucket::of_key(b"alice")));
        assert!(StructuralMask::of_row_write(&sys("catalogue"), b"k").is_empty());
        assert!(StructuralMask::of_row_write(&sys("held"), b"k").is_empty());
        assert!(StructuralMask::of_row_write(&TableRef::new("app", "grants"), b"k").is_empty());
    }

    #[test]
    fn checks_return_the_exact_changed_mask() {
        let alice = GrantBucket::of_key(b"alice");
        let bob = (0u32..64).filter_map(GrantBucket::new).find(|bucket| *bucket != alice).unwrap();
        let epochs = StructuralEpochs::default().advanced(StructuralMask::CATALOG_ONLY.union(StructuralMask::grant(alice)));
        let hit = EpochExpectation::new(Some(1), Some(0), None, Some(0), [(alice, 1), (bob, 0)]).unwrap();
        assert_eq!(epochs.check(&hit), Ok(()));
        let stale = EpochExpectation::new(Some(0), Some(0), Some(0), None, [(alice, 0), (bob, 0)]).unwrap();
        let mismatch = epochs.check(&stale).unwrap_err();
        assert_eq!(mismatch.observed, epochs);
        assert_eq!(mismatch.changed, StructuralMask::CATALOG_ONLY.union(StructuralMask::grant(alice)));
        assert_eq!(EpochMismatch::of_anomaly(&mismatch.into_anomaly()), Some(mismatch));
        assert!(EpochExpectation::new(None, None, None, None, []).is_none());
        assert!(EpochExpectation::new(None, None, None, None, [(alice, 0), (alice, 1)]).is_none());
    }

    #[test]
    fn the_history_answers_each_cut_with_its_own_epochs_and_retires_beyond_its_bound() -> Result<()> {
        let mut history = StructuralEpochHistory::default();
        history.advance(Version(3), StructuralMask::CATALOG_ONLY);
        history.advance(Version(3), StructuralMask::CATALOG_ONLY.union(StructuralMask::ERASURE_ONLY));
        history.advance(Version(7), StructuralMask::ALL);
        assert_eq!(history.at(Version(2)).unwrap(), StructuralEpochs::default());
        assert_eq!(history.at(Version(3)).unwrap().catalog, 1);
        assert_eq!(history.at(Version(3)).unwrap().erasure, 1);
        assert_eq!(history.at(Version(6)).unwrap().control, 0);
        assert_eq!(history.at(Version(7)).unwrap().catalog, 2);
        assert_eq!(history.head().grant_buckets, [1; GRANT_BUCKETS]);
        history.advance(Version(6), StructuralMask::ALL);
        assert_eq!(history.head().catalog, 2, "a change below the newest joins it");

        for version in 8..8 + STRUCTURAL_HISTORY as u64 {
            history.advance(Version(version), StructuralMask::PROGRAM_ONLY);
        }
        assert_eq!(history.at(Version(2)), None);
        assert_eq!(history.at(Version(8)).unwrap().program, 2);
        assert_eq!(history.head().program, 1 + STRUCTURAL_HISTORY as u64);

        let reopened: StructuralEpochHistory = Framed::encode(&history)?.into_untyped().decode()?;
        assert_eq!(reopened, history);
        assert!(Framed::encode(&StructuralEpochHistory::default()).is_err());
        Ok(())
    }
}
