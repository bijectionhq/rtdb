//! The monotonic structural epochs of a database's committed head (spec/writer.allium `StructuralEpochs`).
//!
//! Two epochs are intrinsic to the database and need no declaration: `catalog` counts the committed changes to table
//! definitions and placement, and `erasure` the committed erases and lineage masks. Every other epoch is a dependency
//! domain a table declared with its definition (`rtdb_value::domain`): each committed write of a declaring table's rows
//! advances it, the bucket of the row's key and of each partition value for a partitioned domain. The database names no
//! domain of its own, so a table that declares none advances nothing but the intrinsic epochs.
//!
//! The head advances the epochs as it folds each committed record, on the leader's resolve and on every replica's apply
//! alike, and its root images persist them, so they never restart from zero on a reopen, a failover or a follower.
//! A restore and a fork child's birth advance every epoch the register holds, because the state they start from differs
//! from every state a client observed; a domain the register does not hold has never had a write, a definition or a
//! drop, so its contents are empty on both sides.
//!
//! The register keeps a bounded history of its advances, so a read at an earlier cut checks an expectation against
//! the epochs in force at that cut rather than the head's. A domain is declared at a cut when the epochs in force there
//! hold it: an expectation naming one they do not hold is refused, never answered with a default.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    schema::{Schema, SchemaId},
};

pub use rtdb_value::domain::{DOMAIN_BUCKETS, DomainBucket, DomainName, DomainShape, MAX_DOMAINS};

use super::snapshots::{invalid, malformed};
use crate::{
    proto::{self, structural_epoch_history as wire},
    schemas::{STRUCTURAL_EPOCHS_ID, STRUCTURAL_EPOCHS_NAME},
};

/// The advances the history keeps beyond its base point.
pub const STRUCTURAL_HISTORY: usize = 128;

/// The most entries one expectation names.
pub const MAX_EXPECTED_DOMAINS: usize = 256;

/// The epochs of one domain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DomainEpoch {
    Whole(u64),
    Partitioned(Box<[u64; DOMAIN_BUCKETS]>),
}

impl DomainEpoch {
    fn zero(shape: DomainShape) -> Self {
        match shape {
            DomainShape::Whole => Self::Whole(0),
            DomainShape::Partitioned => Self::Partitioned(Box::new([0; DOMAIN_BUCKETS])),
        }
    }

    pub fn shape(&self) -> DomainShape {
        match self {
            Self::Whole(_) => DomainShape::Whole,
            Self::Partitioned(_) => DomainShape::Partitioned,
        }
    }

    /// A whole domain's epoch; `None` for a partitioned one.
    pub fn whole(&self) -> Option<u64> { if let Self::Whole(epoch) = self { Some(*epoch) } else { None } }

    /// A partitioned domain's epoch of `bucket`; `None` for a whole one.
    pub fn bucket(&self, bucket: DomainBucket) -> Option<u64> {
        if let Self::Partitioned(buckets) = self { Some(buckets[bucket.index()]) } else { None }
    }

    /// Advances what `advance` names. An advance of the other shape, which the decision's declaration check rules out,
    /// advances the whole domain, so a mismatch can only invalidate more.
    fn advance(&mut self, advance: DomainAdvance) {
        match (self, advance) {
            (Self::Whole(epoch), _) => *epoch += 1,
            (Self::Partitioned(buckets), DomainAdvance::Partitioned { buckets: bits }) => {
                for (index, bucket) in buckets.iter_mut().enumerate() {
                    *bucket += (bits >> index) & 1;
                }
            }
            (Self::Partitioned(buckets), DomainAdvance::Whole) => buckets.iter_mut().for_each(|bucket| *bucket += 1),
        }
    }
}

/// How one change advances one domain: a whole domain by one, or the named buckets of a partitioned one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DomainAdvance {
    Whole,
    /// Bit i advances bucket i; [`DomainAdvance::EVERY_BUCKET`] advances them all.
    Partitioned { buckets: u64 },
}

impl DomainAdvance {
    pub const EVERY_BUCKET: Self = Self::Partitioned { buckets: u64::MAX };

    /// The advance of every epoch of a domain of `shape`.
    pub fn all(shape: DomainShape) -> Self {
        match shape {
            DomainShape::Whole => Self::Whole,
            DomainShape::Partitioned => Self::EVERY_BUCKET,
        }
    }

    pub fn bucket(bucket: DomainBucket) -> Self { Self::Partitioned { buckets: 1 << bucket.index() } }

    pub fn shape(self) -> DomainShape {
        match self {
            Self::Whole => DomainShape::Whole,
            Self::Partitioned { .. } => DomainShape::Partitioned,
        }
    }

    fn union(self, other: Self) -> Self {
        match (self, other) {
            (Self::Partitioned { buckets: left }, Self::Partitioned { buckets: right }) => Self::Partitioned { buckets: left | right },
            // Shapes never differ for one domain; a whole advance covers every bucket.
            _ => if self.shape() == DomainShape::Whole { self } else { Self::EVERY_BUCKET },
        }
    }

    /// What `self` advances that `other` did not already, `None` when nothing.
    fn without(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Partitioned { buckets: left }, Self::Partitioned { buckets: right }) => {
                let fresh = left & !right;
                (fresh != 0).then_some(Self::Partitioned { buckets: fresh })
            }
            (_, Self::Whole) => None,
            (Self::Whole, Self::Partitioned { .. }) => Some(self),
        }
    }
}

/// The structural epochs in force at one cut.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StructuralEpochs {
    pub catalog: u64,
    pub erasure: u64,
    domains: BTreeMap<DomainName, DomainEpoch>,
}

impl StructuralEpochs {
    /// The epochs of `name`, `None` when no change has declared it by this cut.
    pub fn domain(&self, name: &DomainName) -> Option<&DomainEpoch> { self.domains.get(name) }

    pub fn domains(&self) -> impl Iterator<Item = (&DomainName, &DomainEpoch)> { self.domains.iter() }

    /// These epochs with every epoch `mask` names advanced by one.
    pub fn advanced(&self, mask: &StructuralMask) -> Self {
        let mut next = self.clone();
        next.advance(mask);
        next
    }

    /// These epochs with every epoch they hold advanced by one: a restore's and a fork child's birth.
    pub fn advanced_all(&self) -> Self { self.advanced(&StructuralMask::all_of(self)) }

    fn advance(&mut self, mask: &StructuralMask) {
        self.catalog += u64::from(mask.catalog);
        self.erasure += u64::from(mask.erasure);
        for (name, advance) in &mask.domains {
            self.domains.entry(name.clone()).or_insert_with(|| DomainEpoch::zero(advance.shape())).advance(*advance);
        }
    }

    /// Checks `expected` against these epochs. A checked entry must name a domain declared here, and every entry must
    /// take the domain's shape (a bucket exactly for a partitioned domain), refused Unsupported otherwise; an
    /// observe-only entry naming a domain not declared here observes no epoch, explicitly. Then every epoch it names
    /// must equal its epoch here, refused [`EpochMismatch`] otherwise. A hit answers the epochs of every entry, in order.
    /// `complete_erasure` is whether this database's erasure epoch is complete (an independent root): otherwise no
    /// erasure epoch is observed, and the caller has refused an expectation of one.
    pub fn check(&self, expected: &EpochExpectation, complete_erasure: bool) -> std::result::Result<ObservedEpochs, EpochRefusal> {
        let unsupported = |message: String| EpochRefusal::Refused(Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_UNDECLARED, message));
        let domains = expected.domains.iter().map(|entry| {
            match (self.domains.get(&entry.domain), entry.bucket) {
                (Some(DomainEpoch::Whole(epoch)), None) => Ok(Some(*epoch)),
                (Some(DomainEpoch::Partitioned(buckets)), Some(bucket)) => Ok(Some(buckets[bucket.index()])),
                (None, _) if entry.epoch.is_none() => Ok(None),
                (None, _) => Err(unsupported(format!("No table declares the dependency domain {} at this cut", entry.domain))),
                (Some(_), _) => Err(unsupported(format!("The dependency domain {} takes a bucket exactly when it is partitioned", entry.domain))),
            }
        }).collect::<std::result::Result<Vec<_>, _>>()?;
        let observed = ObservedEpochs { catalog: self.catalog, erasure: complete_erasure.then_some(self.erasure), domains };
        let changed = EpochChange {
            catalog: expected.catalog.is_some_and(|want| want != observed.catalog),
            erasure: expected.erasure.is_some_and(|want| Some(want) != observed.erasure),
            domains: expected.domains.iter().zip(&observed.domains).enumerate()
                .filter(|(_, (entry, have))| entry.epoch.is_some_and(|want| Some(want) != **have))
                .map(|(index, _)| index as u32).collect(),
        };
        if changed.is_empty() { Ok(observed) } else { Err(EpochRefusal::Mismatch(EpochMismatch { observed, changed })) }
    }

    fn wire(&self) -> wire::Epochs {
        wire::Epochs {
            catalog: self.catalog,
            erasure: self.erasure,
            domains: self.domains.iter().map(|(name, epoch)| match epoch {
                DomainEpoch::Whole(epoch) => wire::Domain { name: name.to_string(), partitioned: false, epoch: *epoch, buckets: Vec::new() },
                DomainEpoch::Partitioned(buckets) => wire::Domain { name: name.to_string(), partitioned: true, epoch: 0, buckets: buckets.to_vec() },
            }).collect(),
        }
    }

    fn of_wire(epochs: wire::Epochs) -> Result<Self> {
        if epochs.domains.len() > MAX_DOMAINS {
            return Err(invalid("Structural epochs hold at most 64 domains"));
        }
        let mut domains = BTreeMap::new();
        for domain in epochs.domains {
            let epoch = match (domain.partitioned, domain.epoch, domain.buckets.len()) {
                (false, epoch, 0) => DomainEpoch::Whole(epoch),
                (true, 0, DOMAIN_BUCKETS) => DomainEpoch::Partitioned(Box::new(domain.buckets.try_into().expect("64 buckets"))),
                _ => return Err(invalid("A domain's epochs are one whole epoch or exactly 64 buckets")),
            };
            if domains.insert(DomainName::new(domain.name)?, epoch).is_some() {
                return Err(invalid("Structural epochs hold each domain once"));
            }
        }
        Ok(Self { catalog: epochs.catalog, erasure: epochs.erasure, domains })
    }
}

/// The epochs a committed change advances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StructuralMask {
    catalog: bool,
    erasure: bool,
    domains: BTreeMap<DomainName, DomainAdvance>,
}

impl StructuralMask {
    pub const CATALOG_ONLY: Self = Self { catalog: true, erasure: false, domains: BTreeMap::new() };
    pub const ERASURE_ONLY: Self = Self { catalog: false, erasure: true, domains: BTreeMap::new() };

    /// The advance of `name` alone.
    pub fn domain(name: DomainName, advance: DomainAdvance) -> Self {
        Self { catalog: false, erasure: false, domains: BTreeMap::from([(name, advance)]) }
    }

    /// The advance of every epoch `epochs` holds, every bucket of each partitioned domain.
    pub fn all_of(epochs: &StructuralEpochs) -> Self {
        Self {
            catalog: true,
            erasure: true,
            domains: epochs.domains.iter().map(|(name, epoch)| (name.clone(), DomainAdvance::all(epoch.shape()))).collect(),
        }
    }

    /// Adds the advance of `name` by `advance`.
    pub fn add(&mut self, name: &DomainName, advance: DomainAdvance) {
        match self.domains.get_mut(name) {
            Some(folded) => *folded = folded.union(advance),
            None => { self.domains.insert(name.clone(), advance); }
        }
    }

    pub fn union(mut self, other: &Self) -> Self {
        self.catalog |= other.catalog;
        self.erasure |= other.erasure;
        for (name, advance) in &other.domains {
            self.add(name, *advance);
        }
        self
    }

    pub fn is_empty(&self) -> bool { !self.catalog && !self.erasure && self.domains.is_empty() }

    pub fn catalog(&self) -> bool { self.catalog }
    pub fn erasure(&self) -> bool { self.erasure }
    pub fn domains(&self) -> impl Iterator<Item = (&DomainName, &DomainAdvance)> { self.domains.iter() }

    /// The epochs of `self` that `other` does not name.
    fn without(&self, other: &Self) -> Self {
        Self {
            catalog: self.catalog && !other.catalog,
            erasure: self.erasure && !other.erasure,
            domains: self.domains.iter().filter_map(|(name, advance)| match other.domains.get(name) {
                None => Some((name.clone(), *advance)),
                Some(folded) => advance.without(*folded).map(|fresh| (name.clone(), fresh)),
            }).collect(),
        }
    }

    fn wire(&self, version: Version) -> wire::Change {
        wire::Change {
            version: version.0,
            catalog: self.catalog,
            erasure: self.erasure,
            domains: self.domains.iter().map(|(name, advance)| match advance {
                DomainAdvance::Whole => wire::DomainChange { name: name.to_string(), partitioned: false, buckets: 0 },
                DomainAdvance::Partitioned { buckets } => wire::DomainChange { name: name.to_string(), partitioned: true, buckets: *buckets },
            }).collect(),
        }
    }

    fn of_wire(change: wire::Change) -> Result<Self> {
        let mut domains = BTreeMap::new();
        for domain in change.domains {
            let advance = match (domain.partitioned, domain.buckets) {
                (false, 0) => DomainAdvance::Whole,
                (true, buckets) if buckets != 0 => DomainAdvance::Partitioned { buckets },
                _ => return Err(invalid("A domain change advances a whole domain or at least one bucket")),
            };
            if domains.insert(DomainName::new(domain.name)?, advance).is_some() {
                return Err(invalid("A structural epoch change names each domain once"));
            }
        }
        let mask = Self { catalog: change.catalog, erasure: change.erasure, domains };
        if mask.is_empty() {
            return Err(invalid("A structural epoch change names no epoch"));
        }
        Ok(mask)
    }
}

/// One entry of an expectation: the epoch of a whole domain (no bucket) or of one bucket of a partitioned domain.
/// Without an epoch the entry observes the domain, which must still be declared, and checks nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainExpectation {
    pub domain: DomainName,
    pub bucket: Option<DomainBucket>,
    pub epoch: Option<u64>,
}

/// A caller's expectation of the structural epochs a read or a fresh write decision is judged under: each epoch it
/// names must equal the epoch in force, and each domain it names must be declared there.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpochExpectation {
    pub catalog: Option<u64>,
    pub erasure: Option<u64>,
    domains: Vec<DomainExpectation>,
}

impl EpochExpectation {
    /// An expectation of the intrinsic epochs and the domain entries, in their order; `None` when it names nothing, more
    /// than [`MAX_EXPECTED_DOMAINS`] entries, or one domain and bucket twice.
    pub fn new(catalog: Option<u64>, erasure: Option<u64>, domains: Vec<DomainExpectation>) -> Option<Self> {
        let distinct = domains.iter().map(|entry| (&entry.domain, entry.bucket)).collect::<BTreeSet<_>>().len();
        let well_formed = distinct == domains.len() && domains.len() <= MAX_EXPECTED_DOMAINS
            && (catalog.is_some() || erasure.is_some() || !domains.is_empty());
        well_formed.then_some(Self { catalog, erasure, domains })
    }

    pub fn domains(&self) -> &[DomainExpectation] { &self.domains }
}

/// The epochs a checked expectation observed: the intrinsic epochs, and one per domain entry in its order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedEpochs {
    pub catalog: u64,
    /// `None` on a database with ancestors, whose erasure epoch an ancestor's mask can change without a local commit.
    pub erasure: Option<u64>,
    /// `None` for an observe-only entry naming a domain no table declares at the cut.
    pub domains: Vec<Option<u64>>,
}

/// The epochs of an expectation that differed: the intrinsic flags and the indexes of its differing domain entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EpochChange {
    pub catalog: bool,
    pub erasure: bool,
    pub domains: Vec<u32>,
}

impl EpochChange {
    pub fn is_empty(&self) -> bool { !self.catalog && !self.erasure && self.domains.is_empty() }
}

/// Why an expectation did not hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EpochRefusal {
    /// It could not be checked: it named a domain the epochs in force do not declare, a domain in a shape it does not
    /// take, or erasure on a database with ancestors (Unsupported), or a cut the history no longer reaches
    /// (CutRetired) or the head has not applied.
    Refused(Anomaly),
    Mismatch(EpochMismatch),
}

impl EpochRefusal {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Refused(anomaly) => anomaly,
            Self::Mismatch(mismatch) => mismatch.into_anomaly(),
        }
    }
}

/// An expectation that differed from the epochs in force: what it observed, and what differed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EpochMismatch {
    pub observed: ObservedEpochs,
    pub changed: EpochChange,
}

const MISMATCH_CONTEXT: &str = "structural_epochs_mismatch";

impl EpochMismatch {
    /// The refusal of a fresh write decision whose expectation differed: it is not applied, and carries this mismatch.
    pub fn into_anomaly(self) -> Anomaly {
        let Self { observed, changed } = self;
        Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_MOVED, "The structural epochs differ from the expectation")
            .with_context(MISMATCH_CONTEXT, serde_json::json!({
                "catalog": observed.catalog, "erasure": observed.erasure, "domains": observed.domains,
                "changed_catalog": changed.catalog, "changed_erasure": changed.erasure, "changed_domains": changed.domains,
            }))
    }

    /// The mismatch [`EpochMismatch::into_anomaly`] carried, when `error` is that refusal.
    pub fn of_anomaly(error: &Anomaly) -> Option<Self> {
        if error.code != crate::errors::STRUCTURAL_EPOCHS_MOVED {
            return None;
        }
        let carried = error.context.get(MISMATCH_CONTEXT)?;
        // A JSON null is an epoch not observed.
        let optional = |value: &serde_json::Value| if value.is_null() { Some(None) } else { value.as_u64().map(Some) };
        let observed = ObservedEpochs {
            catalog: carried.get("catalog")?.as_u64()?,
            erasure: optional(carried.get("erasure")?)?,
            domains: carried.get("domains")?.as_array()?.iter().map(optional).collect::<Option<Vec<_>>>()?,
        };
        let changed = EpochChange {
            catalog: carried.get("changed_catalog")?.as_bool()?,
            erasure: carried.get("changed_erasure")?.as_bool()?,
            domains: carried.get("changed_domains")?.as_array()?.iter()
                .map(|index| index.as_u64().and_then(|index| u32::try_from(index).ok())).collect::<Option<Vec<_>>>()?,
        };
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
        Self(Arc::new(EpochLine { base_version: Version(0), head: epochs.clone(), base: epochs, changes: VecDeque::new() }))
    }

    /// The epochs at the head.
    pub fn head(&self) -> &StructuralEpochs { &self.0.head }

    /// The epochs in force at `version`; `None` when the history no longer reaches back to it. Folds the kept changes
    /// up to `version` onto one copy of the base.
    pub fn at(&self, version: Version) -> Option<StructuralEpochs> {
        let line = &self.0;
        if version < line.base_version {
            return None;
        }
        let mut epochs = line.base.clone();
        for (_, mask) in line.changes.iter().take_while(|(at, _)| *at <= version) {
            epochs.advance(mask);
        }
        Some(epochs)
    }

    /// Advances every epoch `mask` names, by a change committed at `version`. A version advances each epoch at most
    /// once: a change at the newest change's version advances only what that change did not already advance.
    /// Changes never go back in version, so one naming an earlier version than the newest joins the newest.
    pub(crate) fn advance(&mut self, version: Version, mask: StructuralMask) {
        if mask.is_empty() {
            return;
        }
        let line = Arc::make_mut(&mut self.0);
        match line.changes.back_mut() {
            Some((at, folded)) if *at >= version => {
                let fresh = mask.without(folded);
                *folded = std::mem::take(folded).union(&mask);
                line.head.advance(&fresh);
            }
            _ => {
                line.head.advance(&mask);
                line.changes.push_back((version, mask));
                if line.changes.len() > STRUCTURAL_HISTORY {
                    let (at, oldest) = line.changes.pop_front().expect("over the cap");
                    line.base.advance(&oldest);
                    line.base_version = at;
                }
            }
        }
    }

    /// Advances every epoch the head holds, by a restore committed at `version`.
    pub(crate) fn advance_all(&mut self, version: Version) {
        let mask = StructuralMask::all_of(self.head());
        self.advance(version, mask);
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
            changes: line.changes.iter().map(|(at, mask)| mask.wire(*at)).collect(),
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
        let mut head = base.clone();
        let mut newest = None;
        for change in message.changes {
            let at = Version(change.version);
            if at < base_version || newest.is_some_and(|newest| at <= newest) {
                return Err(invalid("Structural epoch changes must ascend from their base"));
            }
            newest = Some(at);
            let mask = StructuralMask::of_wire(change)?;
            if mask.domains.iter().any(|(name, advance)| head.domain(name).is_some_and(|epoch| epoch.shape() != advance.shape())) {
                return Err(invalid("A structural epoch change advances a domain in another shape"));
            }
            head.advance(&mask);
            changes.push_back((at, mask));
        }
        if head.domains.len() > MAX_DOMAINS {
            return Err(invalid("Structural epochs hold at most 64 domains"));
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

    fn name(name: &str) -> DomainName { DomainName::new(name).unwrap() }

    fn entry(domain: &str, bucket: Option<DomainBucket>, epoch: Option<u64>) -> DomainExpectation {
        DomainExpectation { domain: name(domain), bucket, epoch }
    }

    #[test]
    fn checks_refuse_undeclared_domains_and_return_the_exact_changed_entries() {
        let alice = DomainBucket::of_row(b"alice");
        let bob = (0u32..64).filter_map(DomainBucket::new).find(|bucket| *bucket != alice).unwrap();
        let epochs = StructuralEpochs::default()
            .advanced(&StructuralMask::CATALOG_ONLY.union(&StructuralMask::domain(name("grants"), DomainAdvance::bucket(alice))))
            .advanced(&StructuralMask::domain(name("control"), DomainAdvance::Whole));

        let hit = EpochExpectation::new(Some(1), None, vec![
            entry("grants", Some(alice), Some(1)), entry("grants", Some(bob), Some(0)), entry("control", None, None), entry("program", None, None),
        ]).unwrap();
        assert_eq!(epochs.check(&hit, true), Ok(ObservedEpochs { catalog: 1, erasure: Some(0), domains: vec![Some(1), Some(0), Some(1), None] }),
            "an observe-only entry of an undeclared domain observes no epoch");
        assert_eq!(epochs.check(&hit, false).unwrap().erasure, None, "a database with ancestors observes no erasure epoch");

        let stale = EpochExpectation::new(Some(0), Some(0), vec![entry("grants", Some(alice), Some(0)), entry("control", None, Some(1))]).unwrap();
        let Err(EpochRefusal::Mismatch(mismatch)) = epochs.check(&stale, true) else { panic!("a stale expectation mismatches") };
        assert_eq!(mismatch.changed, EpochChange { catalog: true, erasure: false, domains: vec![0] });
        assert_eq!(EpochMismatch::of_anomaly(&mismatch.clone().into_anomaly()), Some(mismatch));

        for unsupported in [entry("program", None, Some(0)), entry("grants", None, Some(0)), entry("control", Some(alice), None)] {
            let expected = EpochExpectation::new(None, None, vec![unsupported]).unwrap();
            let Err(EpochRefusal::Refused(refusal)) = epochs.check(&expected, true) else { panic!("no silent default") };
            assert_eq!(refusal.code, crate::errors::STRUCTURAL_EPOCHS_UNDECLARED);
        }
        assert!(EpochExpectation::new(None, None, vec![]).is_none());
        assert!(EpochExpectation::new(None, None, vec![entry("grants", Some(alice), Some(0)), entry("grants", Some(alice), Some(1))]).is_none());
    }

    #[test]
    fn the_history_answers_each_cut_with_its_own_epochs_and_retires_beyond_its_bound() -> Result<()> {
        let mut history = StructuralEpochHistory::default();
        history.advance(Version(3), StructuralMask::CATALOG_ONLY);
        history.advance(Version(3), StructuralMask::CATALOG_ONLY.union(&StructuralMask::ERASURE_ONLY));
        history.advance(Version(5), StructuralMask::domain(name("grants"), DomainAdvance::bucket(DomainBucket::new(2).unwrap())));
        history.advance_all(Version(7));
        let at = |version| history.at(Version(version)).unwrap();
        assert_eq!(at(2), StructuralEpochs::default());
        assert_eq!((at(3).catalog, at(3).erasure), (1, 1));
        assert_eq!(at(4).domain(&name("grants")), None, "undeclared before its first change");
        assert_eq!(at(7).catalog, 2);
        let DomainEpoch::Partitioned(buckets) = at(7).domain(&name("grants")).unwrap().clone() else { panic!("partitioned") };
        assert_eq!((buckets[2], buckets[3]), (2, 1), "a restore advances every bucket once");
        history.advance_all(Version(6));
        assert_eq!(history.head().catalog, 2, "a change below the newest joins it");

        for version in 8..8 + STRUCTURAL_HISTORY as u64 {
            history.advance(Version(version), StructuralMask::domain(name("control"), DomainAdvance::Whole));
        }
        assert_eq!(history.at(Version(2)), None);
        assert_eq!(history.at(Version(8)).unwrap().domain(&name("control")).and_then(DomainEpoch::whole), Some(1));
        assert_eq!(history.head().domain(&name("control")).and_then(DomainEpoch::whole), Some(STRUCTURAL_HISTORY as u64));

        let reopened: StructuralEpochHistory = Framed::encode(&history)?.into_untyped().decode()?;
        assert_eq!(reopened, history);
        assert!(Framed::encode(&StructuralEpochHistory::default()).is_err());
        Ok(())
    }
}
