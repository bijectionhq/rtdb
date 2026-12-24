//! The structural epochs a database answers and checks (spec/writer.allium `StructuralEpochs`): the intrinsic catalog and
//! erasure epochs, one epoch per declared dependency domain ([`crate::domain`]), the changes that advance them and the
//! expectations a reader or writer states over them. The persisted fold and the in-memory engine advance and check these same
//! values; each keeps them at its retained cuts in its own way.
//!
//! They are RTDB's one freshness primitive: no committed position or request header stands in for an epoch. Each
//! checked epoch is a cut view whose coordinate is the epoch ([`crate::cut_selection::select_epoch`], Lean
//! `RTDB.Read.CutView.epochSelect`, an instance of `Logkeeper.Catalog.CutView.admitted` in `RTDB.Read.EpochView`).

use std::collections::{BTreeMap, BTreeSet};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod advance_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compare_step;
#[allow(clippy::indexing_slicing, reason = "A `DomainBucket` is below `DOMAIN_BUCKETS` however it is made.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod domain_epoch;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expected;
pub use advance_step::{DomainAdvance, Entry};
use advance_step::{domain_advance, moves_catalog, moves_erasure, next_epoch};
use compare_step::all_hold;
pub use domain_epoch::DomainEpoch;
use domain_epoch::epoch_of;
use expected::in_force;
pub use expected::{DomainExpectation, EpochChange, EpochExpectation, ObservedEpochs};

use crate::{
    domain::{DomainBucket, DomainDecl, DomainName, DomainShape},
    error::Anomaly,
    lookup,
};

/// The most entries one expectation names.
pub const MAX_EXPECTED_DOMAINS: usize = 256;

impl DomainAdvance {
    pub const EVERY_BUCKET: Self = Self::Partitioned { buckets: u64::MAX };
}

/// The structural epochs in force at one cut.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StructuralEpochs {
    pub catalog: u64,
    pub erasure: u64,
    domains: BTreeMap<DomainName, DomainEpoch>,
}

impl StructuralEpochs {
    pub fn new(catalog: u64, erasure: u64, domains: BTreeMap<DomainName, DomainEpoch>) -> Self { Self { catalog, erasure, domains } }

    /// The epochs of `name`, `None` when no change has declared it by this cut.
    pub fn domain(&self, name: &DomainName) -> Option<&DomainEpoch> { lookup::at(&self.domains, name) }

    pub fn domains(&self) -> impl Iterator<Item = (&DomainName, &DomainEpoch)> { self.domains.iter() }

    /// These epochs with every epoch `mask` names advanced by one.
    pub fn advanced(&self, mask: &StructuralMask) -> Self {
        let mut next = self.clone();
        next.advance(mask);
        next
    }

    /// These epochs with every epoch they hold advanced by one: a restore's and a fork child's birth.
    pub fn advanced_all(&self) -> Self { self.advanced(&StructuralMask::all_of(self)) }

    /// Advances every epoch `mask` names by one. A domain these epochs do not hold yet starts at zero.
    pub fn advance(&mut self, mask: &StructuralMask) {
        self.catalog = next_epoch(self.catalog, mask.catalog);
        self.erasure = next_epoch(self.erasure, mask.erasure);
        for (name, advance) in &mask.domains {
            self.domains.entry(name.clone()).or_insert_with(|| DomainEpoch::zero(advance.shape())).advance(*advance);
        }
    }

    /// Admit a table declaration against retained domains and declarations in the same commit.
    pub fn admit_domain<'a>(
        &'a self, pending: impl IntoIterator<Item = &'a DomainDecl>, domain: &DomainDecl,
    ) -> crate::error::Result<()> {
        use crate::domain::MAX_DOMAINS;
        let refuse = |message: String| Anomaly::from_code(crate::errors::DOMAIN_INVALID, message);
        let mut known: BTreeMap<_, _> = self.domains().map(|(name, epoch)| (name, epoch.shape())).collect();
        for declared in pending {
            known.entry(&declared.name).or_insert(declared.shape());
        }
        match known.get(&domain.name) {
            Some(shape) if *shape != domain.shape() =>
                Err(refuse(format!("The dependency domain {} is declared with another partitioning", domain.name))),
            None if known.len() >= MAX_DOMAINS => Err(refuse(format!("A database declares at most {MAX_DOMAINS} dependency domains"))),
            _ => Ok(()),
        }
    }

    /// Whether the epoch in force is the expected one, where one is expected.
    // MAX remains observable for diagnostics, but cannot distinguish a further write.
    fn held(expected: Option<u64>, observed: u64) -> Result<bool, EpochRefusal> {
        in_force(expected, observed).ok_or_else(|| EpochRefusal::Refused(Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_EXHAUSTED,
            "A saturated structural epoch cannot certify freshness")))
    }

    /// Whether every epoch that `expected` names is the one in force: the one verdict of [`Self::require`] and [`Self::check`].
    /// It touches only the bounded requested coordinates and allocates nothing.
    fn holds(&self, expected: &EpochExpectation, complete_erasure: bool) -> Result<bool, EpochRefusal> {
        expected.require_complete_erasure(complete_erasure)?;
        let catalog = Self::held(expected.catalog, self.catalog)?;
        let erasure = Self::held(expected.erasure, self.erasure)?;
        let domains = all_hold(&expected.domains, |entry| self.coordinate(entry).map(|(_, held)| held))?;
        Ok(catalog && erasure && domains)
    }

    /// The epoch that `entry` observes, and whether it holds.
    fn coordinate(&self, entry: &DomainExpectation) -> Result<(Option<u64>, bool), EpochRefusal> {
        let unsupported = |message: String| EpochRefusal::Refused(Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_UNDECLARED, message));
        let epoch = match (self.domain(&entry.domain), entry.bucket) {
            (Some(DomainEpoch::Whole(epoch)), None) => *epoch,
            (Some(DomainEpoch::Partitioned(buckets)), Some(bucket)) => epoch_of(buckets, bucket),
            (None, _) if entry.epoch.is_none() => return Ok((None, true)),
            (None, _) => return Err(unsupported(format!("No table declares the dependency domain {} at this cut", entry.domain))),
            (Some(_), _) => return Err(unsupported(format!("The dependency domain {} takes a bucket exactly when it is partitioned", entry.domain))),
        };
        Ok((Some(epoch), Self::held(entry.epoch, epoch)?))
    }

    /// [`Self::check`] for a caller that needs no observation. A hit allocates none.
    pub fn require(&self, expected: &EpochExpectation, complete_erasure: bool) -> Result<(), EpochRefusal> {
        if self.holds(expected, complete_erasure)? { Ok(()) } else { self.check(expected, complete_erasure).map(drop) }
    }

    /// Checks `expected` against these epochs. A checked entry must name a domain declared here, and every entry must
    /// take the domain's shape (a bucket exactly for a partitioned domain), refused Unsupported otherwise; an
    /// observe-only entry naming a domain not declared here observes no epoch, explicitly. Then every epoch it names
    /// must equal its epoch here, refused [`EpochMismatch`] otherwise. A hit answers the epochs of every entry, in order.
    /// `complete_erasure` is whether this database's erasure epoch is complete (an independent root): otherwise no
    /// erasure epoch is observed, and an expectation of one is refused.
    pub fn check(&self, expected: &EpochExpectation, complete_erasure: bool) -> std::result::Result<ObservedEpochs, EpochRefusal> {
        let holds = self.holds(expected, complete_erasure)?;
        let domains = expected.domains.iter().map(|entry| self.coordinate(entry).map(|(observed, _)| observed))
            .collect::<Result<Vec<_>, _>>()?;
        let observed = ObservedEpochs { catalog: self.catalog, erasure: complete_erasure.then_some(self.erasure), domains };
        if holds { return Ok(observed); }
        let changed = expected.changes(&observed)
            .ok_or_else(|| EpochRefusal::Refused(Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_UNDECLARED,
                "An epoch observation omitted a checked coordinate")))?;
        Err(EpochRefusal::Mismatch(EpochMismatch { observed, changed }))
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

    pub fn new(catalog: bool, erasure: bool, domains: BTreeMap<DomainName, DomainAdvance>) -> Self { Self { catalog, erasure, domains } }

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

    /// Adds what one entry of a committed record advances. `gates` says that the rows of its table decide what an erase
    /// reaches, and `domain` is what the table declares.
    pub fn record(&mut self, entry: Entry, gates: bool, domain: Option<&DomainDecl>) { self.record_row(entry, gates, domain, &[], |_| None); }

    /// [`StructuralMask::record`] for an entry that names the row keyed `key`. `bucket_of` answers the bucket of a partition
    /// column's value in the image that a put leaves, and `None` where the entry leaves none.
    pub fn record_row(
        &mut self, entry: Entry, gates: bool, domain: Option<&DomainDecl>, key: &[u8], bucket_of: impl Fn(&str) -> Option<DomainBucket>,
    ) {
        self.catalog |= moves_catalog(entry);
        self.erasure |= moves_erasure(entry, gates);
        let Some(domain) = domain else { return };
        let values = domain.partition_columns().iter().map(|column| bucket_of(column).map(DomainBucket::number)).collect::<Vec<_>>();
        let partitioned = domain.shape() == DomainShape::Partitioned;
        let key = if partitioned { DomainBucket::of_row(key).number() } else { 0 };
        if let Some(advance) = domain_advance(entry, partitioned, key, &values) {
            self.add(&domain.name, advance);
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
    pub fn without(&self, other: &Self) -> Self {
        Self {
            catalog: self.catalog && !other.catalog,
            erasure: self.erasure && !other.erasure,
            domains: self.domains.iter().filter_map(|(name, advance)| match other.domains.get(name) {
                None => Some((name.clone(), *advance)),
                Some(folded) => advance.without(*folded).map(|fresh| (name.clone(), fresh)),
            }).collect(),
        }
    }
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

    /// Refuses an erasure expectation, Unsupported, on a database whose erasure epoch is not complete: an ancestor's mask
    /// can change it without a local commit, so only an independent root answers one.
    pub fn require_complete_erasure(&self, complete_erasure: bool) -> std::result::Result<(), EpochRefusal> {
        self.answerable(complete_erasure).ok_or_else(|| EpochRefusal::Refused(Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_ANCESTRY,
            "An erasure epoch expectation requires an independent root")
            .with_context("feature", serde_json::Value::String("structural-epochs.ancestor-erasure".into()))))
    }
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

#[cfg(test)]
mod tests {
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
    fn a_restore_advances_every_epoch_that_is_held() {
        let alice = DomainBucket::of_row(b"alice");
        let held = StructuralEpochs::default()
            .advanced(&StructuralMask::domain(name("grants"), DomainAdvance::bucket(alice)))
            .advanced(&StructuralMask::domain(name("control"), DomainAdvance::Whole));
        let restored = held.advanced_all();
        assert_eq!((restored.catalog, restored.erasure), (1, 1));
        assert_eq!(restored.domain(&name("control")).unwrap().whole(), Some(2));
        let grants = restored.domain(&name("grants")).unwrap();
        for bucket in (0u32..64).filter_map(DomainBucket::new) {
            assert_eq!(grants.bucket(bucket), Some(if bucket == alice { 2 } else { 1 }));
        }
    }

    #[test]
    fn only_an_independent_root_answers_an_erasure_expectation() {
        let erasure = EpochExpectation::new(None, Some(0), vec![]).unwrap();
        assert_eq!(erasure.require_complete_erasure(true), Ok(()));
        let Err(EpochRefusal::Refused(refusal)) = erasure.require_complete_erasure(false) else { panic!("an incomplete erasure epoch") };
        assert_eq!(refusal.code, crate::errors::STRUCTURAL_EPOCHS_ANCESTRY);
        assert_eq!(EpochExpectation::new(Some(0), None, vec![]).unwrap().require_complete_erasure(false), Ok(()));
    }
}
