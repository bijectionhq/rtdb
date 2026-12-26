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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod structural_epochs_step;

use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    schema::{Schema, SchemaId},
};

use rtdb_value::domain::{DOMAIN_BUCKETS, DomainName, MAX_DOMAINS};
pub use rtdb_value::epochs::{
    DomainAdvance, DomainEpoch, DomainExpectation, EpochChange, EpochExpectation, EpochMismatch, EpochRefusal, ObservedEpochs,
    StructuralEpochs, StructuralMask,
};

use super::{snapshots::{invalid, malformed, SNAPSHOT}, stepped_line::{Reach, SteppedLine}, value_line::ValueLine};
use crate::{
    proto::{self, structural_epoch_history as wire},
    schemas::{STRUCTURAL_EPOCHS_ID, STRUCTURAL_EPOCHS_NAME},
};

/// The advances the history keeps beyond its base point.
pub const STRUCTURAL_HISTORY: usize = 128;

/// The structural epochs register: the epochs at the head and the bounded history of their advances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StructuralEpochHistory(Arc<EpochLine>);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct EpochLine {
    /// The epochs in force from the first cut that `changes` answers until its first change.
    base: StructuralEpochs,
    /// The oldest one folds into `base` when a new one needs its place.
    changes: SteppedLine<StructuralMask, STRUCTURAL_HISTORY>,
    head: StructuralEpochs,
}

/// The structural epochs one captured head answers for, at its own cut and at each earlier one its bounded history
/// reaches. A read keeps the view of the head that answered it, so no commit after that capture can retire its cut.
#[derive(Clone, Debug)]
pub struct StructuralEpochView {
    history: StructuralEpochHistory,
    /// Whether the head is an independent root, whose erasure epoch is complete: an ancestor's mask can change a
    /// descendant's without a local commit.
    independent: bool,
}

impl StructuralEpochView {
    pub(super) fn new(history: StructuralEpochHistory, independent: bool) -> Self { Self { history, independent } }

    /// Whether the bounded history has already truncated earlier epoch transitions.
    pub fn history_truncated(&self) -> bool {
        structural_epochs_step::truncated(self.history.0.changes.first_cut().0)
    }

    /// Checks `expected` against the epochs in force at `version`, a cut this head answered ([`StructuralEpochs::check`]).
    /// Once the history no longer reaches back to the cut, an expectation that checks an epoch is refused `CutRetired`,
    /// and one that only observes answers `None`: it observes no epoch, and nothing it named can refuse its read.
    pub fn check_at(
        &self, version: Version, expected: &EpochExpectation,
    ) -> std::result::Result<Option<ObservedEpochs>, EpochRefusal> {
        match self.history.require_at(version) {
            Ok(epochs) => epochs.check(expected, self.independent).map(Some),
            Err(retired) => {
                // No register can check this cut. Preserve ancestry refusal before retirement.
                expected.require_complete_erasure(self.independent)?;
                if expected.checks() { Err(EpochRefusal::Refused(retired)) } else { Ok(None) }
            }
        }
    }
}

impl StructuralEpochHistory {
    /// A history that starts at `epochs`, which a fork child takes from its parent.
    pub(crate) fn inherited(epochs: StructuralEpochs) -> Self {
        Self(Arc::new(EpochLine { head: epochs.clone(), base: epochs, changes: SteppedLine::new() }))
    }

    /// The epochs at the head.
    pub fn head(&self) -> &StructuralEpochs { &self.0.head }

    /// The owned register at an applied version, absent below the retained base.
    pub fn at(&self, version: Version) -> Option<StructuralEpochs> {
        self.select(version).map(Cow::into_owned)
    }

    /// The captured head already folds the base and every retained change, including after decode.
    /// Only a cut before the last change can need a different register (RTDB.Read.EpochView.head_reuse, Verus area `stepped_line`).
    fn select(&self, version: Version) -> Option<Cow<'_, StructuralEpochs>> {
        let line = &self.0;
        match line.changes.reach(version) {
            Reach::Retired => None,
            Reach::Head => Some(Cow::Borrowed(&line.head)),
            Reach::First(count) => {
                let mut epochs = line.base.clone();
                for (_, mask) in line.changes.changes().iter().take(count) {
                    epochs.advance(mask);
                }
                Some(Cow::Owned(epochs))
            }
        }
    }

    /// The epochs in force at `version`, refused `CutRetired` once the history no longer reaches back to it.
    pub(super) fn require_at(&self, version: Version) -> Result<Cow<'_, StructuralEpochs>> {
        self.select(version).ok_or_else(|| Anomaly::from_code(crate::errors::STRUCTURAL_EPOCHS_RETIRED,
            "The structural epoch history no longer reaches back to this cut"))
    }

    /// Advances every epoch `mask` names, by a change committed at `version`. A version advances each epoch at most
    /// once: a change at the newest change's version advances only what that change did not already advance.
    /// Changes never go back in version, so one naming an earlier version than the newest joins the newest.
    pub(crate) fn advance(&mut self, version: Version, mask: StructuralMask) {
        if !structural_epochs_step::mask_present(mask.is_empty()) {
            return;
        }
        let line = Arc::make_mut(&mut self.0);
        if let Some(folded) = line.changes.joined(version) {
            line.head.advance(&mask.without(folded));
            let whole = folded.clone().union(&mask);
            line.changes.restate(whole);
        } else {
            line.head.advance(&mask);
            if let Some(oldest) = line.changes.enter(version, mask) {
                line.base.advance(&oldest);
            }
        }
    }

    /// Advances every epoch the head holds, by a restore committed at `version`.
    pub(crate) fn advance_all(&mut self, version: Version) {
        let mask = StructuralMask::all_of(self.head());
        self.advance(version, mask);
    }

    fn is_genesis(&self) -> bool {
        structural_epochs_step::genesis(self.0.changes == SteppedLine::new(), self.0.base == StructuralEpochs::default())
    }
}

fn epochs_wire(epochs: &StructuralEpochs) -> wire::Epochs {
    wire::Epochs {
        catalog: Some(epochs.catalog),
        erasure: Some(epochs.erasure),
        domains: epochs.domains().map(|(name, epoch)| match epoch {
            DomainEpoch::Whole(epoch) => wire::Domain { name: name.to_string(), partitioned: Some(false), epoch: Some(*epoch), buckets: Vec::new() },
            DomainEpoch::Partitioned(buckets) => wire::Domain { name: name.to_string(), partitioned: Some(true), epoch: None, buckets: buckets.to_vec() },
        }).collect(),
    }
}

fn domain_of_wire(domain: wire::Domain) -> Result<(DomainName, DomainEpoch)> {
    let malformed = || invalid("A domain's epochs are one whole epoch or exactly 64 buckets");
    let partitioned = SNAPSHOT.required(domain.partitioned, "the shape of a domain")?;
    let epoch = match domain.epoch {
        Some(epoch) if structural_epochs_step::whole_epoch(partitioned, domain.buckets.len()) => DomainEpoch::Whole(epoch),
        None if structural_epochs_step::bucket_epochs(partitioned, domain.buckets.len(), DOMAIN_BUCKETS) =>
            DomainEpoch::Partitioned(Box::new(domain.buckets.try_into().map_err(|_| malformed())?)),
        _ => return Err(malformed()),
    };
    Ok((DomainName::new(domain.name)?, epoch))
}

fn epochs_of_wire(epochs: wire::Epochs) -> Result<StructuralEpochs> {
    if !structural_epochs_step::fits_domains(epochs.domains.len(), MAX_DOMAINS) {
        return Err(invalid("Structural epochs hold at most 64 domains"));
    }
    let mut domains = BTreeMap::new();
    for domain in epochs.domains {
        let (name, epoch) = domain_of_wire(domain)?;
        if domains.insert(name, epoch).is_some() {
            return Err(invalid("Structural epochs hold each domain once"));
        }
    }
    Ok(StructuralEpochs::new(
        SNAPSHOT.required(epochs.catalog, "the epoch of the catalog")?, SNAPSHOT.required(epochs.erasure, "the epoch of the erases")?, domains,
    ))
}

fn change_wire(version: Version, mask: &StructuralMask) -> wire::Change {
    wire::Change {
        version: Some(version.0),
        catalog: Some(mask.catalog()),
        erasure: Some(mask.erasure()),
        domains: mask.domains().map(|(name, advance)| {
            let buckets = match advance {
                DomainAdvance::Whole => None,
                DomainAdvance::Partitioned { buckets } => Some(*buckets),
            };
            wire::DomainChange { name: name.to_string(), partitioned: Some(structural_epochs_step::wire_partition(buckets)), buckets }
        }).collect(),
    }
}

fn change_of_wire(change: wire::Change) -> Result<StructuralMask> {
    let mut domains = BTreeMap::new();
    for domain in change.domains {
        let partitioned = SNAPSHOT.required(domain.partitioned, "the shape of a changed domain")?;
        if !structural_epochs_step::change_allowed(partitioned, domain.buckets) {
            return Err(invalid("A domain change advances a whole domain or at least one bucket"));
        }
        let advance = match domain.buckets {
            None => DomainAdvance::Whole,
            Some(buckets) => DomainAdvance::Partitioned { buckets },
        };
        if domains.insert(DomainName::new(domain.name)?, advance).is_some() {
            return Err(invalid("A structural epoch change names each domain once"));
        }
    }
    let mask = StructuralMask::new(
        SNAPSHOT.required(change.catalog, "whether a change advances the catalog")?,
        SNAPSHOT.required(change.erasure, "whether a change advances the erases")?, domains,
    );
    if !structural_epochs_step::mask_present(mask.is_empty()) {
        return Err(invalid("A structural epoch change names no epoch"));
    }
    Ok(mask)
}

fn checked_change(change: wire::Change, head: &StructuralEpochs) -> Result<StructuralMask> {
    let mask = change_of_wire(change)?;
    for (name, advance) in mask.domains() {
        let same = head.domain(name).map(|epoch| epoch.shape() == advance.shape());
        if !structural_epochs_step::shape_allowed(same) {
            return Err(invalid("A structural epoch change advances a domain in another shape"));
        }
    }
    Ok(mask)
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
            base_version: Some(line.changes.first_cut().0),
            base: Some(epochs_wire(&line.base)),
            changes: line.changes.changes().iter().map(|(at, mask)| change_wire(*at, mask)).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::StructuralEpochHistory::decode(bytes).map_err(malformed)?;
        let base = epochs_of_wire(message.base.ok_or_else(|| invalid("A structural epoch history requires its base"))?)?;
        if !structural_epochs_step::fits_history(message.changes.len(), STRUCTURAL_HISTORY) {
            return Err(invalid("A structural epoch history keeps at most 128 changes"));
        }
        let unordered = || invalid("Structural epoch changes must ascend from their base");
        let mut changes = ValueLine::new();
        let mut head = base.clone();
        for change in message.changes {
            let at = Version(SNAPSHOT.required(change.version, "the version of an epoch change")?);
            let mask = checked_change(change, &head)?;
            head.advance(&mask);
            if !changes.enter(at, mask) {
                return Err(unordered());
            }
        }
        if !structural_epochs_step::fits_domains(head.domains().count(), MAX_DOMAINS) {
            return Err(invalid("Structural epochs hold at most 64 domains"));
        }
        let base_version = Version(SNAPSHOT.required(message.base_version, "the base version of the epochs")?);
        let changes = SteppedLine::restored(base_version, changes).ok_or_else(unordered)?;
        let history = Self(Arc::new(EpochLine { base, changes, head }));
        if history.is_genesis() {
            return Err(invalid("A genesis structural epoch history must be absent"));
        }
        Ok(history)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{domain::DomainBucket, schema::Framed};

    use super::*;

    fn name(name: &str) -> DomainName { DomainName::new(name).unwrap() }

    #[test]
    fn restore_and_reopen_cannot_reuse_exhausted_coordinates() -> Result<()> {
        let almost = u64::MAX - 1;
        let mut history = StructuralEpochHistory::inherited(StructuralEpochs::new(almost, almost, BTreeMap::from([
            (name("grants"), DomainEpoch::Whole(almost)),
            (name("labels"), DomainEpoch::Partitioned(Box::new([almost; DOMAIN_BUCKETS]))),
        ])));
        history.advance_all(Version(1));
        history.advance_all(Version(2));
        let reopened: StructuralEpochHistory = Framed::encode(&history)?.decode()?;
        let initial = reopened.at(Version(0)).unwrap();
        let exhausted = reopened.at(Version(1)).unwrap();
        assert_eq!(reopened.head(), &exhausted);
        assert_eq!((exhausted.catalog, exhausted.erasure), (u64::MAX, u64::MAX));
        for (domain, bucket) in [(name("grants"), None), (name("labels"), DomainBucket::new(0))] {
            let entry = DomainExpectation { domain, bucket, epoch: None };
            let observe = EpochExpectation::new(None, None, vec![entry.clone()]).unwrap();
            assert_eq!(exhausted.check(&observe, true).unwrap().domains, vec![Some(u64::MAX)]);
            for expected in [
                EpochExpectation::new(Some(u64::MAX), None, vec![]),
                EpochExpectation::new(None, Some(u64::MAX), vec![]),
                EpochExpectation::new(None, None, vec![DomainExpectation { epoch: Some(u64::MAX), ..entry }]),
            ] {
                let expected = expected.unwrap();
                assert!(matches!(initial.require(&expected, true), Err(EpochRefusal::Mismatch(_))));
                let refused = exhausted.require(&expected, true);
                assert_eq!(refused, exhausted.check(&expected, true).map(drop));
                assert!(matches!(refused, Err(EpochRefusal::Refused(error))
                    if error.code == rtdb_value::errors::STRUCTURAL_EPOCHS_EXHAUSTED));
            }
        }
        Ok(())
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

        let reopened: StructuralEpochHistory = Framed::encode(&history)?.decode()?;
        assert_eq!(reopened, history);
        assert!(Framed::encode(&StructuralEpochHistory::default()).is_err());
        Ok(())
    }

    #[test]
    fn a_stored_history_holds_at_most_its_capacity() {
        let stored = |changes: u64| proto::StructuralEpochHistory {
            base_version: Some(0),
            base: Some(epochs_wire(&StructuralEpochs::default())),
            changes: (1..=changes).map(|at| change_wire(Version(at), &StructuralMask::CATALOG_ONLY)).collect(),
        }.encode_to_vec();
        let full = StructuralEpochHistory::try_decode(&stored(STRUCTURAL_HISTORY as u64)).unwrap();
        assert_eq!((full.0.changes.changes().len(), full.head().catalog), (STRUCTURAL_HISTORY, STRUCTURAL_HISTORY as u64));
        assert!(StructuralEpochHistory::try_decode(&stored(STRUCTURAL_HISTORY as u64 + 1)).is_err());
    }

    #[test]
    fn a_change_that_lost_its_erase_flag_is_refused() {
        let mut change = change_wire(Version(1), &StructuralMask::CATALOG_ONLY);
        assert!(change_of_wire(change.clone()).is_ok());
        change.erasure = None;
        assert!(change_of_wire(change).is_err());
    }

    #[test]
    fn equal_recovered_heads_separate_on_an_earlier_cut() -> Result<()> {
        let recover = |at| -> Result<StructuralEpochHistory> {
            let mut history = StructuralEpochHistory::default();
            history.advance(Version(at), StructuralMask::CATALOG_ONLY);
            history.advance(Version(at), StructuralMask::ERASURE_ONLY);
            Framed::encode(&history)?.decode()
        };
        let early = recover(1)?;
        let late = recover(2)?;
        let expect = EpochExpectation::new(Some(1), Some(1), Vec::new()).unwrap();
        for history in [&early, &late] {
            assert!(matches!(history.require_at(Version(2))?, Cow::Borrowed(_)));
            let view = StructuralEpochView::new(history.clone(), true);
            let answer = view.check_at(Version(2), &expect).unwrap().unwrap();
            assert_eq!((answer.catalog, answer.erasure), (1, Some(1)));
        }
        let early = StructuralEpochView::new(early, true);
        let late = StructuralEpochView::new(late, true);
        assert!(early.check_at(Version(1), &expect).unwrap().is_some());
        assert!(matches!(late.check_at(Version(1), &expect), Err(EpochRefusal::Mismatch(_))));
        Ok(())
    }

    #[test]
    fn one_shared_miss_does_not_make_two_epoch_views_interchangeable() {
        let mut history = StructuralEpochHistory::default();
        history.advance(Version(1), StructuralMask::CATALOG_ONLY);
        let view = StructuralEpochView::new(history, true);
        let expect = |catalog| EpochExpectation::new(Some(catalog), None, Vec::new()).unwrap();
        for version in [Version(0), Version(1)] {
            assert!(matches!(view.check_at(version, &expect(2)), Err(EpochRefusal::Mismatch(_))));
        }
        assert!(matches!(view.check_at(Version(0), &expect(1)), Err(EpochRefusal::Mismatch(_))));
        assert_eq!(view.check_at(Version(1), &expect(1)).unwrap().unwrap().catalog, 1);
    }

    #[test]
    fn a_retired_cut_refuses_a_checked_epoch_and_answers_an_observing_one_without_epochs() {
        let control = || name("control");
        let expect = |epoch| EpochExpectation::new(None, None, vec![DomainExpectation { domain: control(), bucket: None, epoch }]).unwrap();
        let advance = || StructuralMask::domain(control(), DomainAdvance::Whole);
        let mut history = StructuralEpochHistory::default();
        history.advance(Version(1), advance());
        let answering = StructuralEpochView::new(history.clone(), true);

        for later in 1..=STRUCTURAL_HISTORY as u64 + 1 {
            history.advance(Version(1 + later), advance());
            let head = StructuralEpochView::new(history.clone(), true);
            let (checked, observed) = (head.check_at(Version(1), &expect(Some(1))), head.check_at(Version(1), &expect(None)).unwrap());
            if later <= STRUCTURAL_HISTORY as u64 {
                assert_eq!(checked.unwrap().unwrap().domains, vec![Some(1)], "{later} advances later");
                assert_eq!(observed.unwrap().domains, vec![Some(1)], "{later} advances later");
            } else {
                let Err(EpochRefusal::Refused(refusal)) = checked else { panic!("a retired cut refuses a checked epoch") };
                assert_eq!(refusal.code, crate::errors::STRUCTURAL_EPOCHS_RETIRED);
                assert_eq!(observed, None, "an observing entry checks nothing, so nothing refuses it");
            }
            // The head that answered the read keeps its cut, however many commits follow.
            assert_eq!(answering.check_at(Version(1), &expect(Some(1))).unwrap().unwrap().domains, vec![Some(1)]);
            assert!(matches!(answering.check_at(Version(1), &expect(Some(0))), Err(EpochRefusal::Mismatch(_))));
        }

        let erasure = EpochExpectation::new(None, Some(0), Vec::new()).unwrap();
        let descendant = StructuralEpochView::new(history, false);
        // The same unsupported expectation at a retired cut and at the retained head.
        for version in [Version(1), Version(STRUCTURAL_HISTORY as u64 + 2)] {
            let Err(EpochRefusal::Refused(refusal)) = descendant.check_at(version, &erasure) else {
                panic!("an ancestor's mask moves erasure")
            };
            assert_eq!(refusal.code, rtdb_value::errors::STRUCTURAL_EPOCHS_ANCESTRY);
        }
    }
}
