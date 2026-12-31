//! The versions of a database's committed head (spec/writer.allium `TableVersions`): of the catalog, of the erases, and of each
//! table that a commit wrote.
//!
//! The head advances them as it folds each committed record, on the leader's resolve and on every replica's apply alike, and
//! its root images persist them, so they never restart from zero on a reopen, a failover or a follower.
//! A restore and a fork child's birth advance every version the head holds, because the state they start from differs from
//! every state a client observed. They start from the head and not from the restored cut, so a table that only the undone
//! interval wrote advances too. A table that the head does not hold was never written, so it is empty on both sides.
//!
//! The register keeps a bounded history of its advances, so a read at an earlier cut checks an expectation against the
//! versions in force at that cut rather than the head's.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_versions_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_versions_w41_step;
use table_versions_w41_step::{Stored, stored};

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use prost::Message;
use rtdb_storage_encoding::{coord::Version, schema::{Schema, SchemaId}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

pub use rtdb_domain::table_versions::{ObservedVersions, TableExpectation, TableVersions, VersionChange, VersionExpectation, VersionMask, VersionMismatch, VersionRefusal};

use super::{snapshot_refusal::{invalid, malformed, SNAPSHOT}, stepped_line::{Reach, SteppedLine}, value_line::ValueLine};
use crate::{
    proto::{self, table_version_history as wire},
    schemas::{TABLE_VERSIONS_ID, TABLE_VERSIONS_NAME},
};

/// The advances the history keeps beyond its base point.
pub const VERSION_HISTORY: usize = 128;

/// The register of the versions: those at the head and the bounded history of their advances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableVersionHistory(Arc<VersionLine>);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct VersionLine {
    /// The versions in force from the first cut that `changes` answers until its first change.
    base: Arc<TableVersions>,
    /// The oldest one folds into `base` when a new one needs its place.
    changes: SteppedLine<Arc<VersionMask>, VERSION_HISTORY>,
    head: TableVersions,
}

/// The versions one captured head answers for, at its own cut and at each earlier one its bounded history
/// reaches. A read keeps the view of the head that answered it, so no commit after that capture can retire its cut.
#[derive(Clone, Debug)]
pub struct TableVersionView {
    history: TableVersionHistory,
    /// Whether the head is an independent root, whose erasure version is complete: an ancestor's mask can change a
    /// descendant's without a local commit.
    independent: bool,
}

impl TableVersionView {
    pub(super) fn new(history: TableVersionHistory, independent: bool) -> Self { Self { history, independent } }

    /// Whether the bounded history has already truncated earlier changes.
    pub fn history_truncated(&self) -> bool {
        table_versions_step::truncated(self.history.0.changes.first_cut().0)
    }

    /// Checks `expected` against the versions in force at `version`, a cut this head answered ([`TableVersions::check`]).
    /// Once the history no longer reaches back to the cut, an expectation that checks a version is refused
    /// `CutRetired`, and one that only observes answers `None`: it observes no version, and nothing it named can refuse its read.
    pub fn check_at(
        &self, version: Version, expected: &VersionExpectation,
    ) -> std::result::Result<Option<ObservedVersions>, VersionRefusal> {
        match self.history.require_at(version) {
            Ok(versions) => versions.check(expected, self.independent).map(Some),
            Err(retired) => {
                // No register can check this cut. Preserve ancestry refusal before retirement.
                expected.require_complete_erasure(self.independent)?;
                if expected.checks() { Err(VersionRefusal::Refused(retired)) } else { Ok(None) }
            }
        }
    }
}

impl TableVersionHistory {
    /// A history that starts at `versions`, which a fork child takes from its parent.
    pub(crate) fn inherited(versions: TableVersions) -> Self {
        Self(Arc::new(VersionLine { head: versions.clone(), base: Arc::new(versions), changes: SteppedLine::new() }))
    }

    /// The versions at the head.
    pub fn head(&self) -> &TableVersions { &self.0.head }

    /// The owned register at an applied version, absent below the retained base.
    pub fn at(&self, version: Version) -> Option<TableVersions> {
        self.select(version).map(Cow::into_owned)
    }

    /// The captured head already folds the base and every retained change, including after decode.
    /// Only a cut before the last change can need a different register (RTDB.Read.EpochView.head_reuse, Verus area `stepped_line`).
    fn select(&self, version: Version) -> Option<Cow<'_, TableVersions>> {
        let line = &self.0;
        match line.changes.reach(version) {
            Reach::Retired => None,
            Reach::Head => Some(Cow::Borrowed(&line.head)),
            Reach::First(count) => {
                let mut versions = (*line.base).clone();
                for (_, mask) in line.changes.changes().iter().take(count) {
                    versions.advance(mask);
                }
                Some(Cow::Owned(versions))
            }
        }
    }

    /// The versions in force at `version`, refused `CutRetired` once the history no longer reaches back to it.
    pub(super) fn require_at(&self, version: Version) -> Result<Cow<'_, TableVersions>> {
        self.select(version).ok_or_else(|| Anomaly::from_code(crate::errors::TABLE_VERSIONS_RETIRED,
            "The history of the table versions no longer reaches back to this cut"))
    }

    /// Advances every version `mask` names, by a change committed at the cut `version`. A cut advances each version at most
    /// once: a change at the newest change's cut advances only what that change did not already advance.
    /// Changes never go back, so one that names an earlier cut than the newest joins the newest.
    pub(crate) fn advance(&mut self, version: Version, mask: VersionMask) {
        if !table_versions_step::mask_present(mask.is_empty()) {
            return;
        }
        let line = Arc::make_mut(&mut self.0);
        if let Some(folded) = line.changes.joined(version) {
            line.head.advance(&mask.without(folded));
            let whole = (**folded).clone().union(&mask);
            line.changes.restate(Arc::new(whole));
        } else {
            line.head.advance(&mask);
            if let Some(oldest) = line.changes.enter(version, Arc::new(mask)) {
                Arc::make_mut(&mut line.base).advance(&oldest);
            }
        }
    }

    /// Advances every version the head holds, by a restore committed at `version`.
    pub(crate) fn advance_all(&mut self, version: Version) {
        let mask = VersionMask::all_of(self.head());
        self.advance(version, mask);
    }

    fn is_genesis(&self) -> bool {
        table_versions_step::genesis(self.0.changes == SteppedLine::new(), *self.0.base == TableVersions::default())
    }

    /// Exact protobuf payload byte length produced by `<Self as Schema>::encode`, without allocating.
    /// Returns `None` at genesis (when the section is omitted from checkpoints).
    pub(crate) fn encoded_payload_len(&self) -> Option<usize> {
        if self.is_genesis() {
            return None;
        }
        use prost::encoding::{bool as proto_bool, encoded_len_varint, key_len, uint64};
        let str_len = |tag: u32, value: &str| -> usize {
            if value.is_empty() { 0 } else { key_len(tag) + encoded_len_varint(value.len() as u64) + value.len() }
        };
        let msg_len = |tag: u32, body: usize| -> usize {
            key_len(tag) + encoded_len_varint(body as u64) + body
        };
        let line = &self.0;
        let mut total = uint64::encoded_len(1, &line.changes.first_cut().0);
        let mut base_len = uint64::encoded_len(1, &line.base.catalog)
            + uint64::encoded_len(2, &line.base.erasure);
        for (table, version) in line.base.tables() {
            let entry_len = str_len(1, &table.schema) + str_len(2, &table.table) + uint64::encoded_len(3, &version);
            base_len += msg_len(3, entry_len);
        }
        total += msg_len(2, base_len);
        for (at, mask) in line.changes.changes() {
            let mut change_len = uint64::encoded_len(1, &at.0)
                + proto_bool::encoded_len(2, &mask.catalog())
                + proto_bool::encoded_len(3, &mask.erasure());
            for table in mask.tables() {
                let entry_len = str_len(1, &table.schema) + str_len(2, &table.table);
                change_len += msg_len(4, entry_len);
            }
            total += msg_len(3, change_len);
        }
        Some(total)
    }
}

fn versions_wire(versions: &TableVersions) -> wire::Versions {
    wire::Versions {
        catalog: Some(versions.catalog),
        erasure: Some(versions.erasure),
        tables: versions.tables().map(|(table, version)| wire::Table {
            schema: table.schema.to_string(), table: table.table.to_string(), version: Some(version),
        }).collect(),
    }
}

fn versions_of_wire(versions: wire::Versions) -> Result<TableVersions> {
    let mut tables = BTreeMap::new();
    for entry in versions.tables {
        let version = SNAPSHOT.required(entry.version, "the version of a table")?;
        let repeated = tables.insert(TableRef::new(entry.schema, entry.table), version).is_some();
        match stored(table_versions_step::was_written(version), repeated) {
            Stored::Unwritten => return Err(invalid("A table that no commit wrote keeps no version")),
            Stored::Repeated => return Err(invalid("The versions hold each table once")),
            Stored::Kept => {}
        }
    }
    Ok(TableVersions::new(
        SNAPSHOT.required(versions.catalog, "the version of the catalog")?, SNAPSHOT.required(versions.erasure, "the version of the erases")?, tables,
    ))
}

fn change_wire(version: Version, mask: &VersionMask) -> wire::Change {
    wire::Change {
        version: Some(version.0),
        catalog: Some(mask.catalog()),
        erasure: Some(mask.erasure()),
        tables: mask.tables().map(|table| wire::ChangedTable { schema: table.schema.to_string(), table: table.table.to_string() }).collect(),
    }
}

fn change_of_wire(change: wire::Change) -> Result<VersionMask> {
    let mut tables = BTreeSet::new();
    for entry in change.tables {
        if !tables.insert(TableRef::new(entry.schema, entry.table)) {
            return Err(invalid("A change of the versions names each table once"));
        }
    }
    let mask = VersionMask::new(
        SNAPSHOT.required(change.catalog, "whether a change advances the catalog")?,
        SNAPSHOT.required(change.erasure, "whether a change advances the erases")?, tables,
    );
    if !table_versions_step::mask_present(mask.is_empty()) {
        return Err(invalid("A change of the versions names none"));
    }
    Ok(mask)
}

impl Schema for TableVersionHistory {
    const NAME: &'static str = TABLE_VERSIONS_NAME;
    const ID: SchemaId = TABLE_VERSIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.is_genesis() {
            return Err(invalid("A history of the table versions without a change must be absent"));
        }
        let line = &self.0;
        Ok(proto::TableVersionHistory {
            base_version: Some(line.changes.first_cut().0),
            base: Some(versions_wire(&line.base)),
            changes: line.changes.changes().iter().map(|(at, mask)| change_wire(*at, mask)).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::TableVersionHistory::decode(bytes).map_err(malformed)?;
        let base = versions_of_wire(message.base.ok_or_else(|| invalid("A history of the table versions requires its base"))?)?;
        if !table_versions_step::fits_history(message.changes.len(), VERSION_HISTORY) {
            return Err(invalid("A history of the table versions keeps at most 128 changes"));
        }
        let unordered = || invalid("The changes of the versions must ascend from their base");
        let mut changes = ValueLine::new();
        let mut head = base.clone();
        for change in message.changes {
            let at = Version(SNAPSHOT.required(change.version, "the cut of a change")?);
            let mask = change_of_wire(change)?;
            head.advance(&mask);
            if !changes.enter(at, Arc::new(mask)) {
                return Err(unordered());
            }
        }
        let base_version = Version(SNAPSHOT.required(message.base_version, "the first cut of the versions")?);
        let changes = SteppedLine::restored(base_version, changes).ok_or_else(unordered)?;
        let history = Self(Arc::new(VersionLine { base: Arc::new(base), changes, head }));
        if history.is_genesis() {
            return Err(invalid("A history of the table versions without a change must be absent"));
        }
        Ok(history)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::schema::Framed;

    use super::*;

    fn table(name: &str) -> TableRef { TableRef::new("app", name) }

    #[test]
    fn restore_and_reopen_cannot_reuse_exhausted_coordinates() -> Result<()> {
        let almost = u64::MAX - 1;
        let mut history = TableVersionHistory::inherited(TableVersions::new(almost, almost, BTreeMap::from([(table("grants"), almost)])));
        history.advance_all(Version(1));
        history.advance_all(Version(2));
        let reopened: TableVersionHistory = Framed::encode(&history)?.decode()?;
        let initial = reopened.at(Version(0)).unwrap();
        let exhausted = reopened.at(Version(1)).unwrap();
        assert_eq!(reopened.head(), &exhausted);
        assert_eq!((exhausted.catalog, exhausted.erasure), (u64::MAX, u64::MAX));
        let named = |version| vec![TableExpectation { table: table("grants"), version }];
        let observe = VersionExpectation::new(None, None, named(None)).unwrap();
        assert_eq!(exhausted.check(&observe, true).unwrap().tables, [u64::MAX]);
        for expected in [
            VersionExpectation::new(Some(u64::MAX), None, vec![]),
            VersionExpectation::new(None, Some(u64::MAX), vec![]),
            VersionExpectation::new(None, None, named(Some(u64::MAX))),
        ] {
            let expected = expected.unwrap();
            assert!(matches!(initial.require(&expected, true), Err(VersionRefusal::Mismatch(_))));
            let refused = exhausted.require(&expected, true);
            assert_eq!(refused, exhausted.check(&expected, true).map(drop));
            assert!(matches!(refused, Err(VersionRefusal::Refused(error))
                if error.code == rtdb_domain::errors::TABLE_VERSIONS_EXHAUSTED));
        }
        Ok(())
    }

    #[test]
    fn the_history_answers_each_cut_with_its_own_versions_and_retires_beyond_its_bound() -> Result<()> {
        let mut history = TableVersionHistory::default();
        history.advance(Version(3), VersionMask::CATALOG_ONLY);
        history.advance(Version(3), VersionMask::CATALOG_ONLY.union(&VersionMask::ERASURE_ONLY));
        history.advance(Version(5), VersionMask::table(table("grants")));
        history.advance(Version(5), VersionMask::table(table("grants")));
        history.advance_all(Version(7));
        let at = |version| history.at(Version(version)).unwrap();
        assert_eq!(at(2), TableVersions::default());
        assert_eq!((at(3).catalog, at(3).erasure), (1, 1));
        assert_eq!((at(4).table(&table("grants")), at(5).table(&table("grants")), at(7).table(&table("grants"))), (0, 1, 2));
        assert_eq!(at(7).catalog, 2);
        history.advance_all(Version(6));
        assert_eq!(history.head().catalog, 2, "a change below the newest joins it");

        for version in 8..8 + VERSION_HISTORY as u64 {
            history.advance(Version(version), VersionMask::table(table("control")));
        }
        assert_eq!(history.at(Version(2)), None);
        assert_eq!(history.at(Version(8)).unwrap().table(&table("control")), 1);
        assert_eq!(history.head().table(&table("control")), VERSION_HISTORY as u64);

        let reopened: TableVersionHistory = Framed::encode(&history)?.decode()?;
        assert_eq!(reopened, history);
        assert_eq!(history.encoded_payload_len(), Some(Framed::encode(&history)?.bytes().len()));
        assert_eq!(TableVersionHistory::default().encoded_payload_len(), None);
        assert!(Framed::encode(&TableVersionHistory::default()).is_err());
        Ok(())
    }

    #[test]
    fn a_stored_table_is_named_once_and_with_a_version_that_a_commit_gave() {
        let stored = |versions: &[u64], changed: usize| proto::TableVersionHistory {
            base_version: Some(0),
            base: Some(wire::Versions {
                catalog: Some(0), erasure: Some(0),
                tables: versions.iter().map(|version| wire::Table { schema: "app".into(), table: "grants".into(), version: Some(*version) }).collect(),
            }),
            changes: vec![wire::Change {
                version: Some(1), catalog: Some(false), erasure: Some(false),
                tables: vec![wire::ChangedTable { schema: "app".into(), table: "grants".into() }; changed],
            }],
        }.encode_to_vec();
        assert_eq!(TableVersionHistory::try_decode(&stored(&[4], 1)).unwrap().head().table(&table("grants")), 5);
        for (versions, changed) in [(&[0][..], 1), (&[4, 4][..], 1), (&[4][..], 0), (&[4][..], 2)] {
            assert!(TableVersionHistory::try_decode(&stored(versions, changed)).is_err(), "{versions:?} {changed}");
        }
    }

    #[test]
    fn a_stored_history_holds_at_most_its_capacity() {
        let stored = |changes: u64| proto::TableVersionHistory {
            base_version: Some(0),
            base: Some(versions_wire(&TableVersions::default())),
            changes: (1..=changes).map(|at| change_wire(Version(at), &VersionMask::CATALOG_ONLY)).collect(),
        }.encode_to_vec();
        let full = TableVersionHistory::try_decode(&stored(VERSION_HISTORY as u64)).unwrap();
        assert_eq!((full.0.changes.changes().len(), full.head().catalog), (VERSION_HISTORY, VERSION_HISTORY as u64));
        assert!(TableVersionHistory::try_decode(&stored(VERSION_HISTORY as u64 + 1)).is_err());
    }

    #[test]
    fn a_change_that_lost_its_erase_flag_is_refused() {
        let mut change = change_wire(Version(1), &VersionMask::CATALOG_ONLY);
        assert!(change_of_wire(change.clone()).is_ok());
        change.erasure = None;
        assert!(change_of_wire(change).is_err());
    }

    #[test]
    fn equal_recovered_heads_separate_on_an_earlier_cut() -> Result<()> {
        let recover = |at| -> Result<TableVersionHistory> {
            let mut history = TableVersionHistory::default();
            history.advance(Version(at), VersionMask::CATALOG_ONLY);
            history.advance(Version(at), VersionMask::ERASURE_ONLY);
            Framed::encode(&history)?.decode()
        };
        let early = recover(1)?;
        let late = recover(2)?;
        let expect = VersionExpectation::new(Some(1), Some(1), Vec::new()).unwrap();
        for history in [&early, &late] {
            assert!(matches!(history.require_at(Version(2))?, Cow::Borrowed(_)));
            let view = TableVersionView::new(history.clone(), true);
            let answer = view.check_at(Version(2), &expect).unwrap().unwrap();
            assert_eq!((answer.catalog, answer.erasure), (1, Some(1)));
        }
        let early = TableVersionView::new(early, true);
        let late = TableVersionView::new(late, true);
        assert!(early.check_at(Version(1), &expect).unwrap().is_some());
        assert!(matches!(late.check_at(Version(1), &expect), Err(VersionRefusal::Mismatch(_))));
        Ok(())
    }

    #[test]
    fn one_shared_miss_does_not_make_two_views_interchangeable() {
        let mut history = TableVersionHistory::default();
        history.advance(Version(1), VersionMask::CATALOG_ONLY);
        let view = TableVersionView::new(history, true);
        let expect = |catalog| VersionExpectation::new(Some(catalog), None, Vec::new()).unwrap();
        for version in [Version(0), Version(1)] {
            assert!(matches!(view.check_at(version, &expect(2)), Err(VersionRefusal::Mismatch(_))));
        }
        assert!(matches!(view.check_at(Version(0), &expect(1)), Err(VersionRefusal::Mismatch(_))));
        assert_eq!(view.check_at(Version(1), &expect(1)).unwrap().unwrap().catalog, 1);
    }

    #[test]
    fn a_retired_cut_refuses_a_checked_version_and_answers_an_observing_one_without_versions() {
        let control = || table("control");
        let expect = |version| VersionExpectation::new(None, None, vec![TableExpectation { table: control(), version }]).unwrap();
        let advance = || VersionMask::table(control());
        let mut history = TableVersionHistory::default();
        history.advance(Version(1), advance());
        let answering = TableVersionView::new(history.clone(), true);

        for later in 1..=VERSION_HISTORY as u64 + 1 {
            history.advance(Version(1 + later), advance());
            let head = TableVersionView::new(history.clone(), true);
            let (checked, observed) = (head.check_at(Version(1), &expect(Some(1))), head.check_at(Version(1), &expect(None)).unwrap());
            if later <= VERSION_HISTORY as u64 {
                assert_eq!(checked.unwrap().unwrap().tables, [1], "{later} advances later");
                assert_eq!(observed.unwrap().tables, [1], "{later} advances later");
            } else {
                let Err(VersionRefusal::Refused(refusal)) = checked else { panic!("a retired cut refuses a checked version") };
                assert_eq!(refusal.code, crate::errors::TABLE_VERSIONS_RETIRED);
                assert_eq!(observed, None, "an observing entry checks nothing, so nothing refuses it");
            }
            // The head that answered the read keeps its cut, however many commits follow.
            assert_eq!(answering.check_at(Version(1), &expect(Some(1))).unwrap().unwrap().tables, [1]);
            assert!(matches!(answering.check_at(Version(1), &expect(Some(0))), Err(VersionRefusal::Mismatch(_))));
        }

        let erasure = VersionExpectation::new(None, Some(0), Vec::new()).unwrap();
        let descendant = TableVersionView::new(history, false);
        // The same unsupported expectation at a retired cut and at the retained head.
        for version in [Version(1), Version(VERSION_HISTORY as u64 + 2)] {
            let Err(VersionRefusal::Refused(refusal)) = descendant.check_at(version, &erasure) else {
                panic!("an ancestor's mask moves erasure")
            };
            assert_eq!(refusal.code, rtdb_domain::errors::TABLE_VERSIONS_ANCESTRY);
        }
    }
}
