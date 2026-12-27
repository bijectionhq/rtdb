#[path = "fork_child_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_child_step;
use fork_child_step as step;

use std::sync::Arc;

use {rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis}, rtdb_catalog::publish::ForkEdge};

use rtdb_value::{coord::{Lsn, TimedCut as Cut, Version}, timestamp::Timestamp};

use crate::{census::{CensusHostRegister, LiveRows}, history::DbHead, meta::{Defined, HeadLimits, Map}};
use rtdb_catalog::ForkCap;

use super::{Definitions, Head, HostRegisters, IndexHead, Lineage, Retention};

use rtdb_history::basis::line_start;

/// The version frontier and line time of the root a child is born on.
#[derive(Clone, Copy)]
pub struct BirthRoot {
    pub version: Version,
    pub time: Timestamp,
}

fn cap_coordinates(ForkCap { at, position, system_time, valid_time }: ForkCap) -> step::Cap {
    (at, position, system_time.0, valid_time.map(|time| time.0))
}

impl DbHead {
    fn birth_coordinates(&self) -> Option<(u64, u64)> {
        self.birth_edge().map(|edge| (edge.through.0, edge.frontier.0))
    }

    /// Whether this database was born on the root of a parent. Its own log began at position one all the same.
    pub fn is_forked(&self) -> bool { self.birth_edge().is_some() }

    /// The version of the root this fork was born on. Its head stands there until its first commit, at position zero of its log.
    pub fn birth_root_version(&self) -> Option<Version> {
        step::root_version(self.birth_coordinates()).map(Version)
    }

    /// The version selected on the immediate parent's history line when this database was born.
    pub fn inherited_birth_version(&self) -> Option<Version> {
        step::immediate_parent(self.index.lineage.ancestors()).map(|parent| Version(parent.forked_at))
    }

    /// The last version of this line that its birth took from the parent, zero for a line of its own. A filtered birth
    /// holds its rows at the version of the root.
    pub fn inherited_through(&self) -> Version {
        match self.birth_edge() {
            Some(edge) if self.filtered_birth_census().is_some() => edge.frontier,
            Some(_) => self.inherited_birth_version().unwrap_or(Version(0)),
            None => Version(0),
        }
    }

    /// Whether `version` is that of the root this fork started from, while the fork reads only an earlier cut of its parent.
    /// The batch of that version is not in the fork's history, so its time is not the time of the version here.
    pub fn starts_below_root(&self, version: Version) -> bool {
        self.birth_root_version() == Some(version) && self.inherited_birth_version().is_some_and(|cut| cut < version)
    }

    /// Placed operations replay only this member's own line, starting at its authenticated birth cut.
    pub fn check_birth_version(&self, cut: Version) -> Result<()> {
        if let Some(birth) = self.inherited_birth_version().filter(|birth| cut < *birth) {
            return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The cut precedes the database's birth")
                .with_context("position", cut.0.into()).with_context("floor", birth.0.into()));
        }
        Ok(())
    }

    /// Re-identifies a filtered birth image for an unflushed child's declared-loss successor.
    pub(crate) fn rebase_fork_birth(&self, database: [u8; 16]) -> Result<Self> {
        let rebase = |basis: Basis| {
            let (id, position) = step::rebased(database, basis.position());
            Basis::new(id, position)
        };
        let mut next = self.clone();
        let index = next.index_mut();
        index.cut.basis = rebase(self.index.cut.basis);
        index.definitions.tables = self.index.definitions.tables.iter().map(|(table, history)| {
            let history = history.iter().map(|defined| {
                let mut defined = defined.clone();
                defined.basis = rebase(defined.basis);
                defined.carried.index_since.values_mut().for_each(|since| *since = rebase(*since));
                defined
            }).collect();
            (table.clone(), Arc::new(history))
        }).collect();
        index.definitions.typed = Default::default();
        next.with_inherited_fence_floors([])
    }

    /// A regional replacement's fold metadata at its imported birth cut, from the fold the certified image replayed to:
    /// the same database continued under `database`'s id, succeeding `predecessor`'s declared loss.
    /// It keeps its fork family's lineage id, so the inherited lineage keys still derive its iids, and everything the
    /// image's history defines at the cut: definitions, admitted schemas, census, erasure, window and pins.
    /// It drops what names the source Cell's fork family members and writers: the fork edge and ancestors, whose files
    /// the projection rewrites as `database`'s own, the source's fork pins, in-place restores and scoped holds, and the
    /// fence admissions the source's writers held. It keeps the undone intervals of those restores, which judge the
    /// receipts it carries, and the source's caps, which the projection reads the source's files under: the caller drops
    /// them ([`Self::materialized_through`]) from the fold it records once every file is rewritten.
    /// It drops the source's staged publications, as a fork's birth does. Their pages are in no image, and a publication
    /// belongs to the database it was staged in. One the source published at or below the cut keeps its receipt, a row.
    /// The signed row addresses keep the id of the database whose log signed them. No frame of `database` vouches for
    /// them: the certified image does, and the birth record names the root that holds them.
    pub fn imported_birth(&self, database: [u8; 16], predecessor: [u8; 16]) -> Result<Self> {
        let mut next = self.rebase_fork_birth(database)?;
        // A field that names an object is dropped here, or the image ships the object. A new field takes a side here.
        let IndexHead {
            cut: _, // rebased above, at the certified cut
            witness: _, // kept: the source's witnessed floor
            lineage, // rewritten: the same family, succeeding the loss
            definitions: _, // kept, rebased above
            retention, // kept but for the scoped holds, which the source's Cell granted
            admitted: _, // kept
            erasure: _, // kept: which erases the rows already reflect, and the counts of what they removed
            grouped_expiry_carries: _, // kept: summaries of rows that are gone
            text_epochs: _, // kept: the corpus is the same
            row_addresses, // kept: versions go on in the source's line, and each record names the database that signed it
            staging, // dropped: it names pages no image ships
            catalog: _, // kept: it names the source's root by digest, which nothing opens
            generation_floors: _, // kept
            global_generations: _, // kept
            owner_counters: _, // kept
            custody_edep: _, // kept
            revocations: _, // kept
            fence_floors: _, // the admissions were dropped above, the floors stay
            live: _, // kept
            limits: _, // kept: the opener sets its own
            structural_epochs: _, // kept
            decided_through: _, // kept: versions go on in the source's line
            index_rows: _, // kept: the image ships every row and every index entry that the source has
            cold_index: _, // kept: the projection reads the archive, whose objects the image must ship
            instant_series: _, // kept: the visibility index retains the inherited value directory
        } = next.index_mut();
        *lineage = Lineage {
            id: lineage.id,
            succeeds_loss: Some(predecessor),
            inherited_undone: lineage.heritable_undone(),
            inherited_restore: lineage.heritable_restore(u64::MAX),
            caps: std::mem::take(&mut lineage.caps),
            ..Lineage::genesis(database)
        };
        row_addresses.continued_after(self.index.cut.basis.database_id(), self.index.cut.basis.version())?;
        retention.scoped = Map::new();
        *staging = super::StagingRoot::EMPTY;
        Ok(next)
    }

    /// The first frame follows the version of the root the child is born on, so no version of the child names a row of its
    /// parent, though its log begins at `first` = 1. It follows every inherited cut and cap too, which a
    /// replacement keeps without an edge.
    pub fn fork_line_start(&self, first: Lsn) -> Result<Version> {
        let inherited = self.inherited_birth_version().max(self.birth_root_version());
        // Materialization can release every file cap while inherited receipts still refer to the old line.
        let markers = self.index.lineage.inherited_undone.iter().map(|span| Version(span.marker));
        let capped = self.index.lineage.fork_caps().iter().map(|cap| Version(cap.at))
            .chain(inherited).chain(markers).max();
        line_start(first.0, capped.map(|cap| cap.0)).map(Version).ok_or_else(||
            Anomaly::from_code(rtdb_history::errors::VERSION_UNMAPPED, "The birth cap has no successor version"))
    }

    /// This child without a row of the tables exempt from restores, whose definitions it keeps. No version of the parent
    /// reaches the first one of the child, so nothing that it inherited is shown at any cut.
    pub(crate) fn without_exempt_rows(&self) -> Result<Self> {
        let first = self.fork_line_start(Lsn(1))?;
        let mut next = self.clone();
        next.index_mut().definitions.empty_exempt_tables(first);
        Ok(next)
    }

    /// This child with `cap` among its fork caps (SHARD-v2 R60 P1 §4): a birth at N > 1 reads every composed file under the cap of its
    /// cut, since an owner's root holds rows above the cut even where home's image stands at it, which [`Self::fork_child`] alone
    /// would leave uncapped. A cap already held changes nothing.
    pub fn with_birth_cap(&self, cap: ForkCap) -> Self {
        let key = cap_coordinates(cap);
        if self.index.lineage.caps.births().iter().any(|held| step::same_cap(cap_coordinates(*held), key)) {
            return self.clone();
        }
        let mut next = self.clone();
        next.index_mut().lineage.caps.add_birth(cap);
        next
    }

    /// A fork child's fold metadata at the pinned root, whose log position and version are both `at`, from `parent`'s at the pinned root, as of `cut`: the
    /// parent's cut the child forks at, at or below `at`, or the root itself when `None`.
    ///
    /// The child carries what describes the rows it inherits: (1) table definitions and custody groups as they stood
    /// at the cut's system time, the custody placement high-water mark, the store history floor and last store reading, the
    /// format floor and the history window, and its lineage, so the child joins the parent's fork family.
    /// The placement high-water mark, the store floor and reading and the format floor are not versioned, so the child takes the
    /// root's: each only refuses more than the cut's would have.
    /// It starts fresh with what belongs to the parent's database id or writer epoch: (2) its head, fork edge, store-writer
    /// fences, custody transfers, scoped, Store and log holds, fork pins and its erases' deadlines.
    /// It derives (3) the ancestor and successor cursors from the parent's metadata, with the parent's cursor at the
    /// cut's position so the child applies every notice the parent wrote after the cut, including those inside the root.
    /// The child also inherits the parent's fork caps and adds its own when the cut is below the root.
    pub fn fork_child(
        parent: &DbHead, parent_id: [u8; 16], child: [u8; 16], at: u64, cut: Option<Cut>, edge: ForkEdge,
        limits: HeadLimits,
    ) -> Result<Self> {
        Self::fork_child_at_root(parent, parent_id, child, Lsn(at), BirthRoot { version: Version(at), time: parent.head().system_time }, cut, None, edge, limits)
    }

    /// Builds a fork child on the root at position `at` of the parent's log. Its head stands at the root's version and line time, on which the
    /// source image and the cut are judged too, and its edge has to name both positions of that root.
    #[allow(clippy::too_many_arguments)]
    pub fn fork_child_at_root(
        parent: &DbHead, parent_id: [u8; 16], child: [u8; 16], at: Lsn, root: BirthRoot, cut: Option<Cut>, effective_cap: Option<Timestamp>, edge: ForkEdge,
        limits: HeadLimits,
    ) -> Result<Self> {
        Self::fork_child_at_root_with_valid_time(parent, parent_id, child, at, root, cut, effective_cap, None, edge, limits)
    }

    /// [`Self::fork_child_at_root`] with an optional bitemporal `valid_time` cap.
    #[allow(clippy::too_many_arguments)]
    pub fn fork_child_at_root_with_valid_time(
        parent: &DbHead, parent_id: [u8; 16], child: [u8; 16], at: Lsn, root: BirthRoot, cut: Option<Cut>, effective_cap: Option<Timestamp>, valid_time: Option<Timestamp>, edge: ForkEdge,
        limits: HeadLimits,
    ) -> Result<Self> {
        let Head {
            index,
            rest: HostRegisters(
                CensusHostRegister {
                    history: census_registers, // (1)
                    filtered_birth: _, // (2)
                    persisted: _, // (2): the child's census pages are its own
                },
                _, // (2) the child begins with its own reservation journal
            ),
        } = parent;
        let IndexHead {
            cut: head, // (2), used to select the inherited cut when none is given
            witness, // (1): the parent's witnessed floor at the adopted root
            lineage: Lineage {
                id: lineage, // (1)
                edge: _, // (2)
                depth: fork_depth, // (1), one deeper
                succeeds_loss: _, // (2): a loss successor's own forks succeed nothing
                ancestors: _, // (3)
                caps: fork_caps, // (3)
                restores: _, // (2): the parent's restores are positions of the parent's feed
                evicted_restore: _, // (2)
                fork_pins: _, // (2)
                kept_names: _, // (2)
                inherited_undone: _, // (3): with the parent's own, they judge the receipt rows the child inherits
                inherited_restore: _, // (3): the parent's own newest one that the cut reaches comes first
            },
            definitions: Definitions {
                tables: definitions, // (1)
                changed: _, // (2)
                typed: _, // (2): the child reads the definitions that it inherits
            },
            retention: Retention {
                scoped: _, // (2)
                pins: _, // (2)
                window_micros: history_window_micros, // (1)
                raised, // (1): the inherited version line keeps the parent's raised floor
                refused: _, // (2): a fence guards the parent's own pins, which the child does not hold
                closed: _, // (2): closed tombstones guard the parent's own pins, which the child does not hold
            },
            admitted, // (1)
            text_epochs: _, // (2): a fork can cap or filter the corpus
            row_addresses, // (2): positions are receipts of the parent's feed; the child signs after the cut it inherits
            staging: _, // (2): pending publications belong to the parent
            erasure, // (2): the parent's erases before the fork are absent except for payload-free kept counts
            grouped_expiry_carries, // (2): the parent's payload-free summaries through the fork cut
            catalog: _, // (2): the child's catalog folds its own records
            owner_counters: _, // (2): the parent delivers its own; the opener gives them to the successor of its loss
            global_generations, // (1): the definitions of named globals at the selected cut
            custody_edep, // (1): the owner custody dependency history at the selected cut
            generation_floors, // (1): an older data cut cannot lower the parent's admission floor
            revocations, // The parent carries its terminal Control facts at the authenticated head.
            fence_floors, // (1): the parent's fence floors at its head, with fresh admission at birth

            live, // (1)
            limits: _, // (2)
            decided_through: _, // (2): the child has decided nothing after its birth cut
            index_rows: _, // (3): the child shares the parent's index tables, and lacks the entries that those lack
            structural_epochs, // (1): the child starts above every epoch the parent published, advanced in full
            cold_index, // (1): zero-copy inheritance of compact cold-manifest pointers; ForkCap clips inherited runs
            instant_series, // (1): zero-copy inheritance of RTDBTS04 block descriptors capped at the fork cut
        } = &**index;
        let fork_depth = fork_depth.checked_add(1).ok_or_else(fork_depth_overflow)?;
        let frontier = Basis::new(parent_id, root.version.0);
        if child == parent_id || parent.ancestors().iter().any(|ancestor| ancestor.database_id == child) {
            return Err(Anomaly::from_code(crate::errors::FORK_PAST_ROOT, "A fork cannot reuse its source history"));
        }
        if (edge.through, edge.frontier) != (at, root.version) {
            return Err(Anomaly::from_code(crate::errors::FORK_PAST_PIN, "A fork's edge must name the log position and the version of its root"));
        }
        if head.basis.order(frontier).is_none_or(std::cmp::Ordering::is_gt) {
            return Err(Anomaly::from_code(crate::errors::FORK_PAST_PIN, "The pinned fold must belong to the parent and be covered by its root"));
        }
        if let Some(cut) = cut
            && (cut.basis.order(frontier).is_none_or(std::cmp::Ordering::is_gt) || cut.system_time > root.time)
        {
            return Err(Anomaly::from_code(crate::errors::FORK_PAST_ROOT, "A fork's cut must be the parent's, at or below its basis root"));
        }
        if let Some(cut) = cut {
            parent.check_retained_version(cut.basis.version())?;
            parent.check_not_undone(cut.basis.position())?;
        }
        // A cut at the root's own head with no valid-time cap caps nothing.
        let cap = cut
            .filter(|cut| (cut.system_time, cut.basis.version()) < (root.time, root.version) || valid_time.is_some())
            .map(|cut| ForkCap {
                at: root.version.0,
                position: cut.basis.position(),
                system_time: effective_cap.unwrap_or(cut.system_time),
                valid_time,
            })
            .or_else(|| {
                valid_time.map(|vt| ForkCap {
                    at: root.version.0,
                    position: root.version.0,
                    system_time: effective_cap.unwrap_or(root.time),
                    valid_time: Some(vt),
                })
            });
        if let Some(cap) = &cap && !cold_index.lies_under(Version(cap.at)) {
            return Err(cold_index.past_marker(Version(cap.at)));
        }
        // A definition's basis only orders it against the child's own bases, which name the child's database id.
        let rebase = |basis: Basis| Basis::new(child, basis.position());
        let definitions = definitions.iter().filter_map(|(table, history)| {
            let history = history.iter().filter(|defined| cap.is_none_or(|cap| defined.line().reached_by(cap.position))).map(|defined| {
                let mut defined = Defined { basis: rebase(defined.basis), ..defined.clone() };
                defined.carried.index_since.values_mut().for_each(|since| *since = rebase(*since));
                defined
            }).collect::<Vec<_>>();
            (!history.is_empty()).then(|| (table.clone(), Arc::new(history)))
        }).collect::<Map<_, _>>();
        let selected = cut.unwrap_or(*head);
        let census_cutoff = selected.basis.position();
        let mut census_registers = census_registers.as_ref().clone();
        census_registers.rewind(Version(census_cutoff));
        let active_register = census_registers.newest();
        let live = if live.aggregate().register() == active_register {
            live.clone()
        } else {
            LiveRows::new(crate::census::CensusFold::empty(active_register.clone()))
        };
        let mut fork_caps = fork_caps.clone();
        if let Some(cap) = cap { fork_caps.add_birth(cap); }
        let fresh = DbHead::genesis(child).with_edge(edge).with_ancestors(parent_id, census_cutoff, parent);
        let Head { index: fresh, rest: HostRegisters(fresh_census, fresh_reservations) } = fresh;
        let fresh = Arc::unwrap_or_clone(fresh);
        let mut erasure_at_birth = super::Erasure::default();
        let through = (selected.system_time, selected.basis.position());
        erasure_at_birth.applied_lineage_erases = erasure.applied_lineage_erases.iter()
            .filter(|(_, reflected)| **reflected <= selected.basis.version())
            .map(|(prefix, reflected)| (*prefix, *reflected)).collect();
        erasure_at_birth.held_copies = erasure.held_copies.through(selected.basis.version());
        // The parent's partial as of the cut, own and absorbed, less what a replace carry at or below it superseded (SHARD-v2 R60
        // P1 K2): the child holds it as its own. At N = 1 nothing is absorbed or superseded, so these are the parent's own
        // entries through the cut, as before.
        erasure_at_birth.kept_counts = parent.kept_carries_as_of(through, |_, _| true).into_iter().collect();
        let index = IndexHead {
            witness: *witness,
            lineage: Lineage {
                id: *lineage, depth: fork_depth, caps: fork_caps,
                inherited_undone: index.lineage.heritable_undone(),
                inherited_restore: index.lineage.heritable_restore(selected.basis.position()), ..fresh.lineage.clone()
            },
            definitions: Definitions { tables: definitions, changed: None, ..Definitions::default() },
            admitted: admitted.clone(),
            retention: Retention { window_micros: *history_window_micros, raised: *raised, ..Retention::default() },
            erasure: erasure_at_birth,
            grouped_expiry_carries: grouped_expiry_carries.through(selected),
            global_generations: global_generations.through(selected.basis.version()),
            custody_edep: custody_edep.through(selected.basis.version()),
            live,
            structural_epochs: super::StructuralEpochHistory::inherited(structural_epochs.head().advanced_all()),
            index_rows: super::IndexRows::inherited(parent.index_rows_whole()),
            cold_index: cold_index.clone(),
            row_addresses: row_addresses.born(Version(census_cutoff))?,
            instant_series: {
                let inherited = instant_series.through(selected.basis.version())?;
                match valid_time {
                    Some(limit) => inherited.capped_valid_time(limit.0)?,
                    None => inherited,
                }
            },
            ..fresh
        };
        let rest = HostRegisters(
            CensusHostRegister { history: Arc::new(census_registers), ..fresh_census },
            fresh_reservations,
        );
        let meta = Head { index: Arc::new(index), rest }.with_limits(limits)?;
        meta.advance(Cut { basis: Basis::new(child, root.version.0), system_time: root.time })
            .map(|child| child.with_generation_floors(&generation_floors.0))
            .and_then(|child| child.with_inherited_fence_floors([&fence_floors.0]))
            .and_then(|mut child| {
                let opening = child.fork_line_start(Lsn(1))?;
                child.index_mut().revocations = revocations.inherited(opening);
                Ok(child)
            })
    }
}

pub fn fork_depth_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_DEPTH, "Fork depth exceeds its encoded range")
}

#[cfg(test)]
mod tests {
    use {
        rtdb_value::{id::TableRef, coord::Version, schema::Schema},
        rtdb_value::coord::SpaceId, rtdb_keys::names::LineageId,
    };

    use super::*;
    use crate::{history::AddressCoverage, meta::BranchTable};
    use rtdb_catalog::ForkCap;

    const PARENT: [u8; 16] = [1; 16];
    const CHILD: [u8; 16] = [2; 16];

    #[test]
    fn fork_caps_keep_the_valid_time_slot_in_positional_encoding() {
        let caps = [
            ForkCap { at: 5, position: 3, system_time: Timestamp(30), valid_time: None },
            ForkCap { at: 8, position: 6, system_time: Timestamp(60), valid_time: Some(Timestamp(40)) },
        ];
        let bytes = bincode::serialize(&caps).unwrap();
        assert_eq!(bincode::deserialize::<[ForkCap; 2]>(&bytes).unwrap(), caps);
    }

    fn timed(position: u64, time: i64) -> Cut {
        Cut { basis: Basis::new(PARENT, position), system_time: Timestamp(time) }
    }

    fn lineage(at: u64) -> ForkEdge {
        ForkEdge { predecessor: SpaceId([1; 32]), through: Lsn(at), frontier: Version(at), evidence: [7; 32] }
    }

    /// The edge to a root whose version runs ahead of its log position.
    fn offset(at: u64, version: u64) -> ForkEdge {
        ForkEdge { frontier: Version(version), ..lineage(at) }
    }

    fn parent() -> Result<DbHead> {
        let table = TableRef::new("public", "docs");
        let inventory = crate::catalog::roots::base_inventory();
        let admission = rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory)?.unwrap();
        DbHead::genesis(PARENT).advance(timed(1, 100))?
            .define(table.clone(), BranchTable { generation: 1, ..BranchTable::default() }, Timestamp::MIN)?
            .advance(timed(2, 200))?
            .define(table, BranchTable { generation: 2, ..BranchTable::default() }, Timestamp::MIN)?
            .fold_control(&crate::history::control_section(&crate::sections::HistoryWindow { micros: 5 }), 2)?
            .fold_control(&crate::history::control_section(&rtdb_history::lineage::ForkPinned::new(
                rtdb_value::coord::DatabaseId([9; 16]), rtdb_value::coord::Lsn(1), [3; 32],
            )), 2)?
            .admit_schemas(admission, &inventory)?
            .advance(timed(3, 300))
    }

    #[test]
    fn a_child_of_an_offset_root_stands_at_its_version_and_goes_on_from_there() -> Result<()> {
        let parent = parent()?;
        let root = || BirthRoot { version: Version(3), time: Timestamp(300) };
        let fork = |cut, edge| DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(1), root(), cut, None, edge, HeadLimits::default());
        let child = fork(None, offset(1, 3))?;
        assert_eq!(child.head().basis, Basis::new(CHILD, 3), "the rows of version 3 are not hidden until its first commit");
        assert_eq!((child.is_forked(), child.birth_root_version()), (true, Some(Version(3))));
        assert_eq!(child.lineage().edge(), Some(offset(1, 3)));
        let filtered = |child: DbHead| child.with_filtered_birth_census(crate::census::FilteredBirthCensus {
            position: 3, time: Timestamp(300), aggregate: parent.census_fold().aggregate().clone(),
        });
        for child in [child.clone(), filtered(child), fork(Some(timed(1, 100)), offset(1, 3))?.materialized_through(3)] {
            assert_eq!(child.fork_line_start(Lsn(1))?, Version(4), "no version of the child names a row of its parent");
        }
        let earlier = fork(Some(timed(1, 100)), offset(1, 3))?;
        assert!(earlier.starts_below_root(Version(3)) && !earlier.starts_below_root(Version(1)), "the batch of version 3 is not in its history");
        assert_eq!(earlier.materialized_through(1).lineage().fork_depth(), 1, "a log position settles no version");
        assert_eq!(earlier.materialized_through(3).lineage().fork_depth(), 0);
        for wrong in [lineage(1), lineage(3), offset(1, 2), offset(1, 4), offset(2, 3)] {
            assert_eq!(fork(None, wrong).unwrap_err().code, crate::errors::FORK_PAST_PIN);
        }
        Ok(())
    }

    #[test]
    fn birth_root_caps_a_cut_above_the_log_position_at_the_root_version() -> Result<()> {
        let parent = parent()?;
        let root = BirthRoot { version: Version(5), time: Timestamp(300) };
        let child = DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(3), root, Some(timed(4, 300)), None, offset(3, 5), HeadLimits::default())?;
        assert_eq!(child.check_birth_version(Version(3)).unwrap_err().code, crate::errors::CUT_RETIRED);
        child.check_birth_version(Version(4))?;
        assert_eq!(child.fork_caps(), [ForkCap { at: 5, position: 4, system_time: Timestamp(300), valid_time: None }]);
        Ok(())
    }

    #[test]
    fn a_fork_knows_when_its_first_version_has_no_batch_of_its_own_history() -> Result<()> {
        let parent = parent()?;
        let root = || BirthRoot { version: Version(3), time: Timestamp(300) };
        let fork = |cut| DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(3), root(), cut, None, lineage(3), HeadLimits::default());
        let earlier = fork(Some(timed(1, 100)))?;
        for child in [earlier.clone(), earlier.materialized_through(3)] {
            assert!(child.starts_below_root(child.head().basis.version()), "batch 3 of the parent is not in the fork");
            assert!(!child.starts_below_root(Version(4)), "a batch of the fork itself");
        }
        for whole in [fork(None)?, fork(Some(timed(3, 300)))?] {
            assert!(!whole.starts_below_root(whole.head().basis.version()));
        }
        assert!(!parent.starts_below_root(Version(3)));
        Ok(())
    }

    #[test]
    fn birth_root_refuses_a_cut_above_its_version() -> Result<()> {
        let parent = parent()?;
        let root = BirthRoot { version: Version(5), time: Timestamp(300) };
        let error = DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(3), root, Some(timed(6, 300)), None, offset(3, 5), HeadLimits::default())
            .unwrap_err();
        assert_eq!(error.code, crate::errors::FORK_PAST_ROOT);
        Ok(())
    }

    #[test]
    fn birth_root_accepts_a_cut_newer_than_home_and_refuses_one_past_the_line_time() -> Result<()> {
        let parent = parent()?;
        let fork = |time| DbHead::fork_child_at_root(
            &parent, PARENT, CHILD, Lsn(3), BirthRoot { version: Version(5), time: Timestamp(400) }, Some(timed(3, time)), None, offset(3, 5), HeadLimits::default(),
        );
        assert_eq!(fork(400)?.fork_caps(), [ForkCap { at: 5, position: 3, system_time: Timestamp(400), valid_time: None }]);
        assert_eq!(fork(401).unwrap_err().code, crate::errors::FORK_PAST_ROOT);
        Ok(())
    }

    #[test]
    fn birth_root_refuses_a_home_head_above_its_version() -> Result<()> {
        let parent = parent()?;
        let root = BirthRoot { version: Version(2), time: Timestamp(300) };
        let error = DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(2), root, None, None, lineage(2), HeadLimits::default()).unwrap_err();
        assert_eq!(error.code, crate::errors::FORK_PAST_PIN);
        Ok(())
    }

    /// F5-6 (Phase 5 lane 08, unrun): a fork child, and through it a declared-loss successor, and a regional replacement
    /// judge the receipts they inherit by the restores of the history they continue; nested and inherited restores survive
    /// another birth, and a filtered child, which inherits no receipt, keeps none.
    #[test]
    fn every_birth_inherits_the_undone_intervals_of_its_history() -> Result<()> {
        use crate::history::RestoreRecord;

        let restore = |position, at, previous_marker| RestoreRecord {
            position, cap: Timestamp(100 * position as i64), marker_commit: Some(Timestamp(100 * at as i64)), at, through: at - 1,
            root: [9; 32], kept: None, scope_change: None, previous_marker,
        };
        let restored = parent()?.advance(timed(7, 700))?.restored(restore(5, 10, None))?
            .advance(timed(12, 1_200))?.restored(restore(3, 13, Some(10)))?.advance(timed(14, 1_400))?;
        let undone = |meta: &DbHead| (1..=15).filter(|position| meta.receipt_undone(*position)).collect::<Vec<_>>();
        let expected = (4..=12).collect::<Vec<u64>>();
        assert_eq!(undone(&restored), expected);
        for position in [4, 10, 12] {
            let cut = timed(position, 100 * position as i64);
            let error = DbHead::fork_child(&restored, PARENT, CHILD, 14, Some(cut), lineage(14), HeadLimits::default()).unwrap_err();
            assert_eq!(error.code.name, rtdb_value::error::CUT_UNDONE);
        }

        let root = BirthRoot { version: Version(14), time: Timestamp(1_400) };
        let child = DbHead::fork_child_at_root(&restored, PARENT, CHILD, Lsn(14), root, None, None, lineage(14), HeadLimits::default())?;
        assert!(child.restores().is_empty(), "the parent's restores are no restores of the child");
        assert_eq!(undone(&child), expected);
        for (history, database) in [(&restored, PARENT), (&child, CHILD)] {
            let floors = (1..=14).filter(|floor| history.undone_floor(*floor).is_some()).collect::<Vec<_>>();
            assert_eq!(floors, expected, "the floors of every restore");
            let named = history.undone_floor(7).unwrap();
            let told = |key| named.context.get(key).and_then(|value| value.as_u64());
            assert_eq!((told("restored-marker"), told("cap-position")), (Some(13), Some(3)), "the newest restore of {database:?}");
        }
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        assert_eq!(child.inherited_file_cap(&receipts, Version(9)), None, "an inherited restore still caps no receipt file");
        assert!(child.inherited_cap(Version(9)).is_some());
        let coincident = ForkCap { at: 13, position: 3, system_time: Timestamp(300), valid_time: None };
        let capped = child.with_birth_cap(coincident);
        let reopened = DbHead::restore(&capped.snapshots()?, &crate::catalog::roots::base_inventory())?;
        assert_eq!(reopened.inherited_file_cap(&receipts, Version(9)), Some(coincident));
        let partial = reopened.materialized_through(10);
        assert_eq!(partial.inherited_file_cap(&receipts, Version(9)), Some(coincident));
        assert_eq!(partial.materialized_through(13).inherited_file_cap(&receipts, Version(9)), None);

        let imported = child.imported_birth([3; 16], CHILD)?;
        assert_eq!(undone(&imported), expected, "a replacement of a child judges by the whole history");
        assert_eq!(imported.fork_caps(), child.fork_caps(), "the projection reads the source's files under its caps");
        let materialized = imported.materialized_through(14);
        assert!(materialized.fork_caps().is_empty(), "and records none");
        let reopened = DbHead::restore(&materialized.snapshots()?, &crate::catalog::roots::base_inventory())?;
        assert_eq!(undone(&reopened), expected);
        assert_eq!(reopened.fork_line_start(Lsn(6))?, Version(14));
        assert_eq!(reopened.fork_line_start(Lsn(20))?, Version(20));

        let filtered = child.with_filtered_birth_census(crate::census::FilteredBirthCensus {
            position: 14, time: Timestamp(1_400), aggregate: restored.census_fold().aggregate().clone(),
        });
        assert_eq!(undone(&filtered), Vec::<u64>::new());
        let newest = Some(rtdb_history::basis::UndoneSpan { cap: 3, marker: 13 });
        assert_eq!(restored.inherited_restore(), None, "its own restores are not inherited");
        let filtered = DbHead::restore(&filtered.snapshots()?, &crate::catalog::roots::base_inventory())?;
        assert_eq!(filtered.inherited_restore(), newest, "a filtered child lacks what the restore undid as well");
        let grandchild = DbHead::fork_child(&filtered, CHILD, [4; 16], 14, None, lineage(14), HeadLimits::default())?;
        assert_eq!((imported.inherited_restore(), grandchild.inherited_restore()), (newest, newest));
        for (position, inherited) in [(3, newest), (2, None)] {
            let cut = timed(position, 100 * position as i64);
            let child = DbHead::fork_child_at_root(&restored, PARENT, CHILD, Lsn(14), root, Some(cut), None, lineage(14), HeadLimits::default())?;
            assert_eq!(child.inherited_restore(), inherited, "a cut at {position}");
        }
        Ok(())
    }

    /// The next transaction of `meta`, which signs one row address.
    fn signed(meta: &DbHead, at: u64) -> Result<DbHead> {
        use crate::sections::{RowAddresses, RowSlot};

        let database = meta.head().basis.database_id();
        let mut next = meta.advance(Cut { basis: Basis::new(database, at), system_time: Timestamp(100 * at as i64) })?;
        next.record_row_addresses(RowAddresses::from_local_slots(database, Version(at), vec![
            RowSlot { table: TableRef::new("public", "docs"), writer_receipt: [at as u8; 32] },
        ])?)?;
        Ok(next)
    }

    /// From which version `meta` is signed and who signed each commit it holds, after its checkpoint was opened again.
    fn signatures(meta: &DbHead) -> Result<(Option<u64>, Vec<([u8; 16], u64)>)> {
        let reopened = DbHead::restore(&meta.snapshots()?, &crate::catalog::roots::base_inventory())?;
        let index = reopened.index();
        assert_eq!(index.addresses_signed_from(), meta.index().addresses_signed_from());
        let held = index.row_addresses(Version(0)..=Version(u64::MAX));
        Ok((index.addresses_signed_from().map(|from| from.0), held.map(|commit| (commit.database(), commit.version().0)).collect()))
    }

    #[test]
    fn a_line_is_signed_from_the_first_commit_after_its_schema_is_admitted() -> Result<()> {
        let inventory = crate::catalog::roots::base_inventory();
        let admission = rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory)?.unwrap();
        assert_eq!(signatures(&DbHead::genesis(PARENT))?, (None, vec![]));
        assert_eq!(signatures(&DbHead::genesis(PARENT).admit_schemas(admission.clone(), &inventory)?)?, (Some(1), vec![]));

        let late = parent()?;
        assert_eq!(signatures(&late)?, (Some(3), vec![]), "versions 1 and 2 were committed before the admission");
        assert_eq!([2, 3].map(|first| late.index().address_coverage(Version(first))), [AddressCoverage::Missing, AddressCoverage::Whole]);
        let reflected = late.record_lineage_masks(Version(3), &[([9; 16], 1)]);
        assert_eq!([2, 3, 4].map(|first| reflected.index().address_coverage(Version(first))),
            [AddressCoverage::Missing, AddressCoverage::BesideErases, AddressCoverage::Whole], "a mask record signs nothing");
        let again = signed(&late, 4)?.admit_schemas(admission, &inventory)?;
        assert_eq!(signatures(&again)?, (Some(3), vec![(PARENT, 4)]), "a repeated admission moves nothing");
        Ok(())
    }

    #[test]
    fn a_fork_is_signed_from_the_commit_after_the_cut_it_inherits() -> Result<()> {
        const GRANDCHILD: [u8; 16] = [4; 16];
        let parent = signed(&parent()?, 4)?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 4, None, lineage(4), HeadLimits::default())?;
        assert_eq!(signatures(&child)?, (Some(5), vec![]), "it holds none of what its parent signed");
        assert_eq!(child.index().address_coverage(Version(4)), AddressCoverage::Missing, "so it cannot list the changes it inherits");
        let earlier = DbHead::fork_child(&parent, PARENT, CHILD, 4, Some(timed(3, 300)), lineage(4), HeadLimits::default())?;
        assert_eq!(signatures(&earlier)?, (Some(4), vec![]));
        assert_eq!([&parent, &child, &earlier].map(DbHead::inherited_through), [Version(0), Version(4), Version(3)]);

        let child = signed(&child, 6)?;
        assert_eq!(signatures(&child)?, (Some(5), vec![(CHILD, 6)]));
        let grandchild = DbHead::fork_child(&child, CHILD, GRANDCHILD, 6, None, lineage(6), HeadLimits::default())?;
        assert_eq!(signatures(&grandchild)?, (Some(7), vec![]));

        let mut inherited = child;
        inherited.index_mut().row_addresses = crate::history::RowAddressHistory::begun(Version(3), Version(0))?;
        let error = DbHead::restore(&inherited.snapshots()?, &crate::catalog::roots::base_inventory()).unwrap_err();
        assert_eq!(error.code, crate::errors::INVALID_FOLD, "no fork is signed from a version it inherits");
        Ok(())
    }

    #[test]
    fn a_filtered_fork_is_signed_from_the_first_commit_of_its_own() -> Result<()> {
        let parent = signed(&parent()?, 14)?;
        let root = BirthRoot { version: Version(14), time: Timestamp(1_400) };
        let whole = DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(3), root, None, None, offset(3, 14), HeadLimits::default())?;
        assert_eq!(whole.index().addresses_signed_from(), Some(Version(15)));
        let filtered = whole.with_filtered_birth_census(crate::census::FilteredBirthCensus {
            position: 14, time: Timestamp(1_400), aggregate: parent.census_fold().aggregate().clone(),
        });
        assert_eq!(filtered.index().addresses_signed_from(), Some(Version(15)), "its line goes on from the version of its root");
        assert_eq!(signatures(&filtered)?, (Some(15), vec![]));
        assert_eq!(filtered.inherited_through(), Version(14));
        Ok(())
    }

    #[test]
    fn a_replacement_keeps_what_its_source_signed_under_the_sources_id() -> Result<()> {
        const REPLACEMENT: [u8; 16] = [3; 16];
        const NEXT: [u8; 16] = [5; 16];
        let source = signed(&signed(&parent()?, 4)?, 5)?;
        let replacement = source.imported_birth(REPLACEMENT, PARENT)?.materialized_through(5);
        assert_eq!(signatures(&replacement)?, (Some(3), vec![(PARENT, 4), (PARENT, 5)]));

        let unwritten = replacement.imported_birth(NEXT, REPLACEMENT)?.sharing_imported(&[REPLACEMENT], Version(5));
        assert_eq!(signatures(&signed(&unwritten, 6)?)?, (Some(3), vec![(PARENT, 4), (PARENT, 5), (NEXT, 6)]),
            "a replacement lost before its first commit signed nothing");

        let written = signed(&replacement, 6)?;
        let next = written.imported_birth(NEXT, REPLACEMENT)?.materialized_through(6);
        assert_eq!(signatures(&next)?, (Some(3), vec![(PARENT, 4), (PARENT, 5), (REPLACEMENT, 6)]));

        let fork = DbHead::fork_child(&written, REPLACEMENT, CHILD, 6, None, lineage(6), HeadLimits::default())?;
        assert_eq!(signatures(&fork)?, (Some(7), vec![]), "a fork of a replacement starts as any fork");
        Ok(())
    }

    /// A replacement names no ancestor, so only the start tells that it holds no address below the fork of its source.
    #[test]
    fn a_replacement_of_a_fork_is_signed_from_where_the_fork_was() -> Result<()> {
        let parent = signed(&parent()?, 4)?;
        let child = signed(&DbHead::fork_child(&parent, PARENT, CHILD, 4, None, lineage(4), HeadLimits::default())?, 6)?;
        let replacement = child.imported_birth([3; 16], CHILD)?.materialized_through(6);
        assert!(replacement.ancestors().is_empty());
        assert_eq!(signatures(&replacement)?, (Some(5), vec![(CHILD, 6)]));
        assert_eq!(replacement.index().address_coverage(Version(4)), AddressCoverage::Missing);
        Ok(())
    }

    #[test]
    fn a_restore_in_place_drops_undone_addresses_and_keeps_where_the_line_is_signed_from() -> Result<()> {
        use crate::history::RestoreRecord;

        let source = signed(&signed(&parent()?, 4)?, 5)?;
        let restored = source.restored(RestoreRecord {
            position: 4, cap: Timestamp(400), marker_commit: Some(Timestamp(600)), at: 6, through: 5, root: [9; 32],
            kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(signatures(&restored)?, (Some(3), vec![(PARENT, 4)]));
        assert_eq!(signatures(&signed(&restored, 7)?)?, (Some(3), vec![(PARENT, 4), (PARENT, 7)]));
        Ok(())
    }

    /// An image ships no staging page, so a replacement that named one could neither collect its objects nor erase a unit.
    #[test]
    fn a_replacement_names_no_staged_publication_of_its_source() -> Result<()> {
        use rtdb_format::cow_page::{PageDigest, RootParts, RootRef};
        use rtdb_value::object::PhysicalObjectName;
        use crate::history::StagingRoot;

        let page = |sequence| RootRef::try_from(RootParts {
            address: PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence },
            digest: PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let mut source = parent()?;
        source.index_mut().staging = StagingRoot::new(Some(page(3)), 2048, Some(page(4)), Some(page(5)))?;
        assert_eq!(source.imported_birth([3; 16], PARENT)?.staging_root(), &StagingRoot::EMPTY);
        Ok(())
    }

    #[test]
    fn birth_root_excludes_a_definition_at_homes_head_above_the_cut() -> Result<()> {
        let late = TableRef::new("public", "late");
        let parent = parent()?.define(late.clone(), BranchTable { generation: 1, ..BranchTable::default() }, Timestamp::MIN)?;
        assert_eq!(parent.defined_at(&late), Some(parent.head().basis));

        let root = BirthRoot { version: Version(5), time: Timestamp(400) };
        let child = DbHead::fork_child_at_root(&parent, PARENT, CHILD, Lsn(2), root, Some(timed(2, 300)), None, offset(2, 5), HeadLimits::default())?;

        assert_eq!(child.defined_at(&TableRef::new("public", "docs")), Some(Basis::new(CHILD, 2)));
        assert_eq!(child.defined_at(&late), None);
        Ok(())
    }

    #[test]
    fn birth_root_preserves_the_single_shard_fork_head_and_its_bytes() -> Result<()> {
        let parent = parent()?;
        for cut in [None, Some(timed(3, 300)), Some(timed(1, 150))] {
            let aligned = DbHead::fork_child(&parent, PARENT, CHILD, 3, cut, lineage(3), HeadLimits::default())?;
            let explicit = DbHead::fork_child_at_root(
                &parent, PARENT, CHILD, Lsn(3), BirthRoot { version: Version(3), time: parent.head().system_time }, cut, None, lineage(3), HeadLimits::default(),
            )?;
            let caps = if cut == Some(timed(1, 150)) {
                vec![ForkCap { at: 3, position: 1, system_time: Timestamp(150), valid_time: None }]
            } else {
                Vec::new()
            };
            assert_eq!(aligned.fork_caps(), caps);
            assert_eq!(aligned.head(), explicit.head());
            assert_eq!(aligned.snapshots()?, explicit.snapshots()?);
            assert_eq!(aligned.snapshots()?.encode()?, explicit.snapshots()?.encode()?);
        }
        Ok(())
    }

    #[test]
    fn a_fork_child_s_line_starts_above_its_highest_birth_cap_only_once_the_cap_passes_its_first_position() {
        let cap = |at| ForkCap { at, position: 30, system_time: Timestamp(300), valid_time: None };
        assert_eq!(DbHead::genesis(CHILD).fork_line_start(Lsn(11)).unwrap(), Version(11), "a child with no cap continues at its log positions");
        assert_eq!(DbHead::genesis(CHILD).with_birth_cap(cap(10)).fork_line_start(Lsn(11)).unwrap(), Version(11), "a cap at its root's position");
        let composed = DbHead::genesis(CHILD).with_birth_cap(cap(12)).with_birth_cap(cap(40));
        assert_eq!(composed.fork_line_start(Lsn(11)).unwrap(), Version(41), "above the root of roots' version frontier");
        assert_eq!(DbHead::genesis(CHILD).with_birth_cap(cap(11)).fork_line_start(Lsn(11)).unwrap(), Version(12), "a cap at its first position");
        assert_eq!(DbHead::genesis(CHILD).with_birth_cap(cap(u64::MAX)).fork_line_start(Lsn(11)).unwrap_err().code,
            rtdb_history::errors::VERSION_UNMAPPED);
    }

    /// SHARD-v2 R60 P1 §4 (unrun): a composed birth caps every composed file at its cut even where home's image stands at the cut,
    /// which `fork_child` leaves uncapped; the cap is added once.
    #[test]
    fn a_birth_cap_is_added_once_where_the_fork_child_left_none() -> Result<()> {
        let parent = parent()?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), HeadLimits::default())?;
        let cap = ForkCap { at: 3, position: 3, system_time: Timestamp(300), valid_time: None };
        assert!(!child.fork_caps().contains(&cap), "a fork at the root's own head caps nothing");
        let capped = child.with_birth_cap(cap);
        assert_eq!(capped.fork_caps().iter().filter(|held| **held == cap).count(), 1);
        assert_eq!(capped.with_birth_cap(cap).fork_caps(), capped.fork_caps(), "a cap already held changes nothing");
        Ok(())
    }

    #[test]
    fn a_fork_child_carries_the_parents_definitions_floors_and_window_and_starts_its_own_writer_epoch_fresh() -> Result<()> {
        let parent = parent()?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), HeadLimits::default())?;
        let table = TableRef::new("public", "docs");

        assert_eq!(child.head(), Cut { basis: Basis::new(CHILD, 3), system_time: Timestamp(300) });
        assert_eq!(child.definitions().definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1),
            "a read before the fork resolves the definition the parent had then");
        assert_eq!(child.table(&table).map(|definition| definition.generation), Some(2));
        assert_eq!(child.definitions().definition(&table, Basis::new(CHILD, 1)).map(|definition| definition.generation), Some(1));
        assert_eq!(child.definitions().defined_at(&table), Some(Basis::new(CHILD, 2)));
        assert_eq!(child.admitted_schemas(), parent.admitted_schemas());
        assert_eq!(child.retention().history_window(), std::time::Duration::from_micros(5));
        assert_eq!(child.lineage().edge(), Some(lineage(3)));
        assert_eq!(child.lineage().id(), LineageId(PARENT), "a fork child joins its parent's fork family");
        assert_eq!(child.lineage().ancestors(), [rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 3 }]);

        assert_eq!(child.lineage().fork_pins.fork_pins().count(), 0);
        assert_eq!(child.definitions().changed_catalog(), None);
        Ok(())
    }


    #[test]
    fn a_fork_child_holds_none_of_its_parents_feed_holds() -> Result<()> {
        let hold = crate::sections::HistoryPin {
            name: "feed".into(), time: 200, expires: 10_000, after: Some(Version(2)), original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        let parent = parent()?.fold_control(&crate::history::control_section(&hold), 3)?;
        assert!(parent.pin("feed").is_some_and(|held| held.after == Some(2)));
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), HeadLimits::default())?;
        assert_eq!(child.pin("feed"), None);
        assert_eq!(child.pins().count(), 0);
        assert_eq!(child.oldest_pin(), None, "nothing holds the child's floor for the parent's hold");
        Ok(())
    }

    #[test]
    fn materialization_closes_the_active_edge_and_a_later_fork_starts_from_depth_one() -> Result<()> {
        let mut meta = parent()?;
        for depth in 1..=12 {
            meta = DbHead::fork_child(&meta, meta.head().basis.database_id(), [depth as u8 + 1; 16], 3, None, lineage(3), HeadLimits::default())?;
            assert_eq!(meta.lineage().fork_depth(), depth);
        }
        let materialized = |at| crate::history::control_section(&rtdb_history::lineage::ForkMaterialized { at: Version(at) });
        let partial = meta.fold_control(&materialized(2), 4)?;
        assert_eq!(partial.lineage().fork_depth(), 12);
        let rerooted = meta.fold_control(&materialized(3), 4)?;
        assert_eq!(rerooted.lineage().fork_depth(), 0);
        assert_eq!(rerooted.lineage().edge(), None);
        assert_eq!(rerooted.lineage().birth_edge(), Some(lineage(3)));
        let fork = DbHead::fork_child(&rerooted, rerooted.head().basis.database_id(), [14; 16], 3, None, lineage(3), HeadLimits::default())?;
        assert_eq!(fork.lineage().fork_depth(), 1);
        Ok(())
    }

    #[test]
    fn a_pinned_root_whose_fold_runs_past_the_pin_is_refused() -> Result<()> {
        let refused = DbHead::fork_child(&parent()?, PARENT, CHILD, 2, None, lineage(2), HeadLimits::default()).unwrap_err();
        assert_eq!(refused.code.name, "rtdb/fork-past-pin");
        Ok(())
    }

    #[test]
    fn a_fork_at_an_exact_tied_cut_keeps_only_the_definitions_through_its_version() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let parent = DbHead::genesis(PARENT)
            .advance(timed(1, 100))?.define(table.clone(), BranchTable { generation: 1, ..BranchTable::default() }, Timestamp::MIN)?
            .advance(timed(2, 100))?.define(table.clone(), BranchTable { generation: 2, ..BranchTable::default() }, Timestamp::MIN)?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 2, Some(timed(1, 100)), lineage(2), HeadLimits::default())?;
        assert_eq!(child.table(&table).map(|row| row.generation), Some(1));
        assert_eq!(child.lineage().inherited_cap(Version(2)),
            Some(ForkCap { at: 2, position: 1, system_time: Timestamp(100), valid_time: None }));
        Ok(())
    }

    #[test]
    fn a_drop_that_a_restore_undoes_or_a_fork_precedes_hides_no_row() -> Result<()> {
        use crate::history::RestoreRecord;

        let table = TableRef::new("public", "docs");
        let define = |head: DbHead, dropped| {
            head.define(table.clone(), BranchTable { generation: 5, dropped, ..BranchTable::default() }, Timestamp::MIN)
        };
        let dropped = define(parent()?.advance(timed(5, 500))?, true)?;
        let again = define(dropped.advance(timed(6, 600))?, false)?;
        assert_eq!(again.shown_from(&table, Version(6)), 5);
        for head in [dropped, again] {
            let at = head.head().basis.position();
            let restored = head.restored(RestoreRecord {
                position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(800)), at: 8, through: 7,
                root: [9; 32], kept: None, scope_change: None, previous_marker: None,
            })?.advance(timed(9, 900))?;
            assert_eq!(restored.shown_from(&table, Version(9)), 2, "the drop at 5 was undone");
            let child = DbHead::fork_child(&head, PARENT, CHILD, at, Some(timed(3, 300)), lineage(at), HeadLimits::default())?;
            assert_eq!(child.advance(Cut { basis: Basis::new(CHILD, 9), system_time: Timestamp(900) })?.shown_from(&table, Version(9)), 2);
        }
        Ok(())
    }

    #[test]
    fn a_restore_caps_no_file_of_an_exempt_table_and_a_branch_shows_no_row_of_it() -> Result<()> {
        use crate::history::RestoreRecord;

        let (docs, ledger) = (TableRef::new("public", "docs"), TableRef::new("public", "ledger"));
        let head = parent()?
            .define(ledger.clone(), BranchTable { generation: 3, rewind_exempt: true, ..BranchTable::default() }, Timestamp::MIN)?
            .advance(timed(4, 400))?.advance(timed(5, 500))?;
        let restore = |position: u64| head.clone().restored(RestoreRecord {
            position, cap: Timestamp(position as i64 * 100), marker_commit: Some(Timestamp(800)), at: 8, through: 7,
            root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        });
        assert_eq!(restore(2).unwrap_err().code, rtdb_history::errors::RESTORE_EXEMPT_DEFINITION, "its rows would outlive their schema");
        let restored = restore(4)?;
        assert!(restored.inherited_file_cap(&docs, Version(5)).is_some());
        assert_eq!(restored.inherited_file_cap(&ledger, Version(5)), None, "a row above the cut stays");

        let child = DbHead::fork_child(&head, PARENT, CHILD, 5, Some(timed(4, 400)), lineage(5), HeadLimits::default())?;
        let first = child.fork_line_start(Lsn(1))?;
        let branch = child.without_exempt_rows()?;
        let inventory = crate::catalog::roots::base_inventory();
        for branch in [branch.clone(), DbHead::restore(&branch.snapshots()?, &inventory)?] {
            assert!(branch.rewind_exempt(&ledger));
            assert_eq!(branch.table(&ledger).map(|table| table.generation), Some(first.0));
            assert_eq!(branch.table(&docs).map(|table| table.generation), Some(2));
        }
        assert_eq!(child.table(&ledger).map(|table| table.generation), Some(3), "a successor after a declared loss keeps the rows");
        Ok(())
    }

    #[test]
    fn a_fork_cannot_inherit_an_exact_version_retired_at_the_same_time() -> Result<()> {
        let raise = crate::history::control_section(&crate::sections::HistoryFloorRaised { position: Version(2), time: 100 });
        let parent = DbHead::genesis(PARENT)
            .advance(timed(1, 100))?.advance(timed(2, 100))?.fold_control(&raise, 3)?;
        let fork = |position| DbHead::fork_child(&parent, PARENT, CHILD, 2, Some(timed(position, 100)), lineage(2), HeadLimits::default());
        assert_eq!(fork(1).unwrap_err().code, crate::errors::CUT_RETIRED);
        let child = fork(2)?;
        let inventory = crate::catalog::roots::base_inventory();
        for head in [child.clone(), DbHead::restore(&child.snapshots()?, &inventory)?] {
            assert!(head.check_retained_version(Version(2)).is_ok());
            assert_eq!(head.check_retained_version(Version(1)).unwrap_err().code, crate::errors::CUT_RETIRED);
        }
        Ok(())
    }

    #[test]
    fn a_fork_at_a_cut_below_its_root_takes_definitions_as_of_the_cut_and_caps_what_it_inherits() -> Result<()> {
        let parent = parent()?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), HeadLimits::default())?;
        let table = TableRef::new("public", "docs");

        assert_eq!(child.head(), Cut { basis: Basis::new(CHILD, 3), system_time: Timestamp(300) }, "the child continues from the root");
        assert_eq!(child.table(&table).map(|definition| definition.generation), Some(1), "a DDL after the cut does not reach the child");
        assert_eq!(child.lineage().fork_caps(), [ForkCap { at: 3, position: 1, system_time: Timestamp(150), valid_time: None }]);
        assert_eq!(child.lineage().inherited_cap(Version(3)), Some(ForkCap { at: 3, position: 1, system_time: Timestamp(150), valid_time: None }), "a file the root holds is capped at the cut");
        assert_eq!(child.lineage().inherited_cap(Version(4)), None, "a file the child admits is its own");
        assert_eq!(child.lineage().ancestors(), [rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 1 }]);
        assert_eq!(child.retention().history_window(), parent.retention().history_window());
        let materialized = child.materialized_through(3);
        assert_eq!(materialized.lineage().fork_caps(), []);
        assert_eq!(materialized.lineage().fork_depth(), 0, "materializing through the birth edge resets fork depth to zero");
        assert_eq!(materialized.lineage().edge(), None);
        assert_eq!(materialized.lineage().birth_edge(), Some(lineage(3)));
        Ok(())
    }

    #[test]
    fn a_fork_at_the_roots_own_head_caps_nothing() -> Result<()> {
        let child = DbHead::fork_child(&parent()?, PARENT, CHILD, 3, Some(timed(3, 300)), lineage(3), HeadLimits::default())?;
        assert_eq!(child.lineage().fork_caps(), []);
        Ok(())
    }


    #[test]
    fn a_cut_above_the_root_or_of_another_database_id_is_refused() -> Result<()> {
        let parent = parent()?;
        let foreign = Cut { basis: Basis::new([3; 16], 3), system_time: Timestamp(300) };
        for cut in [None, Some(foreign)] {
            let refused = DbHead::fork_child(&parent, [3; 16], CHILD, 3, cut, lineage(3), HeadLimits::default()).unwrap_err();
            assert_eq!(refused.code.name, "rtdb/fork-past-pin");
        }
        assert!(DbHead::fork_child(&parent, PARENT, PARENT, 3, None, lineage(3), HeadLimits::default()).is_err());
        for cut in [timed(4, 300), Cut { basis: Basis::new(CHILD, 1), system_time: Timestamp(100) }, timed(2, 301)] {
            let refused = DbHead::fork_child(&parent, PARENT, CHILD, 3, Some(cut), lineage(3), HeadLimits::default()).unwrap_err();
            assert_eq!(refused.code.name, "rtdb/fork-past-root");
        }
        Ok(())
    }

    #[test]
    fn a_fork_child_inherits_the_census_register_in_force_at_its_fork_cut() -> Result<()> {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }])?;
        let parent = DbHead::genesis(PARENT)
            .with_census_register(r1.clone())
            .advance(timed(1, 100))?
            .with_edited_census(2, crate::census::CensusFold::empty(r2.clone()))?
            .advance(timed(3, 300))?;

        let at_head = DbHead::fork_child(&parent, PARENT, CHILD, 3, None, lineage(3), HeadLimits::default())?;
        assert_eq!(at_head.census_register(), &r2);
        assert_eq!(at_head.census_register_at(1), &r1);
        assert_eq!(at_head.census_register_at(2), &r2);

        let before_edit = DbHead::fork_child(&parent, PARENT, CHILD, 3, Some(timed(1, 100)), lineage(3), HeadLimits::default())?;
        assert_eq!(before_edit.census_register(), &r1);
        assert_eq!(before_edit.census_register().digest(), r1.digest());
        assert_eq!(before_edit.census_register_at(1), &r1);
        Ok(())
    }

    #[test]
    fn a_grandchild_of_a_capped_child_keeps_the_childs_cap_beside_its_own() -> Result<()> {
        const GRANDCHILD: [u8; 16] = [3; 16];
        let child = DbHead::fork_child(&parent()?, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), HeadLimits::default())?
            .advance(Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) })?
            .advance(Cut { basis: Basis::new(CHILD, 5), system_time: Timestamp(500) })?;
        let cut = Cut { basis: Basis::new(CHILD, 4), system_time: Timestamp(400) };
        assert!(DbHead::fork_child(&child, CHILD, PARENT, 5, Some(cut), lineage(5), HeadLimits::default()).is_err());
        let grandchild = DbHead::fork_child(&child, CHILD, GRANDCHILD, 5, Some(cut), lineage(5), HeadLimits::default())?;
        assert_eq!(grandchild.lineage().fork_caps(), [
            ForkCap { at: 3, position: 1, system_time: Timestamp(150), valid_time: None }, ForkCap { at: 5, position: 4, system_time: Timestamp(400), valid_time: None },
        ]);
        assert_eq!(grandchild.lineage().inherited_cap(Version(2)), Some(ForkCap { at: 3, position: 1, system_time: Timestamp(150), valid_time: None }), "a file from the grandparent keeps the lower cap");
        assert_eq!(grandchild.lineage().inherited_cap(Version(4)), Some(ForkCap { at: 5, position: 4, system_time: Timestamp(400), valid_time: None }), "a file the child admitted takes the grandchild's");
        assert_eq!(grandchild.lineage().inherited_cap(Version(6)), None);
        assert_eq!(grandchild.lineage().id(), LineageId(PARENT), "every generation of forks shares the founder's lineage");
        assert_eq!(grandchild.lineage().ancestors(), [
            rtdb_fold_core::ancestry::Ancestor { database_id: CHILD, forked_at: 4 },
            rtdb_fold_core::ancestry::Ancestor { database_id: PARENT, forked_at: 1 },
        ]);
        Ok(())
    }

    #[test]
    fn a_fork_inherits_through_the_lost_databases_that_never_flushed() -> Result<()> {
        use rtdb_fold_core::{ancestry::Ancestor, erasure::{EraseMark, LedgerBoundary, LedgerTarget, Slot}};
        const LOST: [u8; 16] = [3; 16];
        const AGAIN: [u8; 16] = [4; 16];
        const GRANDCHILD: [u8; 16] = [5; 16];
        let birth = DbHead::fork_child(&parent()?, PARENT, CHILD, 3, Some(timed(1, 150)), lineage(3), HeadLimits::default())?;
        let child = birth.clone().succeeding_loss(AGAIN).inheriting_losses(&[AGAIN, LOST]);
        let at = |database_id, forked_at| Ancestor { database_id, forked_at };
        assert_eq!(child.ancestors(), [at(AGAIN, 1), at(LOST, 1), at(PARENT, 1)]);
        assert_eq!(child.inherited_birth_version(), birth.inherited_birth_version(), "a loss moves no birth cut");

        let source = |version, time| EraseMark { time: Timestamp(time), version, ordinal: 0 };
        let exact = |version, time| LedgerBoundary {
            issuer: LOST, version: Version(5), time: Timestamp(500), target: LedgerTarget::Exact(std::sync::Arc::new([source(version, time)])),
        };
        assert_eq!(child.ledger_erase_slot(&exact(1, 100), source(1, 100)), Some(Slot::Tombstone), "a version it inherited");
        assert_eq!(birth.ledger_erase_slot(&exact(1, 100), source(1, 100)), None, "an unnamed issuer shares no version");
        assert_eq!(child.ledger_erase_slot(&exact(4, 400), source(4, 400)), None,
            "the lost line's version 4 is another version than this line's");

        let grandchild = DbHead::fork_child(&child, CHILD, GRANDCHILD, 3, None, lineage(3), HeadLimits::default())?;
        assert_eq!(grandchild.ancestors(), [at(CHILD, 3), at(AGAIN, 1), at(LOST, 1), at(PARENT, 1)]);
        assert_eq!(grandchild.shared_ancestor_through(LOST), Some(1));
        Ok(())
    }

    #[test]
    fn a_tied_erase_above_the_fork_cut_uses_its_receiving_reflection() -> Result<()> {
        let parent = DbHead::genesis(PARENT).advance(timed(1, 100))?.advance(timed(2, 100))?;
        let child = DbHead::fork_child(&parent, PARENT, CHILD, 2, Some(timed(1, 100)), lineage(2), HeadLimits::default())?
            .record_lineage_masks(Version(4), &[(PARENT, 2)]);
        assert_eq!(child.shared_ancestor_through(PARENT), Some(1));
        assert_eq!(child.erase_on_history(PARENT, 2), Some(Version(4)));
        Ok(())
    }
}
