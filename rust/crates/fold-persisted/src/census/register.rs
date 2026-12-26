//! The census register a database head composes in its host registers (Pass B §3.4, TB-37; DEVIATIONS 1 and 2): the
//! declaration history, a filtered fork's birth census and the persisted census pages that hold the rows. Its tallies
//! are the entry's index fold's: the [`crate::history::IndexHead`] owns the live rows ([`super::LiveRows`]), which the
//! fold driver recounts under a new declaration and installs ([`crate::history::DbHead::with_live`]). A register
//! whose newest declaration the live rows are not yet counted under refuses to snapshot, and a snapshot restored over
//! live rows counted under another declaration is refused.

use rtdb_value::coord::Version;
use std::sync::Arc;

use prost::Message;
use rtdb_format::census::CensusRegister;
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_history::{Register, Section, SectionFamily};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::{Aggregate, CounterTotal, FilteredBirthCensus, GroupTotals, Moment, Totals};
use crate::{
    history::{IndexHead, declared_line::{DeclaredLine, PastCut}},
    proto,
    schemas::{CENSUS_FOLD_SNAPSHOT_ID, CENSUS_FOLD_SNAPSHOT_NAME},
    sections::{
        CensusRegisterEdit, CensusSnapshot, PersistedCensus, declaration_from_proto, declaration_to_proto,
        persisted_from_proto, persisted_to_proto,
    },
};

#[path = "register_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_step;

use register_step::{EntryStart, StoredCounter, StoredTotals};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CensusHostRegister {
    pub(crate) history: Arc<DeclaredLine<CensusRegister>>,
    pub(crate) filtered_birth: Option<Arc<FilteredBirthCensus>>,
    pub(crate) persisted: Vec<PersistedCensus>,
}

impl Default for CensusHostRegister {
    /// A database's census before any declaration: the ungrouped register, in force from genesis.
    fn default() -> Self {
        Self {
            history: Self::from_birth(CensusRegister::ungrouped()),
            filtered_birth: None,
            persisted: Vec::new(),
        }
    }
}

impl CensusHostRegister {
    /// The history in which `register` alone is in force, from genesis on.
    pub(crate) fn from_birth(register: CensusRegister) -> Arc<DeclaredLine<CensusRegister>> {
        Arc::new(DeclaredLine::starting(Version(0), Timestamp::MIN, register))
    }

    /// The declaration in force at the head: the newest of the history.
    pub fn register(&self) -> &CensusRegister { self.history.newest() }

    /// The declaration in force at log position `position`; the oldest before it.
    pub fn register_at(&self, position: u64) -> &CensusRegister { self.history.at(Version(position)) }

    /// Every declaration of the history, oldest first.
    pub(crate) fn declarations(&self) -> impl Iterator<Item = &CensusRegister> {
        std::iter::once(&self.history.first().value)
            .chain(self.history.replacing().iter().map(|(_, (_, register))| register))
    }

    pub fn filtered_birth(&self) -> Option<&FilteredBirthCensus> { self.filtered_birth.as_deref() }

    /// The persisted census pages that hold the rows, one per shard.
    pub fn persisted(&self) -> &[PersistedCensus] { &self.persisted }

    /// Refuses unless `index`'s live rows are counted under the declaration in force at the head.
    pub(crate) fn require_counted(&self, index: &IndexHead) -> Result<()> {
        if index.live().aggregate().register() != self.register() {
            return Err(register_mismatch());
        }
        Ok(())
    }

    /// This register with a filtered fork's birth census.
    pub fn with_filtered_birth(mut self, census: FilteredBirthCensus) -> Self {
        self.filtered_birth = Some(Arc::new(census));
        self
    }

    /// Drops what no read at or above `floor` needs: each declaration whose successor came before the floor, and the
    /// declaration a filtered birth below the floor was counted under. So a replaced declaration leaves as the floor
    /// passes the edit that replaced it, without another edit. An edit is never older than the floor then in force.
    /// `RTDB.Erase.DeclarationHistory.a_readable_cut_keeps_its_declaration` proves that no such read changes.
    pub(crate) fn forget_below(&mut self, floor: Timestamp) {
        if register_step::forgets_any(self.history.superseded(floor)) { Arc::make_mut(&mut self.history).forget_below(floor); }
        // The birth's position stays: the version line of the fork starts after it.
        if let Some(birth) = self.filtered_birth.as_mut().filter(|birth| birth.time < floor) {
            Arc::make_mut(birth).aggregate = Aggregate::empty(CensusRegister::ungrouped());
        }
    }

    /// Folds a declaration edit at the head cut: it names the declaration it replaces, and is in force from the edit's
    /// position on. An edit at the position of the newest entry replaces it.
    fn edit(&mut self, edit: CensusRegisterEdit, at: u64, time: Timestamp) -> Result<()> {
        if !register_step::names_replaced(edit.previous, self.register().version()) { return Err(register_mismatch()); }
        self.declare(at, time, edit.declaration)
    }

    /// Puts `register` in force from position `at` on. Refuses a position below that of the newest declaration.
    pub(crate) fn declare(&mut self, at: u64, time: Timestamp, register: CensusRegister) -> Result<()> {
        Arc::make_mut(&mut self.history).set(Version(at), time, register).map_err(late)
    }
}

impl Register<IndexHead> for CensusHostRegister {
    const FAMILIES: &'static [&'static str] = &[CensusRegisterEdit::NAME, CensusSnapshot::NAME];
    const SNAPSHOT: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;

    fn fold(&self, section: &Section, index: &IndexHead) -> Result<Self> {
        let mut next = self.clone();
        match SectionFamily::of(section.family()) {
            Some(SectionFamily::CensusRegisterEdit) => {
                let cut = index.cut();
                next.edit(section.decode()?, cut.basis.position(), cut.system_time)?;
            }
            Some(SectionFamily::CensusSnapshot) => next.persisted = section.decode::<CensusSnapshot>()?.entries,
            _ => return Err(Anomaly::from_code(
                crate::errors::INVALID_FOLD, format!("The census register does not claim {}", section.family()),
            )),
        }
        Ok(next)
    }

    fn snapshot(&self, index: &IndexHead) -> Result<Section> {
        self.require_counted(index)?;
        Ok(Framed::encode(self)?)
    }

    fn restore(snapshot: &Section, index: &IndexHead) -> Result<Self> {
        let register: Self = snapshot.decode()?;
        register.require_counted(index)?;
        Ok(register)
    }
}

impl Schema for CensusHostRegister {
    const NAME: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;
    const ID: SchemaId = CENSUS_FOLD_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let oldest = self.history.first();
        Ok(proto::CensusFoldSnapshot {
            history: std::iter::once(declaration_at(oldest.at, oldest.time, &oldest.value))
                .chain(self.history.replacing().iter().map(|(at, (time, register))| declaration_at(*at, *time, register)))
                .collect(),
            filtered_birth: self.filtered_birth.as_deref().map(|birth| proto::FilteredBirthCensusEntry {
                position: Some(birth.position),
                time: Some(birth.time.0),
                aggregate: Some(aggregate_to_proto(&birth.aggregate)),
            }),
            persisted: persisted_to_proto(&self.persisted)?,
        }.encode_to_vec())
    }

    /// Refuses any absent field and a declaration history that is empty or out of position order.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::CensusFoldSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let mut history: Option<DeclaredLine<CensusRegister>> = None;
        for entry in snapshot.history {
            let (at, time) = stated_start(
                entry.at, entry.time, "A census declaration entry requires its position", "A census declaration entry requires its time",
            )?;
            let at = Version(at);
            let register = declaration_from_proto(entry.register.ok_or_else(|| invalid("A census declaration entry requires its register"))?)?;
            if let Some(history) = &mut history {
                if !register_step::comes_after(history.since().0, at.0) { return Err(register_mismatch()); }
                history.set(at, time, register).map_err(late)?;
            } else {
                history = Some(DeclaredLine::starting(at, time, register));
            }
        }
        let history = history.ok_or_else(register_mismatch)?;
        let filtered_birth = snapshot.filtered_birth.map(birth_from_proto).transpose()?.map(Arc::new);
        Ok(Self {
            history: Arc::new(history),
            filtered_birth,
            persisted: persisted_from_proto(snapshot.persisted)?,
        })
    }
}

/// The position and the time of a stored entry. `no_position` and `no_time` say which of them is absent.
fn stated_start(
    position: Option<u64>, time: Option<i64>, no_position: &'static str, no_time: &'static str,
) -> Result<(u64, Timestamp)> {
    match register_step::entry_start(position, time) {
        EntryStart::At { position, time } => Ok((position, Timestamp(time))),
        EntryStart::NoPosition => Err(invalid(no_position)),
        EntryStart::NoTime => Err(invalid(no_time)),
    }
}

fn birth_from_proto(birth: proto::FilteredBirthCensusEntry) -> Result<FilteredBirthCensus> {
    let (position, time) = stated_start(
        birth.position, birth.time, "A birth census requires its position", "A birth census requires its time",
    )?;
    let aggregate = aggregate_from_proto(birth.aggregate.ok_or_else(|| invalid("A birth census requires its aggregate"))?)?;
    Ok(FilteredBirthCensus { position, time, aggregate })
}

fn declaration_at(at: Version, time: Timestamp, register: &CensusRegister) -> proto::CensusDeclarationAt {
    proto::CensusDeclarationAt { at: Some(at.0), time: Some(time.0), register: Some(declaration_to_proto(register)) }
}

pub(super) fn aggregate_to_proto(aggregate: &Aggregate) -> proto::CensusAggregate {
    proto::CensusAggregate {
        register: Some(declaration_to_proto(&aggregate.register)),
        totals: aggregate.totals.iter().map(|group| proto::CensusGroupTotals {
            live_keys: Some(group.totals.live_keys),
            logical_key_bytes: Some(group.totals.logical_key_bytes),
            logical_value_bytes: Some(group.totals.logical_value_bytes),
            index_bytes: Some(group.totals.index_bytes),
            moments: group.moments.iter().map(|moment| moment.to_be_bytes().to_vec()).collect(),
        }).collect(),
        counters: aggregate.counters.iter().map(|counter| proto::CensusCounterTotal {
            value: Some(counter.value),
            moment: Some(counter.moment.to_be_bytes().to_vec()),
        }).collect(),
    }
}

/// The aggregate a protobuf message carries: one totals entry per group plus the ungrouped remainder, one per counter,
/// each moment 16 bytes.
pub(super) fn aggregate_from_proto(aggregate: proto::CensusAggregate) -> Result<Aggregate> {
    let register = declaration_from_proto(aggregate.register.ok_or_else(|| invalid("A census aggregate requires its register"))?)?;
    let totals = aggregate.totals.into_iter().map(group_from_proto).collect::<Result<Vec<_>>>()?;
    let counters = aggregate.counters.into_iter().map(counter_from_proto).collect::<Result<Vec<_>>>()?;
    if !register_step::has_every_total(totals.len(), register.groups().len(), counters.len(), register.counters().len()) {
        return Err(register_mismatch());
    }
    Ok(Aggregate { register, totals, counters })
}

fn group_from_proto(group: proto::CensusGroupTotals) -> Result<GroupTotals> {
    let moments: [Vec<u8>; 4] = group.moments.try_into().map_err(|_| invalid("A census group carries four moments"))?;
    let [a, b, c, d] = moments;
    let stored = register_step::stored_totals(
        group.live_keys, group.logical_key_bytes, group.logical_value_bytes, group.index_bytes,
    );
    Ok(GroupTotals {
        totals: whole_totals(stored)?,
        moments: [moment_from_proto(a)?, moment_from_proto(b)?, moment_from_proto(c)?, moment_from_proto(d)?],
    })
}

fn whole_totals(stored: StoredTotals) -> Result<Totals> {
    match stored {
        StoredTotals::Whole { live_keys, key_bytes, value_bytes, index_bytes } => Ok(Totals {
            live_keys, logical_key_bytes: key_bytes, logical_value_bytes: value_bytes, index_bytes,
        }),
        StoredTotals::NoLiveKeys => Err(invalid("A census group requires its live keys")),
        StoredTotals::NoKeyBytes => Err(invalid("A census group requires its key bytes")),
        StoredTotals::NoValueBytes => Err(invalid("A census group requires its value bytes")),
        StoredTotals::NoIndexBytes => Err(invalid("A census group requires its index bytes")),
    }
}

fn counter_from_proto(counter: proto::CensusCounterTotal) -> Result<CounterTotal> {
    match register_step::stored_counter(counter.value, counter.moment) {
        StoredCounter::Whole { value, moment } => Ok(CounterTotal { value, moment: moment_from_proto(moment)? }),
        StoredCounter::NoValue => Err(invalid("A census counter total requires its value")),
        StoredCounter::NoMoment => Err(invalid("A census counter total requires its moment")),
    }
}

fn moment_from_proto(bytes: Vec<u8>) -> Result<Moment> {
    bytes.try_into().map(Moment).map_err(|_| invalid("A census moment has 16 bytes"))
}

fn register_mismatch() -> Anomaly { super::register_mismatch() }

fn late(_: PastCut) -> Anomaly { register_mismatch() }

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SNAPSHOT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::census::CensusGroup;
    use rtdb_value::coord::HOME_OWNER;

    fn grouped() -> CensusRegister {
        CensusRegister::with_counters(2, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }], Vec::new()).unwrap()
    }

    #[test]
    fn a_census_register_round_trips_its_protobuf_snapshot_with_history_birth_and_pages() {
        let register = CensusHostRegister::default().with_filtered_birth(FilteredBirthCensus {
            position: 3, time: Timestamp(4), aggregate: Aggregate::empty(CensusRegister::ungrouped()),
        });
        let register = CensusHostRegister {
            persisted: vec![PersistedCensus { shard: HOME_OWNER, digest: [9; 32] }],
            ..register
        };
        assert_eq!(CensusHostRegister::try_decode(&register.encode().unwrap()).unwrap(), register);
    }

    #[test]
    fn an_edit_must_name_the_declaration_it_replaces_and_is_in_force_from_its_position() {
        let mut register = CensusHostRegister::default();
        let stale = CensusRegisterEdit { previous: 9, declaration: grouped() };
        assert_eq!(register.edit(stale, 4, Timestamp(1)).unwrap_err().code.name, "rtdb.census/register-mismatch");
        register.edit(CensusRegisterEdit { previous: 1, declaration: grouped() }, 4, Timestamp(1)).unwrap();
        assert_eq!(register.register_at(3), &CensusRegister::ungrouped());
        assert_eq!(register.register_at(4), &grouped());
        assert_eq!(register.register(), &grouped());
        assert_eq!(CensusHostRegister::try_decode(&register.encode().unwrap()).unwrap(), register);
    }

    #[test]
    fn a_replaced_declaration_leaves_once_the_floor_passed_the_edit_that_replaced_it() {
        let mut register = CensusHostRegister::default().with_filtered_birth(FilteredBirthCensus {
            position: 3, time: Timestamp(50), aggregate: Aggregate::empty(grouped()),
        });
        register.edit(CensusRegisterEdit { previous: 1, declaration: grouped() }, 4, Timestamp(100)).unwrap();
        let before = register.clone();
        // A cut at the time of the edit can lie below its position, so it still reads the replaced one.
        register.forget_below(Timestamp(50));
        assert_eq!(register, before);
        register.forget_below(Timestamp(100));
        assert_eq!(register.history, before.history);
        let birth = register.filtered_birth().unwrap();
        assert_eq!((birth.position, birth.aggregate.register()), (3, &CensusRegister::ungrouped()));
        register.forget_below(Timestamp(101));
        assert!(register.history.replacing().is_empty());
        assert_eq!((register.register_at(0), register.register()), (&grouped(), &grouped()));
        assert_eq!(CensusHostRegister::try_decode(&register.encode().unwrap()).unwrap(), register);
    }

    #[test]
    fn an_empty_declaration_history_is_refused() {
        let mut snapshot = proto::CensusFoldSnapshot::decode(CensusHostRegister::default().encode().unwrap().as_slice()).unwrap();
        snapshot.history.clear();
        assert_eq!(CensusHostRegister::try_decode(&snapshot.encode_to_vec()).unwrap_err().code.name, "rtdb.census/register-mismatch");
    }
}
