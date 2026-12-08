//! The census register a database head composes in its host registers (Pass B §3.4, TB-37; DEVIATIONS 1 and 2): the
//! live aggregate and its timeline, the declaration history, a filtered fork's birth census and the persisted census
//! pages that hold the rows. It keeps no row map: the rows live in the pages `persisted` names, and the fold driver
//! installs the aggregate it recounts from them ([`CensusHostRegister::with_fold`]) until the index head's live rows
//! let the register derive it.

use std::sync::Arc;

use prost::Message;
use rtdb_format::{census::CensusRegister, schema::{Framed, Schema, SchemaId}};
use rtdb_history::{Register, Section};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use super::{Aggregate, CensusFold, CensusSummary, CounterTotal, FilteredBirthCensus, GroupTotals, Moment, Totals};
use crate::{
    history::IndexHead,
    meta::CensusRegisterAt,
    proto,
    schemas::{CENSUS_FOLD_SNAPSHOT_ID, CENSUS_FOLD_SNAPSHOT_NAME},
    sections::{
        CensusRegisterEdit, CensusSnapshot, PersistedCensus, declaration_from_proto, declaration_to_proto,
        persisted_from_proto, persisted_to_proto,
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CensusHostRegister {
    pub(crate) summary: CensusSummary,
    pub(crate) history: Arc<Vec<CensusRegisterAt>>,
    pub(crate) filtered_birth: Option<Arc<FilteredBirthCensus>>,
    pub(crate) persisted: Vec<PersistedCensus>,
}

impl Default for CensusHostRegister {
    /// A database's census before any declaration: the ungrouped register, in force from genesis.
    fn default() -> Self {
        let register = CensusRegister::ungrouped();
        Self {
            summary: CensusFold::empty(register.clone()).summary(),
            history: Arc::new(vec![CensusRegisterAt { at: 0, time: Timestamp::MIN, register }]),
            filtered_birth: None,
            persisted: Vec::new(),
        }
    }
}

impl CensusHostRegister {
    pub fn aggregate(&self) -> &Aggregate { &self.summary.aggregate }

    /// The declaration in force at the head: the newest of the history.
    pub fn register(&self) -> &CensusRegister { self.register_at(u64::MAX) }

    /// The declaration in force at log position `position`.
    pub fn register_at(&self, position: u64) -> &CensusRegister {
        self.history.iter().rev().find(|entry| entry.at <= position)
            .map_or_else(|| self.summary.aggregate.register(), |entry| &entry.register)
    }

    pub fn time(&self) -> Timestamp { self.summary.time }

    pub fn moment_time(&self) -> Timestamp { self.summary.moment_time }

    pub fn filtered_birth(&self) -> Option<&FilteredBirthCensus> { self.filtered_birth.as_deref() }

    /// The persisted census pages that hold the rows, one per shard.
    pub fn persisted(&self) -> &[PersistedCensus] { &self.persisted }

    /// This register with the live aggregate `fold` the driver recounted, under the declaration in force at the head.
    pub fn with_fold(mut self, fold: &CensusFold) -> Result<Self> {
        if fold.aggregate().register() != self.register() {
            return Err(register_mismatch());
        }
        self.summary = fold.summary();
        Ok(self)
    }

    /// This register with a filtered fork's birth census.
    pub fn with_filtered_birth(mut self, census: FilteredBirthCensus) -> Self {
        self.filtered_birth = Some(Arc::new(census));
        self
    }

    /// Folds a declaration edit at the head cut: it names the declaration it replaces, and is in force from the edit's
    /// position on. An edit at the position of the newest entry replaces it.
    fn edit(&mut self, edit: CensusRegisterEdit, at: u64, time: Timestamp) -> Result<()> {
        let newest = self.history.last().ok_or_else(register_mismatch)?;
        if edit.previous != newest.register.version() || at < newest.at {
            return Err(register_mismatch());
        }
        let history = Arc::make_mut(&mut self.history);
        if history.last().is_some_and(|last| last.at == at) {
            history.pop();
        }
        history.push(CensusRegisterAt { at, time, register: edit.declaration });
        Ok(())
    }
}

impl Register<IndexHead> for CensusHostRegister {
    const FAMILIES: &'static [&'static str] = &[CensusRegisterEdit::NAME, CensusSnapshot::NAME];
    const SNAPSHOT: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;

    fn fold(&self, section: &Section, index: &IndexHead) -> Result<Self> {
        let mut next = self.clone();
        match section.family() {
            CensusRegisterEdit::NAME => {
                let cut = index.cut();
                next.edit(section.decode()?, cut.basis.position(), cut.system_time)?;
            }
            CensusSnapshot::NAME => next.persisted = section.decode::<CensusSnapshot>()?.entries,
            family => return Err(Anomaly::incorrect("rtdb.history/invalid-fold", format!("The census register does not claim {family}"))),
        }
        Ok(next)
    }

    fn snapshot(&self) -> Result<Section> { Ok(Framed::encode(self)?.into_untyped()) }

    fn restore(snapshot: &Section, _: &IndexHead) -> Result<Self> { snapshot.decode() }
}

impl Schema for CensusHostRegister {
    const NAME: &'static str = CENSUS_FOLD_SNAPSHOT_NAME;
    const ID: SchemaId = CENSUS_FOLD_SNAPSHOT_ID;

    /// Refuses between a declaration edit and the recount under it: the aggregate must be under the newest declaration.
    fn encode(&self) -> Result<Vec<u8>> {
        if self.summary.aggregate.register() != self.register() {
            return Err(register_mismatch());
        }
        Ok(proto::CensusFoldSnapshot {
            time: Some(self.summary.time.0),
            moment_time: Some(self.summary.moment_time.0),
            aggregate: Some(aggregate_to_proto(&self.summary.aggregate)),
            history: self.history.iter().map(|entry| proto::CensusDeclarationAt {
                at: Some(entry.at),
                time: Some(entry.time.0),
                register: Some(declaration_to_proto(&entry.register)),
            }).collect(),
            filtered_birth: self.filtered_birth.as_deref().map(|birth| proto::FilteredBirthCensusEntry {
                position: Some(birth.position),
                time: Some(birth.time.0),
                aggregate: Some(aggregate_to_proto(&birth.aggregate)),
            }),
            persisted: persisted_to_proto(&self.persisted)?,
        }.encode_to_vec())
    }

    /// Refuses any absent field, a declaration history that is empty or out of position order, and an aggregate under
    /// another declaration than the newest entry's.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::CensusFoldSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let aggregate = aggregate_from_proto(snapshot.aggregate.ok_or_else(|| invalid("The census snapshot requires its aggregate"))?)?;
        let history = snapshot.history.into_iter().map(|entry| Ok(CensusRegisterAt {
            at: entry.at.ok_or_else(|| invalid("A census declaration entry requires its position"))?,
            time: Timestamp(entry.time.ok_or_else(|| invalid("A census declaration entry requires its time"))?),
            register: declaration_from_proto(entry.register.ok_or_else(|| invalid("A census declaration entry requires its register"))?)?,
        })).collect::<Result<Vec<_>>>()?;
        if !history.windows(2).all(|pair| pair[0].at < pair[1].at)
            || history.last().is_none_or(|last| &last.register != aggregate.register())
        {
            return Err(register_mismatch());
        }
        let filtered_birth = snapshot.filtered_birth.map(|birth| Ok::<_, Anomaly>(Arc::new(FilteredBirthCensus {
            position: birth.position.ok_or_else(|| invalid("A birth census requires its position"))?,
            time: Timestamp(birth.time.ok_or_else(|| invalid("A birth census requires its time"))?),
            aggregate: aggregate_from_proto(birth.aggregate.ok_or_else(|| invalid("A birth census requires its aggregate"))?)?,
        }))).transpose()?;
        Ok(Self {
            summary: CensusSummary {
                time: Timestamp(snapshot.time.ok_or_else(|| invalid("The census snapshot requires its time"))?),
                moment_time: Timestamp(snapshot.moment_time.ok_or_else(|| invalid("The census snapshot requires its moment time"))?),
                aggregate,
            },
            history: Arc::new(history),
            filtered_birth,
            persisted: persisted_from_proto(snapshot.persisted)?,
        })
    }
}

fn aggregate_to_proto(aggregate: &Aggregate) -> proto::CensusAggregate {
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
fn aggregate_from_proto(aggregate: proto::CensusAggregate) -> Result<Aggregate> {
    let register = declaration_from_proto(aggregate.register.ok_or_else(|| invalid("A census aggregate requires its register"))?)?;
    let moment = |bytes: Vec<u8>| bytes.try_into().map(Moment).map_err(|_| invalid("A census moment has 16 bytes"));
    let totals = aggregate.totals.into_iter().map(|group| {
        let moments: [Vec<u8>; 4] = group.moments.try_into().map_err(|_| invalid("A census group carries four moments"))?;
        let [a, b, c, d] = moments;
        Ok(GroupTotals {
            totals: Totals {
                live_keys: group.live_keys.ok_or_else(|| invalid("A census group requires its live keys"))?,
                logical_key_bytes: group.logical_key_bytes.ok_or_else(|| invalid("A census group requires its key bytes"))?,
                logical_value_bytes: group.logical_value_bytes.ok_or_else(|| invalid("A census group requires its value bytes"))?,
                index_bytes: group.index_bytes.ok_or_else(|| invalid("A census group requires its index bytes"))?,
            },
            moments: [moment(a)?, moment(b)?, moment(c)?, moment(d)?],
        })
    }).collect::<Result<Vec<_>>>()?;
    let counters = aggregate.counters.into_iter().map(|counter| Ok(CounterTotal {
        value: counter.value.ok_or_else(|| invalid("A census counter total requires its value"))?,
        moment: moment(counter.moment.ok_or_else(|| invalid("A census counter total requires its moment"))?)?,
    })).collect::<Result<Vec<_>>>()?;
    if totals.len() != register.groups().len() + 1 || counters.len() != register.counters().len() {
        return Err(register_mismatch());
    }
    Ok(Aggregate { register, totals, counters })
}

fn register_mismatch() -> Anomaly { super::register_mismatch() }

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.census/invalid-snapshot", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::census::CensusGroup;

    fn grouped() -> CensusRegister {
        CensusRegister::with_counters(2, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"a".to_vec()) }], Vec::new()).unwrap()
    }

    #[test]
    fn a_census_register_round_trips_its_protobuf_snapshot_with_moments_history_and_birth() {
        let mut fold = CensusFold::empty(CensusRegister::ungrouped());
        fold.advance_at(Timestamp(5), Timestamp(7)).unwrap();
        let register = CensusHostRegister::default().with_fold(&fold).unwrap().with_filtered_birth(FilteredBirthCensus {
            position: 3, time: Timestamp(4), aggregate: Aggregate::empty(CensusRegister::ungrouped()),
        });
        let register = CensusHostRegister {
            persisted: vec![PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [9; 32] }],
            ..register
        };
        let decoded = CensusHostRegister::try_decode(&register.encode().unwrap()).unwrap();
        assert_eq!(decoded, register);
        assert_eq!(decoded.moment_time(), Timestamp(7));
    }

    #[test]
    fn an_edit_must_name_the_declaration_it_replaces_and_an_aggregate_must_match_the_newest() {
        let mut register = CensusHostRegister::default();
        let stale = CensusRegisterEdit { previous: 9, declaration: grouped() };
        assert_eq!(register.edit(stale, 4, Timestamp(1)).unwrap_err().code, "rtdb.census/register-mismatch");
        register.edit(CensusRegisterEdit { previous: 1, declaration: grouped() }, 4, Timestamp(1)).unwrap();
        assert_eq!(register.register_at(3), &CensusRegister::ungrouped());
        assert_eq!(register.register_at(4), &grouped());
        let ungrouped = CensusFold::empty(CensusRegister::ungrouped());
        assert_eq!(register.clone().with_fold(&ungrouped).unwrap_err().code, "rtdb.census/register-mismatch");
        let installed = register.with_fold(&CensusFold::empty(grouped())).unwrap();
        assert_eq!(CensusHostRegister::try_decode(&installed.encode().unwrap()).unwrap(), installed);
    }

    #[test]
    fn a_register_awaiting_its_recount_refuses_to_snapshot_and_a_mismatched_snapshot_is_refused() {
        let mut register = CensusHostRegister::default();
        register.edit(CensusRegisterEdit { previous: 1, declaration: grouped() }, 4, Timestamp(1)).unwrap();
        assert_eq!(register.encode().unwrap_err().code, "rtdb.census/register-mismatch");
        let mut snapshot = proto::CensusFoldSnapshot::decode(CensusHostRegister::default().encode().unwrap().as_slice()).unwrap();
        snapshot.history[0].register = Some(declaration_to_proto(&grouped()));
        assert_eq!(CensusHostRegister::try_decode(&snapshot.encode_to_vec()).unwrap_err().code, "rtdb.census/register-mismatch");
    }
}
