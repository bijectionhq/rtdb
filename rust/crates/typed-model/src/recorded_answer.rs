use crate::summary_witness::SummaryWitness;
use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_value::{coord::TimedCut, error::Result, hash::Digest, id::TableRef, key_id::KeyId, timestamp::Timestamp};
use rtdb_domain::scope::ScopeFilter;
use serde::{Deserialize, Serialize};
use sha2::Digest as _;

use rtdb_index::{projection::VersionId, read_token::{AnswerHandle, AnswerReadToken, TokenPayload}};
use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence, witness_encoding};
use crate::filter::{ValidSelect, WitnessSelection};
use crate::{filter::Keyset, model::{Row, TableName}, query::{Answer, Query, Shape}};
use rtdb_budget::admission::Admission;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod recordable;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod recorded_answer_step;
use recordable::{Asked, Compared, recordable};

/// What `query` asks for, as far as holding its answer goes. `indexed` says that a registry names its places.
fn facts(query: &Query, indexed: bool) -> Asked {
    Asked {
        compared: match &query.shape {
            Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::Total { .. }
            | Shape::Spatial { .. } | Shape::Vector { .. } | Shape::Text { .. } => Compared::Rows,
            Shape::CompleteCount | Shape::CompleteGroups { .. } => Compared::Committed,
            Shape::Count | Shape::Aggregate { .. } => Compared::Aggregate,
            Shape::Fuse { .. } => Compared::Fused { shared: query.shares_fuse_selection() },
            _ => Compared::Never,
        },
        every_place: query.predicate.every_place(),
        whole_series: query.is_all_place_series(),
        section_fits: query.admits_section(),
        resumes_section: query.section_after.is_some(),
        staged: !query.staged.is_empty(),
        bounded: indexed || query.predicate.closed_places().is_some(),
        stamped: matches!(query.shape, Shape::PrimaryRows { include_system_from: true, .. }),
    }
}

/// The retained part of an answer observation. It carries no replay operands or result values.
#[derive(Serialize, Deserialize)]
pub struct RecordedBody {
    pub witness: WitnessEvidence<WitnessSelection, SummaryWitness>,
    pub recipe: Digest,
    pub digest: Digest,
    pub spans_places: bool,
    pub erasure: AnswerErasure,
}

pub fn witness_reads_held_images(witness: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> bool {
    witness.selection().table.is_retention_hold()
        || witness.footprint().memberships().any(|membership| membership.section.table.is_retention_hold())
}

impl RecordedBody {
    pub fn open(handle: AnswerHandle, body: &[u8]) -> Result<(Self, RecordedKind)> {
        if AnswerHandle::from_body(handle.position, body) != handle {
            return Err(AnswerReadToken::invalid());
        }
        let (held, kind) = decode_recorded_body(body)?;
        if held.witness.cut().basis.position() != handle.position {
            return Err(AnswerReadToken::invalid());
        }
        Ok((held, kind))
    }

    fn reads_held_images(&self) -> bool {
        witness_reads_held_images(&self.witness)
    }
}

/// What a row page or a covered count read, for a recorded answer over it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RowEvidence {
    pub erasure: AnswerErasure,
    /// The page left keys that it did not look at, so it answers only up to the key that its cursor names.
    pub ended_early: bool,
}

impl From<AnswerErasure> for RowEvidence {
    fn from(erasure: AnswerErasure) -> Self { Self { erasure, ended_early: false } }
}

/// Payload-free subjects of the admitted data and registry inputs of an observation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerErasure {
    pub units: BTreeSet<KeyId>,
    pub versions: BTreeMap<TableRef, BTreeSet<VersionId>>,
}

impl AnswerErasure {
    pub fn intersects(
        &self, closed: impl Fn(&KeyId) -> bool, hidden: impl Fn(&TableRef, &VersionId) -> bool,
    ) -> bool {
        let unit_hit = self.units.iter().any(closed);
        let ver_hit = self.versions.iter().any(|(table, versions)| versions.iter().any(|version| hidden(table, version)));
        recorded_answer_step::erasure_intersects_check(unit_hit, ver_hit)
    }

    pub fn check(
        &self, closed: impl Fn(&KeyId) -> bool, hidden: impl Fn(&TableRef, &VersionId) -> bool,
    ) -> Result<()> {
        if self.intersects(closed, hidden) { return Err(AnswerReadToken::invalid()); }
        Ok(())
    }

    /// Whether it names a version of `table`.
    pub fn reads(&self, table: &TableRef) -> bool { self.versions.contains_key(table) }

    pub(crate) fn contains_unit(&self, unit: &KeyId) -> bool {
        self.units.contains(unit)
    }

    pub fn contains_version(&self, table: &TableRef, version: &VersionId) -> bool {
        self.versions.get(table).is_some_and(|versions| versions.contains(version))
    }

    pub fn add_units(&mut self, row: &Row, budget: &mut impl Admission) -> Result<()> {
        self.add_unit_refs(&row.units, budget)
    }

    pub(crate) fn add_unit_refs(&mut self, units: &BTreeSet<Vec<u8>>, budget: &mut impl Admission) -> Result<()> {
        for unit in units {
            self.add_unit_digest(KeyId::of(unit), budget)?;
        }
        Ok(())
    }

    pub(crate) fn add_unit_digest(&mut self, unit: KeyId, budget: &mut impl Admission) -> Result<()> {
        if !self.units.contains(&unit) {
            budget.charge(std::mem::size_of::<KeyId>() as u64)?;
            self.units.insert(unit);
        }
        Ok(())
    }

    pub fn add_version(&mut self, table: &TableRef, version: VersionId, units: &BTreeSet<Vec<u8>>, budget: &mut impl Admission) -> Result<()> {
        self.add_version_id(table, version, budget)?;
        self.add_unit_refs(units, budget)
    }

    /// Record a signed version when its table has no attached units.
    pub fn add_version_id(&mut self, table: &TableRef, version: VersionId, budget: &mut impl Admission) -> Result<()> {
        if self.versions.entry(table.clone()).or_default().insert(version) {
            budget.charge(std::mem::size_of::<VersionId>() as u64)?;
        }
        Ok(())
    }
}

/// The handle and the caller's replay input. Only the handle is in the token envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnswerObservation {
    pub sealed: Vec<u8>,
    pub recipe: Vec<u8>,
}

impl AnswerObservation {
    pub fn guard(self) -> crate::submit::Guard {
        crate::submit::Guard::Answer { sealed: self.sealed, recipe: self.recipe }
    }
}

pub const HELD_ENCODING: &[u8] = b"rtdb.held-answer\x04";
pub const AGGREGATE_PAGE_ENCODING: &[u8] = b"rtdb.held-answer.aggregate\x04";
pub const LIVE_AGGREGATE_ENCODING: &[u8] = b"rtdb.held-answer.live-aggregate\x01";
pub const HELD_ERASURE_PREMISE: &[u8] = b"rtdb.held-answer.hold-attachments\x01";

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RecordedKind {
    Ordinary,
    AggregatePage,
    LiveAggregate,
}

/// Which answers can carry a record on the wire. The enclosing read decides
/// whether to capture it. An early storage-key page can lack a replayable bound.
pub fn recordable_page(query: &Query, aggregate_page: bool) -> bool {
    holds(query, query.predicate.has_membership(), aggregate_page)
}

/// Whether an answer to `query` is held. `aggregate_page` says that it is a page of an aggregate.
pub fn holds(query: &Query, indexed: bool, aggregate_page: bool) -> bool { recordable(facts(query, indexed), aggregate_page) }

/// Recognizes the envelope of a stored answer body.
pub fn is_recorded_body(body: &[u8]) -> bool {
    let body = body.strip_prefix(HELD_ERASURE_PREMISE).unwrap_or(body);
    [HELD_ENCODING, AGGREGATE_PAGE_ENCODING, LIVE_AGGREGATE_ENCODING].iter().any(|tag| body.starts_with(tag))
}

pub fn recorded_erasure(body: &[u8]) -> Result<(TimedCut, AnswerErasure)> {
    let (held, _) = decode_recorded_body(body)?;
    Ok((held.witness.cut(), held.erasure))
}

/// A recognized answer with obsolete hold attachments must be retired during purge.
pub fn recorded_erasure_for_purge(body: &[u8]) -> Result<Option<(TimedCut, AnswerErasure)>> {
    if body.starts_with(HELD_ERASURE_PREMISE) {
        return recorded_erasure(body).map(Some);
    }
    let (held, _) = decode_tagged_recorded_body(body)?;
    if held.reads_held_images() { return Ok(None); }
    Ok(Some((held.witness.cut(), held.erasure)))
}

fn decode_recorded_body(body: &[u8]) -> Result<(RecordedBody, RecordedKind)> {
    let recorded_erasure = body.strip_prefix(HELD_ERASURE_PREMISE);
    let (held, kind) = decode_tagged_recorded_body(recorded_erasure.unwrap_or(body))?;
    if recorded_erasure.is_some() != held.reads_held_images() { return Err(AnswerReadToken::invalid()); }
    Ok((held, kind))
}

fn decode_tagged_recorded_body(body: &[u8]) -> Result<(RecordedBody, RecordedKind)> {
    let (body, kind) = [
        (HELD_ENCODING, RecordedKind::Ordinary),
        (AGGREGATE_PAGE_ENCODING, RecordedKind::AggregatePage),
        (LIVE_AGGREGATE_ENCODING, RecordedKind::LiveAggregate),
    ].into_iter().find_map(|(tag, kind)| body.strip_prefix(tag).map(|body| (body, kind)))
        .ok_or_else(AnswerReadToken::invalid)?;
    let held: RecordedBody = witness_encoding().with_limit(body.len() as u64).deserialize(body).map_err(|_| AnswerReadToken::invalid())?;
    Ok((held, kind))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::{Column, Compare, Filter}, model::Value};
    use crate::{filter::{OrderKey, Predicate}, query::Projection};
    use rtdb_value::coord::Cut;

    #[test]
    fn pre_cutover_held_image_answers_require_a_new_read() {
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(40) };
        let selective = WitnessSelection {
            table: crate::model::retention_hold_definition().table, places: [b"one".to_vec()].into(),
            families: BTreeSet::new(), valid: ValidSelect::All,
        };
        let unit = KeyId::of(b"image-unit");
        let answer = RecordedBody {
            witness: WitnessEvidence::new(cut, 1, &ScopeFilter::Unrestricted, selective,
                DerivedFootprint::place_selection(), cut.system_time),
            recipe: [1; 32], digest: [2; 32], spans_places: false,
            erasure: AnswerErasure { units: [unit].into(), versions: BTreeMap::new() },
        };
        let mut old = HELD_ENCODING.to_vec();
        witness_encoding().serialize_into(&mut old, &answer).unwrap();
        assert!(recorded_erasure(&old).is_err());
        assert!(is_recorded_body(&old));
        assert!(recorded_erasure_for_purge(&old).unwrap().is_none());
        let former = [b"rtdb.held-answer.hold-generation\x01".as_slice(), &old].concat();
        assert!(!is_recorded_body(&former));
        assert!(recorded_erasure(&former).is_err());

        let current = [HELD_ERASURE_PREMISE, &old].concat();
        assert!(is_recorded_body(&current));
        let (_, erasure) = recorded_erasure(&current).unwrap();
        assert!(erasure.intersects(|closed| *closed == unit, |_, _| false));
        assert_eq!(recorded_erasure_for_purge(&current).unwrap(), Some((cut, erasure)));
    }

    #[test]
    fn purge_refuses_malformed_recognized_answer_bodies() {
        for body in [HELD_ENCODING.to_vec(), [HELD_ERASURE_PREMISE, HELD_ENCODING].concat()] {
            assert!(is_recorded_body(&body));
            assert!(recorded_erasure_for_purge(&body).is_err());
        }
    }

    #[test]
    fn an_early_page_is_recorded_up_to_its_cursor_only_where_ids_can_say_how_far() {
        let predicate = Predicate {
            table: TableName::new("app", "orders").unwrap(), places: [b"p".to_vec()].into(), families: BTreeSet::new(),
            valid: ValidSelect::All, filter: None,
        };
        let rows = |descending| Shape::Rows {
            project: Projection::All, order: vec![OrderKey { column: Column::Id, descending }], limit: 2, after: None,
        };
        let query = |predicate: &Predicate, shape| Query {
            predicate: predicate.clone(), shape, staged: Default::default(), section_after: None,
        };
        let position = |start: Option<i64>| Answer::<()>::Rows {
            rows: Vec::new(),
            resume: Some(Keyset([Value::Binary(rtdb_value::place::row_key(b"p", b"k"))].into_iter()
                .chain(start.map(Value::Timestamp)).collect())),
        };
        let bound = |op| Filter::Compare { column: Column::Id, op, value: Value::Id(b"k".to_vec()) };
        let filter = |query: &Query, start| through_cursor(query, &position(start)).map(|query| query.predicate.filter.unwrap());

        assert_eq!(filter(&query(&predicate, rows(false)), None), Some(bound(Compare::Le)));
        assert_eq!(filter(&query(&predicate, rows(true)), Some(i64::MAX)), Some(bound(Compare::Ge)));
        assert_eq!(filter(&query(&predicate, rows(false)), Some(7)), None, "the cursor lies inside a row's timeline");

        let paid = Filter::IsNull(Column::Field("due".into()));
        let one = Predicate { filter: Some(paid.clone()), ..predicate.clone() };
        assert_eq!(filter(&query(&one, rows(false)), None), Some(Filter::And(vec![paid.clone(), bound(Compare::Le)])));
        let many = Predicate { filter: Some(Filter::And(vec![paid.clone()])), ..predicate.clone() };
        assert_eq!(filter(&query(&many, rows(false)), None), Some(Filter::And(vec![paid, bound(Compare::Le)])));

        let two = Predicate { places: [b"p".to_vec(), b"q".to_vec()].into(), ..predicate };
        assert_eq!(filter(&query(&two, rows(false)), None), None);
    }
}
