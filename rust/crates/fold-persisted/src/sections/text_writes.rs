//! Authenticated before-images and deltas for text statistics during masked replay.

use std::collections::BTreeMap;

use bincode::Options;
use prost::Message;
use rtdb_index::{section::SectionKey, text::epochs::SourceDeltas};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    schema::{Ancestor, Schema, SchemaId},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};

use crate::{proto, schemas::{TEXT_WRITE_UPDATES_ID, TEXT_WRITE_UPDATES_NAME, TYPED_TEXT_WRITE_UPDATES_ID}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TextWriteEdit {
    Advance(SourceDeltas),
    Seed { baseline: TimedCut, sources: SourceDeltas, changes: SourceDeltas },
}

pub type TextWriteProjections = BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SqlTextWriteEdit {
    Advance(SourceDeltas),
    Initialize(SourceDeltas),
}

pub type SqlTextWriteProjections = BTreeMap<SectionKey, BTreeMap<Vec<u8>, SqlTextWriteEdit>>;

/// What one owner keeps of a place's text evidence when a record is restricted to its places (SHARD-v2 R57 §3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextEvidenceShare {
    /// The owner owns no cell of the place: it keeps none of its evidence.
    Nothing,
    /// The owner owns the whole place: it keeps the evidence whole, as at N = 1.
    Whole,
    /// Several shards own cells of the place: the owner keeps the records of the rows at its own cells, which fold into its own
    /// partial, and no other owner's.
    Cells,
}

/// The records of `deltas` whose rows `row` keeps, by the iid of each source version.
pub(crate) fn rows_of(deltas: &SourceDeltas, row: &dyn Fn([u8; 16]) -> bool) -> SourceDeltas {
    deltas.iter().filter(|(version, _)| row(version.iid)).map(|(version, delta)| (*version, delta.clone())).collect()
}

/// One place's text evidence restricted to the rows at an owner's cells.
trait RowEvidence: Clone {
    fn of_rows(&self, row: &dyn Fn([u8; 16]) -> bool) -> Self;
}

impl RowEvidence for TextWriteEdit {
    fn of_rows(&self, row: &dyn Fn([u8; 16]) -> bool) -> Self {
        match self {
            Self::Advance(changes) => Self::Advance(rows_of(changes, row)),
            Self::Seed { baseline, sources, changes } => {
                Self::Seed { baseline: *baseline, sources: rows_of(sources, row), changes: rows_of(changes, row) }
            }
        }
    }
}

impl RowEvidence for SqlTextWriteEdit {
    fn of_rows(&self, row: &dyn Fn([u8; 16]) -> bool) -> Self {
        match self {
            Self::Advance(changes) => Self::Advance(rows_of(changes, row)),
            Self::Initialize(observed) => Self::Initialize(rows_of(observed, row)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextWriteUpdates {
    cut: TimedCut,
    projections: TextWriteProjections,
    sql: SqlTextWriteProjections,
}

impl TextWriteUpdates {
    pub fn new(cut: TimedCut, projections: TextWriteProjections, sql: SqlTextWriteProjections) -> Result<Self> {
        if cut.basis.position() == 0 || cut.system_time == Timestamp::MAX || (projections.is_empty() && sql.is_empty())
            || sql.values().any(BTreeMap::is_empty)
            || projections.values().any(|places| places.is_empty() || places.values().any(|update| {
                match update {
                    TextWriteEdit::Seed { baseline, .. } => baseline.basis.database_id() != cut.basis.database_id()
                        || baseline.basis.version() >= cut.basis.version() || baseline.system_time > cut.system_time,
                    TextWriteEdit::Advance(_) => false,
                }
            }))
        {
            return Err(invalid());
        }
        Ok(Self { cut, projections, sql })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn projections(&self) -> &TextWriteProjections { &self.projections }
    pub fn sql_projections(&self) -> &SqlTextWriteProjections { &self.sql }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        self.projections.get(section).is_some_and(|places| places.contains_key(place))
    }

    pub fn covers_sql(&self, section: &SectionKey, place: &[u8]) -> bool {
        self.sql.get(section).is_some_and(|places| places.contains_key(place))
    }

    /// This evidence restricted to one owner (SHARD-v2 R57 §3.1): each place as `typed` or `sql` shares it, a shared place's
    /// edit split by the cells of its source rows, `row` keeping the rows at the owner's cells by iid.
    pub fn retaining_places(
        &self, mut typed: impl FnMut(&SectionKey, &[u8]) -> Result<TextEvidenceShare>,
        mut sql: impl FnMut(&SectionKey, &[u8]) -> Result<TextEvidenceShare>, row: &dyn Fn([u8; 16]) -> bool,
    ) -> Result<Option<Self>> {
        let projections = retained(&self.projections, &mut typed, row)?;
        let sql = retained(&self.sql, &mut sql, row)?;
        if projections.is_empty() && sql.is_empty() { return Ok(None); }
        Ok(Some(Self::new(self.cut, projections, sql)?))
    }

    fn decode_typed(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextWriteUpdates::decode(bytes).map_err(|_| invalid())?;
        if !frame.sql_projections.is_empty() { return Err(invalid()); }
        Self::decode_frame(frame)
    }

    fn decode_frame(frame: proto::TextWriteUpdates) -> Result<Self> {
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let system_time = Timestamp(frame.clock.ok_or_else(invalid)?);
        let projections = decode_ordered(&frame.projections)?;
        let sql = if frame.sql_projections.is_empty() {
            SqlTextWriteProjections::new()
        } else {
            let sql: SqlTextWriteProjections = decode_ordered(&frame.sql_projections)?;
            if sql.is_empty() { return Err(invalid()); }
            sql
        };
        Self::new(TimedCut { basis, system_time }, projections, sql)
    }
}

impl Schema for TextWriteUpdates {
    const NAME: &'static str = TEXT_WRITE_UPDATES_NAME;
    const ID: SchemaId = TEXT_WRITE_UPDATES_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor { id: TYPED_TEXT_WRITE_UPDATES_ID, decode_and_upgrade: Self::decode_typed },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextWriteUpdates {
            database: Some(self.cut.basis.database_id().to_vec()),
            version: Some(self.cut.basis.position()),
            clock: Some(self.cut.system_time.0),
            projections: codec().serialize(&self.projections).map_err(|_| invalid())?,
            sql_projections: if self.sql.is_empty() { Vec::new() } else { codec().serialize(&self.sql).map_err(|_| invalid())? },
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_frame(proto::TextWriteUpdates::decode(bytes).map_err(|_| invalid())?)
    }
}

fn retained<T: RowEvidence>(
    projections: &BTreeMap<SectionKey, BTreeMap<Vec<u8>, T>>, keep: &mut impl FnMut(&SectionKey, &[u8]) -> Result<TextEvidenceShare>,
    row: &dyn Fn([u8; 16]) -> bool,
) -> Result<BTreeMap<SectionKey, BTreeMap<Vec<u8>, T>>> {
    let mut retained = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (key, places) in projections {
        for (place, update) in places {
            let update = match keep(key, place)? {
                TextEvidenceShare::Nothing => continue,
                TextEvidenceShare::Whole => update.clone(),
                TextEvidenceShare::Cells => update.of_rows(row),
            };
            retained.entry(key.clone()).or_default().insert(place.clone(), update);
        }
    }
    Ok(retained)
}

fn decode_ordered<T: serde::de::DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T> {
    let value = codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
    if codec().serialize(&value).map_err(|_| invalid())? != bytes { return Err(invalid()); }
    Ok(value)
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid ordered text statistics updates")
}
