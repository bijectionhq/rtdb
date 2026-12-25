//! Authenticated before-images and deltas for text statistics during masked replay.

use std::collections::BTreeMap;

use prost::Message;
use rtdb_index::{projection::VersionId, section::SectionKey};
use rtdb_text_epochs::epochs::SourceDeltas;
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};

use super::ordered_codec;
use crate::{proto, schemas::{TEXT_WRITE_UPDATES_ID, TEXT_WRITE_UPDATES_NAME}};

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

    fn decode_frame(frame: proto::TextWriteUpdates) -> Result<Self> {
        if frame.source_identity_revision != Some(VersionId::ENCODING_REVISION) { return Err(invalid()); }
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let system_time = Timestamp(frame.clock.ok_or_else(invalid)?);
        let projections = ordered_codec::decode(&frame.projections, invalid)?;
        let stated = frame.sql_projections.ok_or_else(invalid)?;
        let sql = if stated.is_empty() {
            SqlTextWriteProjections::new()
        } else {
            let sql: SqlTextWriteProjections = ordered_codec::decode(&stated, invalid)?;
            if sql.is_empty() { return Err(invalid()); }
            sql
        };
        Self::new(TimedCut { basis, system_time }, projections, sql)
    }
}

impl Schema for TextWriteUpdates {
    const NAME: &'static str = TEXT_WRITE_UPDATES_NAME;
    const ID: SchemaId = TEXT_WRITE_UPDATES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextWriteUpdates {
            database: Some(self.cut.basis.database_id().to_vec()),
            version: Some(self.cut.basis.position()),
            clock: Some(self.cut.system_time.0),
            source_identity_revision: Some(VersionId::ENCODING_REVISION),
            projections: ordered_codec::encode(&self.projections, invalid)?,
            sql_projections: Some(if self.sql.is_empty() { Vec::new() } else { ordered_codec::encode(&self.sql, invalid)? }),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_frame(proto::TextWriteUpdates::decode(bytes).map_err(|_| invalid())?)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid ordered text statistics updates")
}
