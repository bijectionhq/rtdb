//! Authenticated before-images and deltas for text statistics during masked replay.

use std::collections::BTreeMap;

use prost::Message;
use rtdb_index::{projection::VersionId, section::SectionKey};
use rtdb_text_epochs::epochs::SourceDeltas;
use rtdb_storage_encoding::{coord::{Cut, TimedCut}, schema::{Schema, SchemaId}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::ordered_codec;
use crate::{proto, schemas::{TEXT_WRITE_UPDATES_ID, TEXT_WRITE_UPDATES_NAME}};

#[path = "text_writes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_writes_step;
use text_writes_step as step;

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
        let admitted = step::admits_cut(cut.basis.position(), cut.system_time.0)
            && step::has_evidence(projections.len(), sql.len())
            && sql.values().all(|places| step::has_entries(places.len()))
            && projections.values().all(|places| admits_places(places, cut));
        if !admitted { return Err(invalid()); }
        Ok(Self { cut, projections, sql })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn projections(&self) -> &TextWriteProjections { &self.projections }
    pub fn sql_projections(&self) -> &SqlTextWriteProjections { &self.sql }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        step::covers_place(self.projections.get(section).map(|places| places.contains_key(place)))
    }

    pub fn covers_sql(&self, section: &SectionKey, place: &[u8]) -> bool {
        step::covers_place(self.sql.get(section).map(|places| places.contains_key(place)))
    }

    fn decode_frame(frame: proto::TextWriteUpdates) -> Result<Self> {
        if !step::accepts_revision(frame.source_identity_revision, VersionId::ENCODING_REVISION) { return Err(invalid()); }
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let (version, clock) = step::stated_cut(frame.version, frame.clock).ok_or_else(invalid)?;
        let cut = TimedCut { basis: Cut::new(database, version), system_time: Timestamp(clock) };
        let projections = ordered_codec::decode(&frame.projections, invalid)?;
        let sql = decode_sql(&frame.sql_projections.ok_or_else(invalid)?)?;
        Self::new(cut, projections, sql)
    }
}

impl Schema for TextWriteUpdates {
    const NAME: &'static str = TEXT_WRITE_UPDATES_NAME;
    const ID: SchemaId = TEXT_WRITE_UPDATES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let (version, clock) = step::wire_cut(self.cut.basis.position(), self.cut.system_time.0);
        Ok(proto::TextWriteUpdates {
            database: Some(self.cut.basis.database_id().to_vec()),
            version,
            clock,
            source_identity_revision: Some(VersionId::ENCODING_REVISION),
            projections: ordered_codec::encode(&self.projections, invalid)?,
            sql_projections: Some(if step::has_entries(self.sql.len()) { ordered_codec::encode(&self.sql, invalid)? } else { Vec::new() }),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Self::decode_frame(proto::TextWriteUpdates::decode(bytes).map_err(|_| invalid())?)
    }
}

/// Whether a projection names a place, and each of its seeds is one that the commit goes on from.
fn admits_places(places: &BTreeMap<Vec<u8>, TextWriteEdit>, cut: TimedCut) -> bool {
    step::has_entries(places.len()) && places.values().all(|edit| step::follows_seed(seed_goes_on(edit, cut)))
}

/// Whether the commit goes on from the baseline of a seed. `None` for an update without one.
fn seed_goes_on(edit: &TextWriteEdit, cut: TimedCut) -> Option<bool> {
    match edit {
        TextWriteEdit::Seed { baseline, .. } => Some(crate::named_cut::goes_on(*baseline, cut)),
        TextWriteEdit::Advance(_) => None,
    }
}

/// The SQL updates of a frame. No bytes stand for none.
fn decode_sql(stated: &[u8]) -> Result<SqlTextWriteProjections> {
    let sql = if stated.is_empty() { SqlTextWriteProjections::new() } else { ordered_codec::decode(stated, invalid)? };
    if !step::accepts_sql(stated.len(), sql.len()) { return Err(invalid()); }
    Ok(sql)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid ordered text statistics updates")
}
