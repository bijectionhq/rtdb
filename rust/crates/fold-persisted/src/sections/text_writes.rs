//! Authenticated before-images and deltas for text statistics during masked replay.

use std::collections::BTreeMap;

use bincode::Options;
use prost::Message;
use rtdb_index::{section::SectionKey, text::epochs::SourceDeltas};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};

use crate::{proto, schemas::{TEXT_WRITE_UPDATES_ID, TEXT_WRITE_UPDATES_NAME}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TextWriteEdit {
    Advance(SourceDeltas),
    Seed { baseline: TimedCut, sources: SourceDeltas, changes: SourceDeltas },
}

pub type TextWriteProjections = BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextWriteUpdates {
    cut: TimedCut,
    projections: TextWriteProjections,
}

impl TextWriteUpdates {
    pub fn new(cut: TimedCut, projections: TextWriteProjections) -> Result<Self> {
        if cut.basis.position() == 0 || cut.system_time == Timestamp::MAX || projections.is_empty()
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
        Ok(Self { cut, projections })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn projections(&self) -> &TextWriteProjections { &self.projections }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        self.projections.get(section).is_some_and(|places| places.contains_key(place))
    }

    pub fn retaining_places(&self, mut keep: impl FnMut(&SectionKey, &[u8]) -> Result<bool>) -> Result<Option<Self>> {
        let mut projections = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (key, places) in &self.projections {
            for (place, update) in places {
                if keep(key, place)? {
                    projections.entry(key.clone()).or_default().insert(place.clone(), update.clone());
                }
            }
        }
        if projections.is_empty() { return Ok(None); }
        Ok(Some(Self::new(self.cut, projections)?))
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
            projections: codec().serialize(&self.projections).map_err(|_| invalid())?,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextWriteUpdates::decode(bytes).map_err(|_| invalid())?;
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let system_time = Timestamp(frame.clock.ok_or_else(invalid)?);
        let projections = codec().with_limit(frame.projections.len() as u64)
            .deserialize(&frame.projections).map_err(|_| invalid())?;
        if codec().serialize(&projections).map_err(|_| invalid())? != frame.projections {
            return Err(invalid());
        }
        Self::new(TimedCut { basis, system_time }, projections)
    }
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid ordered text statistics updates")
}
