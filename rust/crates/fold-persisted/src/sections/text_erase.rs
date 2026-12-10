//! Numeric text-statistics evidence carried by an ordered erase.

use std::collections::BTreeMap;

use bincode::Options;
use prost::Message;
use rtdb_index::{section::SectionKey, text::epochs::{ErasePartition, TextLabel}};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Schema, SchemaId},
    timestamp::Timestamp,
};

use crate::{proto, schemas::{TEXT_ERASE_CORRECTIONS_ID, TEXT_ERASE_CORRECTIONS_NAME}};

pub type TextErasePartitions = BTreeMap<(SectionKey, Vec<u8>), BTreeMap<TextLabel, ErasePartition>>;

/// Evidence for the affected projections and places of one owner at one admitted erase cut.
/// At each named place it includes the complete signed transition, including other writes in the same commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextEraseCorrections {
    cut: TimedCut,
    places: TextErasePartitions,
}

impl TextEraseCorrections {
    pub fn new(cut: TimedCut, places: TextErasePartitions) -> Result<Self> {
        let version = cut.basis.version();
        if version.0 == 0 || cut.system_time == Timestamp::MAX || places.values().any(|labels| {
            labels.is_empty() || labels.values().any(|label| {
                label.published.iter().any(|sample| {
                    sample.count <= 0 || sample.from > sample.through || sample.through >= version
                }) || label.live.corpus.frequencies.keys().any(|term| term.len() != 32)
            })
        }) {
            return Err(invalid());
        }
        Ok(Self { cut, places })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        self.places.contains_key(&(section.clone(), place.to_vec()))
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.places.keys().map(|(section, _)| &section.table)
    }

    pub fn partitions(self) -> TextErasePartitions { self.places }
}

impl Schema for TextEraseCorrections {
    const NAME: &'static str = TEXT_ERASE_CORRECTIONS_NAME;
    const ID: SchemaId = TEXT_ERASE_CORRECTIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextEraseCorrections {
            database: Some(self.cut.basis.database_id().to_vec()),
            version: Some(self.cut.basis.position()),
            clock: Some(self.cut.system_time.0),
            partitions: codec().serialize(&self.places).map_err(|_| invalid())?,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let evidence = proto::TextEraseCorrections::decode(bytes).map_err(|_| invalid())?;
        let database = evidence.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, evidence.version.ok_or_else(invalid)?);
        let system_time = Timestamp(evidence.clock.ok_or_else(invalid)?);
        let places = codec().with_limit(evidence.partitions.len() as u64)
            .deserialize(&evidence.partitions).map_err(|_| invalid())?;
        if codec().serialize(&places).map_err(|_| invalid())? != evidence.partitions {
            return Err(invalid());
        }
        Self::new(TimedCut { basis, system_time }, places)
    }
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text statistics erase evidence")
}
