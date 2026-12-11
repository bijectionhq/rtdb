//! Numeric text-statistics evidence carried by an ordered erase.

use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use prost::Message;
use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{ErasePartition, SourceErase, TextLabel}};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    id::TableRef,
    schema::{Ancestor, Schema, SchemaId},
    timestamp::Timestamp,
};

use crate::{proto, schemas::{NUMERIC_TEXT_ERASE_CORRECTIONS_ID, TEXT_ERASE_CORRECTIONS_ID, TEXT_ERASE_CORRECTIONS_NAME}};

pub type TextErasePartitions = BTreeMap<(SectionKey, Vec<u8>), BTreeMap<TextLabel, ErasePartition>>;
pub type TextEraseSources = BTreeMap<(SectionKey, Vec<u8>), SourceErase>;

/// Evidence for the affected projections and places of one owner at one admitted erase cut.
/// At each named place it includes the complete signed transition, including other writes in the same commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextEraseCorrections {
    cut: TimedCut,
    places: TextErasePartitions,
    sources: TextEraseSources,
    covered: BTreeMap<TableRef, BTreeSet<Vec<u8>>>,
}

impl TextEraseCorrections {
    pub fn new(cut: TimedCut, places: TextErasePartitions) -> Result<Self> {
        Self::from_transitions(cut, places, TextEraseSources::new())
    }

    pub(crate) fn from_transitions(cut: TimedCut, places: TextErasePartitions, sources: TextEraseSources) -> Result<Self> {
        let version = cut.basis.version();
        if version.0 == 0 || cut.system_time == Timestamp::MAX || places.iter().any(|(place, labels)| {
            (labels.is_empty() && !sources.contains_key(place)) || labels.values().any(|label| {
                label.published.iter().any(|sample| {
                    sample.count <= 0 || sample.from > sample.through || sample.through >= version
                }) || label.live.corpus.frequencies.keys().any(|term| term.len() != 32)
            })
        }) || sources.keys().any(|place| !places.contains_key(place)) {
            return Err(invalid());
        }
        let mut covered = BTreeMap::<_, BTreeSet<_>>::new();
        for (key, place) in places.keys() {
            covered.entry(key.table.clone()).or_default().insert(place.clone());
        }
        Ok(Self { cut, places, sources, covered })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn has_sources(&self) -> bool { !self.sources.is_empty() }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        self.places.contains_key(&(section.clone(), place.to_vec()))
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.places.keys().map(|(section, _)| &section.table)
    }

    pub fn covers_place(&self, table: &TableRef, place: &[u8]) -> bool {
        self.covered.get(table).is_some_and(|places| places.contains(place))
    }

    pub fn source_transitions(&self) -> &TextEraseSources { &self.sources }

    /// This evidence restricted to one owner (SHARD-v2 R57 §3.1): each place as `keep` shares it. A place one owner owns keeps
    /// its evidence whole. A shared place keeps only the source transitions of the rows at the owner's cells (`row`, by iid),
    /// and no label partition: a place's partitions sum every owner's rows, and an owner's own corrections are its partial's
    /// ([`rtdb_index::text::epochs::OwnerPartial::erase`]). Evidence with no source transitions cannot be split, and is refused.
    pub fn retaining_places(
        &self, mut keep: impl FnMut(&SectionKey, &[u8]) -> Result<super::TextEvidenceShare>, row: &dyn Fn([u8; 16]) -> bool,
    ) -> Result<Option<Self>> {
        let mut places = TextErasePartitions::new();
        let mut sources = TextEraseSources::new();
        for ((key, place), labels) in &self.places {
            let address = (key.clone(), place.clone());
            match keep(key, place)? {
                super::TextEvidenceShare::Nothing => {}
                super::TextEvidenceShare::Whole => {
                    if let Some(edit) = self.sources.get(&address) {
                        sources.insert(address.clone(), edit.clone());
                    }
                    places.insert(address, labels.clone());
                }
                super::TextEvidenceShare::Cells => {
                    let edit = self.sources.get(&address).ok_or_else(invalid)?;
                    let owned = SourceErase {
                        retired: edit.retired.iter().filter(|version| row(version.iid)).copied().collect(),
                        changes: super::text_writes::rows_of(&edit.changes, row),
                    };
                    if owned.retired.is_empty() && owned.changes.is_empty() { continue; }
                    sources.insert(address.clone(), owned);
                    places.insert(address, BTreeMap::new());
                }
            }
        }
        if places.is_empty() { return Ok(None); }
        Ok(Some(Self::from_transitions(self.cut, places, sources)?))
    }

    pub fn into_transitions(self) -> (TextErasePartitions, TextEraseSources) {
        (self.places, self.sources)
    }

    fn decode_numeric(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextEraseCorrections::decode(bytes).map_err(|_| invalid())?;
        if !frame.source_transitions.is_empty() { return Err(invalid()); }
        Self::decode_frame(frame)
    }

    fn decode_frame(frame: proto::TextEraseCorrections) -> Result<Self> {
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let system_time = Timestamp(frame.clock.ok_or_else(invalid)?);
        let places = decode_ordered(&frame.partitions)?;
        let sources = if frame.source_transitions.is_empty() {
            TextEraseSources::new()
        } else {
            let sources: TextEraseSources = decode_ordered(&frame.source_transitions)?;
            if sources.is_empty() { return Err(invalid()); }
            sources
        };
        Self::from_transitions(TimedCut { basis, system_time }, places, sources)
    }
}

impl Schema for TextEraseCorrections {
    const NAME: &'static str = TEXT_ERASE_CORRECTIONS_NAME;
    const ID: SchemaId = TEXT_ERASE_CORRECTIONS_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[
        Ancestor { id: NUMERIC_TEXT_ERASE_CORRECTIONS_ID, decode_and_upgrade: Self::decode_numeric },
    ];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TextEraseCorrections {
            database: Some(self.cut.basis.database_id().to_vec()),
            version: Some(self.cut.basis.position()),
            clock: Some(self.cut.system_time.0),
            source_identity_revision: Some(VersionId::ENCODING_REVISION),
            partitions: codec().serialize(&self.places).map_err(|_| invalid())?,
            source_transitions: if self.sources.is_empty() { Vec::new() }
                else { codec().serialize(&self.sources).map_err(|_| invalid())? },
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextEraseCorrections::decode(bytes).map_err(|_| invalid())?;
        if frame.source_identity_revision != Some(VersionId::ENCODING_REVISION) { return Err(invalid()); }
        Self::decode_frame(frame)
    }
}

fn decode_ordered<T: serde::de::DeserializeOwned + serde::Serialize>(bytes: &[u8]) -> Result<T> {
    let value = codec().with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| invalid())?;
    if codec().serialize(&value).map_err(|_| invalid())? != bytes { return Err(invalid()); }
    Ok(value)
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text statistics erase evidence")
}
