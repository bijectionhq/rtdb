//! Numeric text-statistics evidence carried by an ordered erase.

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_index::{projection::VersionId, section::SectionKey};
use rtdb_text_epochs::epochs::{ErasePartition, SourceErase, TextLabel};
use rtdb_storage_encoding::{coord::{Cut, TimedCut}, schema::{Schema, SchemaId}};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::ordered_codec;
use crate::{proto, schemas::{TEXT_ERASE_CORRECTIONS_ID, TEXT_ERASE_CORRECTIONS_NAME}};

#[path = "text_erase_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_erase_step;
use text_erase_step as step;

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

    fn check_labels(labels: &BTreeMap<TextLabel, ErasePartition>, version: u64) -> Result<()> {
        for label in labels.values() {
            if !label.published.iter().all(|sample| {
                step::valid_sample(sample.count, sample.from.0, sample.through.0, version)
            }) || !label.live.corpus.frequencies.keys().all(|term| step::valid_term(term.len())) {
                return Err(invalid());
            }
        }
        Ok(())
    }

    pub fn from_transitions(cut: TimedCut, places: TextErasePartitions, sources: TextEraseSources) -> Result<Self> {
        let version = cut.basis.position();
        if !step::valid_cut(version, cut.system_time.0) { return Err(invalid()); }
        for (place, labels) in &places {
            if !step::valid_place(Some(labels.len()), sources.contains_key(place)) { return Err(invalid()); }
            Self::check_labels(labels, version)?;
        }
        if !sources.keys().all(|place| step::valid_place(places.get(place).map(BTreeMap::len), true)) {
            return Err(invalid());
        }
        let mut covered = BTreeMap::<_, BTreeSet<_>>::new();
        for (key, place) in places.keys() {
            covered.entry(key.table.clone()).or_default().insert(place.clone());
        }
        Ok(Self { cut, places, sources, covered })
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn has_sources(&self) -> bool { step::has_sources(self.sources.len()) }

    pub fn covers(&self, section: &SectionKey, place: &[u8]) -> bool {
        let labels = self.places.get(&(section.clone(), place.to_vec()));
        step::covers_section(labels.map(BTreeMap::len))
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.places.keys().map(|(section, _)| &section.table)
    }

    pub fn covers_place(&self, table: &TableRef, place: &[u8]) -> bool {
        step::covers_place(self.covered.get(table).map(|places| places.contains(place)))
    }

    pub fn source_transitions(&self) -> &TextEraseSources { &self.sources }

    pub fn into_transitions(self) -> (TextErasePartitions, TextEraseSources) {
        (self.places, self.sources)
    }

    /// This evidence without the places that `leaves` names.
    pub fn without(&self, leaves: impl Fn(&SectionKey, &[u8]) -> bool) -> Result<Self> {
        let (mut places, mut sources) = self.clone().into_transitions();
        places.retain(|(key, place), _| step::keep_place(leaves(key, place)));
        sources.retain(|(key, place), _| step::keep_place(leaves(key, place)));
        Self::from_transitions(self.cut, places, sources)
    }

    fn decode_frame(frame: proto::TextEraseCorrections) -> Result<Self> {
        let database = frame.database.and_then(|id| id.try_into().ok()).ok_or_else(invalid)?;
        let basis = Cut::new(database, frame.version.ok_or_else(invalid)?);
        let system_time = Timestamp(frame.clock.ok_or_else(invalid)?);
        let places = ordered_codec::decode(&frame.partitions, invalid)?;
        let transitions = frame.source_transitions.ok_or_else(invalid)?;
        let sources = if transitions.is_empty() {
            TextEraseSources::new()
        } else {
            let sources: TextEraseSources = ordered_codec::decode(&transitions, invalid)?;
            if sources.is_empty() { return Err(invalid()); }
            sources
        };
        Self::from_transitions(TimedCut { basis, system_time }, places, sources)
    }
}

impl Schema for TextEraseCorrections {
    const NAME: &'static str = TEXT_ERASE_CORRECTIONS_NAME;
    const ID: SchemaId = TEXT_ERASE_CORRECTIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let (version, clock) = step::wire_cut(self.cut.basis.position(), self.cut.system_time.0);
        Ok(proto::TextEraseCorrections {
            database: step::wire_database(self.cut.basis.database_id()).map(|id| id.to_vec()),
            version,
            clock,
            source_identity_revision: step::wire_revision(VersionId::ENCODING_REVISION),
            partitions: ordered_codec::encode(&self.places, invalid)?,
            source_transitions: Some(if !self.has_sources() { Vec::new() }
                else { ordered_codec::encode(&self.sources, invalid)? }),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let frame = proto::TextEraseCorrections::decode(bytes).map_err(|_| invalid())?;
        if !step::accept_revision(frame.source_identity_revision, VersionId::ENCODING_REVISION) { return Err(invalid()); }
        Self::decode_frame(frame)
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, "Invalid text statistics erase evidence")
}
