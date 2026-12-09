//! Owner-defined persisted history sections folded by `rtdb-fold-persisted`.

pub mod catalog;
pub mod rows;
pub use catalog::{BATCH_SEAL_BYTES, CatalogPublish, FlushCut, Removed, RootPublish, SketchesDropped};
pub use rows::TxBatch;

use std::collections::BTreeSet;

use prost::Message;
use rtdb_format::schema::{Schema, SchemaId};
use rtdb_history::Entry;
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Result},
};

use crate::{
    proto,
    schemas::{
        CENSUS_REGISTER_EDIT_ID, CENSUS_REGISTER_EDIT_NAME, CENSUS_SNAPSHOT_ID, CENSUS_SNAPSHOT_NAME,
        HISTORY_PIN_ID, HISTORY_PIN_NAME, HISTORY_PIN_RELEASED_ID, HISTORY_PIN_RELEASED_NAME,
        HISTORY_WINDOW_ID, HISTORY_WINDOW_NAME, LINEAGE_MASK_ID, LINEAGE_MASK_NAME,
        IDLE_MARKER_ID, IDLE_MARKER_NAME, PUNCTURED_ID, PUNCTURED_NAME,
    },
};

/// The section of an idle marker (SHARD-v1 A7): a frame an idle shard's writer appends so a follower can prove the shard
/// complete (V5). It folds nothing and names no state of its own, so no version a client sees is its frame's. Only
/// [`idle_marker`] makes it, and only [`is_idle_marker`] reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdleMarker;

impl Schema for IdleMarker {
    const NAME: &'static str = IDLE_MARKER_NAME;
    const ID: SchemaId = IDLE_MARKER_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::IdleMarker {}.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::IdleMarker::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        Ok(Self)
    }
}

/// The sections of an idle marker frame: the one [`IdleMarker`] section, on a `Beacon` record. The only constructor of
/// one. Its callers are the A7 idle path (`ShardWriter::mark_idle` and `close_holes`, through `append_idle_marker`) and
/// home's own marker (`Home::append_marker`: `recover_lost` and home's reopen), which settle an end and carry no data.
pub fn idle_marker() -> Entry {
    Entry::single(&IdleMarker).expect("an idle marker section encodes")
}

/// Whether a frame of `record` and `sections` is an idle marker: a `Beacon` whose sections hold the [`IdleMarker`]
/// section. It reads that section and never the shape of the `Beacon`: a `Beacon` also carries a sections-only frame
/// (a transaction batch, genesis, a catalog or census entry) and the bare park, tip-seal and lease beacons, which are real
/// frames and name versions a client sees.
pub fn is_idle_marker(record: &rtdb_format::log_record::Record, sections: &Entry) -> bool {
    matches!(record, rtdb_format::log_record::Record::Beacon) && sections.section(IdleMarker::NAME).is_some()
}

/// Whether a frame holds the [`IdleMarker`] section yet is more than a marker: a record other than `Beacon`, or another
/// section beside it. A marker is data-free, so no client-visible version is its frame's; a frame that carried data
/// under the section would hide it from every client, and no writer may append one.
pub fn is_marker_with_data(record: &rtdb_format::log_record::Record, sections: &Entry) -> bool {
    sections.section(IdleMarker::NAME).is_some()
        && !(matches!(record, rtdb_format::log_record::Record::Beacon) && sections.sections().len() == 1)
}

/// Holds this database's history from system time `time` (microseconds) under `name` until `expires`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryPin {
    pub name: String,
    pub time: i64,
    pub expires: i64,
    pub after: Option<Version>,
    pub original_at: Option<Version>,
}

impl Schema for HistoryPin {
    const NAME: &'static str = HISTORY_PIN_NAME;
    const ID: SchemaId = HISTORY_PIN_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HistoryPin {
            name: Some(self.name.clone()),
            time: Some(self.time),
            expires: Some(self.expires),
            after: self.after.map(|version| version.0),
            original_at: self.original_at.map(|version| version.0),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryPin::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::HistoryPin> for HistoryPin {
    type Error = Anomaly;

    fn try_from(pin: proto::HistoryPin) -> Result<Self> {
        let name = pin.name.ok_or_else(|| invalid("A history pin requires its name"))?;
        let time = pin.time.ok_or_else(|| invalid("A history pin requires its time"))?;
        let expires = pin.expires.ok_or_else(|| invalid("A history pin requires its expiry"))?;
        Ok(Self {
            name,
            time,
            expires,
            after: pin.after.map(Version),
            original_at: pin.original_at.map(Version),
        })
    }
}

/// Drops the named history pin.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryPinReleased {
    pub name: String,
}

impl Schema for HistoryPinReleased {
    const NAME: &'static str = HISTORY_PIN_RELEASED_NAME;
    const ID: SchemaId = HISTORY_PIN_RELEASED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HistoryPinReleased { name: Some(self.name.clone()) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryPinReleased::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::HistoryPinReleased> for HistoryPinReleased {
    type Error = Anomaly;

    fn try_from(released: proto::HistoryPinReleased) -> Result<Self> {
        let name = released.name.ok_or_else(|| invalid("A history pin release requires its name"))?;
        Ok(Self { name })
    }
}

/// Sets the database's history retention window in microseconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryWindow {
    pub micros: u64,
}

impl Schema for HistoryWindow {
    const NAME: &'static str = HISTORY_WINDOW_NAME;
    const ID: SchemaId = HISTORY_WINDOW_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HistoryWindow { micros: Some(self.micros) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryWindow::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::HistoryWindow> for HistoryWindow {
    type Error = Anomaly;

    fn try_from(window: proto::HistoryWindow) -> Result<Self> {
        let micros = window.micros.ok_or_else(|| invalid("A history window requires its duration in microseconds"))?;
        Ok(Self { micros })
    }
}

/// Records that an erase keyring swap punctured objects for the erase at `erase` in `issuer`'s lineage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Punctured {
    pub issuer: DatabaseId,
    pub erase: Version,
}

impl Schema for Punctured {
    const NAME: &'static str = PUNCTURED_NAME;
    const ID: SchemaId = PUNCTURED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::Punctured {
            issuer: Some(self.issuer.0.to_vec()),
            erase: Some(self.erase.0),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::Punctured::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::Punctured> for Punctured {
    type Error = Anomaly;

    fn try_from(punctured: proto::Punctured) -> Result<Self> {
        let issuer = punctured.issuer.and_then(|bytes| bytes.try_into().ok())
            .map(DatabaseId)
            .ok_or_else(|| invalid("A puncture record requires a 16-byte issuer database id"))?;
        let erase = punctured.erase.ok_or_else(|| invalid("A puncture record requires its erase version"))?;
        Ok(Self { issuer, erase: Version(erase) })
    }
}

/// Inherited ancestor erasures applied to this database's fold. Masking.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LineageMask {
    pub erases: Vec<(DatabaseId, Version)>,
}

impl Schema for LineageMask {
    const NAME: &'static str = LINEAGE_MASK_NAME;
    const ID: SchemaId = LINEAGE_MASK_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.erases.is_empty() {
            return Err(invalid("A lineage mask names at least one ancestor erase"));
        }
        Ok(proto::LineageMask {
            erases: self.erases.iter().map(|(database_id, position)| proto::LineageMaskEntry {
                database_id: Some(database_id.0.to_vec()),
                position: Some(position.0),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::LineageMask::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::LineageMask> for LineageMask {
    type Error = Anomaly;

    fn try_from(mask: proto::LineageMask) -> Result<Self> {
        if mask.erases.is_empty() {
            return Err(invalid("A lineage mask names at least one ancestor erase"));
        }
        let erases = mask.erases.into_iter().map(|entry| {
            let database_id = entry.database_id.and_then(|bytes| bytes.try_into().ok())
                .map(DatabaseId)
                .ok_or_else(|| invalid("A lineage mask names its ancestor by 16 bytes"))?;
            let position = entry.position.ok_or_else(|| invalid("A lineage mask entry requires its position"))?;
            Ok((database_id, Version(position)))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Self { erases })
    }
}

/// Installs a new census register declaration version.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CensusRegisterEdit {
    pub previous: u32,
    pub declaration: rtdb_format::census::CensusRegister,
}

impl CensusRegisterEdit {
    pub(crate) fn to_proto(&self) -> proto::CensusRegisterEdit {
        let proto::CensusDeclaration { version, groups, counters } = declaration_to_proto(&self.declaration);
        proto::CensusRegisterEdit { previous: Some(self.previous), version, groups, counters }
    }
}

/// A census declaration as its protobuf messages carry it.
pub(crate) fn declaration_to_proto(declaration: &rtdb_format::census::CensusRegister) -> proto::CensusDeclaration {
    proto::CensusDeclaration {
        version: Some(declaration.version()),
        groups: declaration.groups().iter().map(|group| proto::CensusGroup {
            name: Some(group.name.clone()),
            schema: Some(group.table.schema.clone()),
            table: Some(group.table.table.clone()),
            selector: Some(proto::CensusSelector { kind: Some(match &group.selector {
                rtdb_format::place::Selector::Places(places) => proto::census_selector::Kind::Places(
                    proto::census_selector::Places { places: places.iter().cloned().collect() },
                ),
                rtdb_format::place::Selector::Family(family) => proto::census_selector::Kind::Family(family.clone()),
            }) }),
        }).collect(),
        counters: declaration.counters().iter().map(|counter| proto::CensusCounter {
            name: Some(counter.name.clone()),
            schema: Some(counter.table.schema.clone()),
            table: Some(counter.table.table.clone()),
            key: Some(counter.key.clone()),
            field: Some(counter.field.clone()),
        }).collect(),
    }
}

/// The census declaration a protobuf message carries, refusing any absent field and any declaration
/// [`rtdb_format::census::CensusRegister::with_counters`] refuses.
pub(crate) fn declaration_from_proto(declaration: proto::CensusDeclaration) -> Result<rtdb_format::census::CensusRegister> {
    let version = declaration.version.ok_or_else(|| invalid("A census declaration requires its version"))?;
    let groups = declaration.groups.into_iter().map(|group| {
        let name = group.name.ok_or_else(|| invalid("A census group requires its name"))?;
        let schema = group.schema.ok_or_else(|| invalid("A census group requires its schema"))?;
        let table = group.table.ok_or_else(|| invalid("A census group requires its table"))?;
        let selector = match group.selector.and_then(|selector| selector.kind) {
            Some(proto::census_selector::Kind::Places(places)) => {
                rtdb_format::place::Selector::Places(places.places.into_iter().collect())
            }
            Some(proto::census_selector::Kind::Family(family)) => rtdb_format::place::Selector::Family(family),
            None => return Err(invalid("A census group requires its selector")),
        };
        Ok(rtdb_format::census::CensusGroup { name, table: rtdb_value::id::TableRef::new(schema, table), selector })
    }).collect::<Result<Vec<_>>>()?;
    let counters = declaration.counters.into_iter().map(|counter| {
        let name = counter.name.ok_or_else(|| invalid("A census counter requires its name"))?;
        let schema = counter.schema.ok_or_else(|| invalid("A census counter requires its schema"))?;
        let table = counter.table.ok_or_else(|| invalid("A census counter requires its table"))?;
        let key = counter.key.ok_or_else(|| invalid("A census counter requires its key"))?;
        let field = counter.field.ok_or_else(|| invalid("A census counter requires its field"))?;
        Ok(rtdb_format::census::CensusCounter {
            name,
            table: rtdb_value::id::TableRef::new(schema, table),
            key,
            field,
        })
    }).collect::<Result<Vec<_>>>()?;
    rtdb_format::census::CensusRegister::with_counters(version, groups, counters)
}

impl Schema for CensusRegisterEdit {
    const NAME: &'static str = CENSUS_REGISTER_EDIT_NAME;
    const ID: SchemaId = CENSUS_REGISTER_EDIT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(self.to_proto().encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::CensusRegisterEdit::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::CensusRegisterEdit> for CensusRegisterEdit {
    type Error = Anomaly;

    fn try_from(edit: proto::CensusRegisterEdit) -> Result<Self> {
        let previous = edit.previous.ok_or_else(|| invalid("A census register edit requires its previous version"))?;
        let declaration = declaration_from_proto(proto::CensusDeclaration {
            version: edit.version, groups: edit.groups, counters: edit.counters,
        })?;
        Ok(Self { previous, declaration })
    }
}

/// The persisted census snapshot digest for one shard, written before appending the entry that installs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistedCensus {
    pub shard: rtdb_format::log_record::shard::ShardId,
    pub digest: [u8; 32],
}

/// Persisted census snapshot digests carried alongside a census-changing entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CensusSnapshot {
    pub entries: Vec<PersistedCensus>,
}

impl Schema for CensusSnapshot {
    const NAME: &'static str = CENSUS_SNAPSHOT_NAME;
    const ID: SchemaId = CENSUS_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.entries.is_empty() {
            return Err(invalid("A census snapshot section requires at least one shard entry"));
        }
        Ok(proto::CensusSnapshot { entries: persisted_to_proto(&self.entries)? }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::CensusSnapshot::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::CensusSnapshot> for CensusSnapshot {
    type Error = Anomaly;

    fn try_from(snapshot: proto::CensusSnapshot) -> Result<Self> {
        if snapshot.entries.is_empty() {
            return Err(invalid("A census snapshot section requires at least one shard entry"));
        }
        Ok(Self { entries: persisted_from_proto(snapshot.entries)? })
    }
}

/// Persisted census digests as their protobuf entries carry them, refusing a shard named twice.
pub(crate) fn persisted_to_proto(entries: &[PersistedCensus]) -> Result<Vec<proto::PersistedCensusEntry>> {
    let mut seen = BTreeSet::new();
    entries.iter().map(|entry| {
        if !seen.insert(entry.shard) {
            return Err(invalid("A census snapshot names a shard more than once"));
        }
        Ok(proto::PersistedCensusEntry { shard: Some(entry.shard.0), digest: Some(entry.digest.to_vec()) })
    }).collect()
}

/// The persisted census digests protobuf entries carry, refusing an absent field and a shard named twice.
pub(crate) fn persisted_from_proto(entries: Vec<proto::PersistedCensusEntry>) -> Result<Vec<PersistedCensus>> {
    let mut seen = BTreeSet::new();
    entries.into_iter().map(|entry| {
        let shard = rtdb_format::log_record::shard::ShardId(
            entry.shard.ok_or_else(|| invalid("A persisted census entry requires its shard id"))?,
        );
        if !seen.insert(shard) {
            return Err(invalid("A census snapshot names a shard more than once"));
        }
        let digest = entry.digest.and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invalid("A persisted census entry requires a 32-byte digest"))?;
        Ok(PersistedCensus { shard, digest })
    }).collect()
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_idle_marker_section_round_trips_and_only_it_classifies_a_frame_as_a_marker() {
        use rtdb_format::log_record::Record;

        assert_eq!(IdleMarker::try_decode(&IdleMarker.encode().unwrap()).unwrap(), IdleMarker);
        assert!(IdleMarker::try_decode(&[0xff]).is_err());
        let marker = idle_marker();
        assert_eq!(marker.sections().len(), 1);
        assert_eq!(marker.sections()[0].family(), IdleMarker::NAME);
        assert_eq!(marker.decode_section::<IdleMarker>().unwrap(), Some(IdleMarker));
        assert!(is_idle_marker(&Record::Beacon, &marker));
        // The bare beacon (park, tip seal, lease) and a sections entry of another family are real frames.
        assert!(!is_idle_marker(&Record::Beacon, &Entry::default()));
        let other = Entry::single(&HistoryWindow { micros: 1 }).unwrap();
        assert!(!is_idle_marker(&Record::Beacon, &other));
        assert_eq!(IdleMarker::NAME, "rtdb.fold.IdleMarker");
    }

    #[test]
    fn retention_and_erasure_sections_round_trip_and_refuse_absent_fields() {
        let pin = HistoryPin {
            name: "feed".into(),
            time: 150,
            expires: 350,
            after: Some(Version(7)),
            original_at: Some(Version(8)),
        };
        assert_eq!(HistoryPin::try_decode(&pin.encode().unwrap()).unwrap(), pin);
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: None, time: Some(1), expires: Some(2), after: None, original_at: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: None, expires: Some(2), after: None, original_at: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: Some(1), expires: None, after: None, original_at: None }.encode_to_vec()).is_err());

        let released = HistoryPinReleased { name: "nightly".into() };
        assert_eq!(HistoryPinReleased::try_decode(&released.encode().unwrap()).unwrap(), released);
        assert!(HistoryPinReleased::try_decode(&proto::HistoryPinReleased { name: None }.encode_to_vec()).is_err());

        let window = HistoryWindow { micros: 35 * 24 * 60 * 60 * 1_000_000 };
        assert_eq!(HistoryWindow::try_decode(&window.encode().unwrap()).unwrap(), window);
        assert!(HistoryWindow::try_decode(&proto::HistoryWindow { micros: None }.encode_to_vec()).is_err());

        let punctured = Punctured { issuer: DatabaseId([11; 16]), erase: Version(4) };
        assert_eq!(Punctured::try_decode(&punctured.encode().unwrap()).unwrap(), punctured);
        assert!(Punctured::try_decode(&proto::Punctured { issuer: None, erase: Some(4) }.encode_to_vec()).is_err());
        assert!(Punctured::try_decode(&proto::Punctured { issuer: Some(vec![1; 15]), erase: Some(4) }.encode_to_vec()).is_err());
        assert!(Punctured::try_decode(&proto::Punctured { issuer: Some(vec![1; 16]), erase: None }.encode_to_vec()).is_err());

        let mask = LineageMask { erases: vec![(DatabaseId([1; 16]), Version(5)), (DatabaseId([2; 16]), Version(9))] };
        assert_eq!(LineageMask::try_decode(&mask.encode().unwrap()).unwrap(), mask);
        assert!(LineageMask { erases: Vec::new() }.encode().is_err());
        assert!(LineageMask::try_decode(&proto::LineageMask { erases: Vec::new() }.encode_to_vec()).is_err());

        let register = rtdb_format::census::CensusRegister::with_counters(
            2,
            vec![rtdb_format::census::CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_format::place::Selector::Family(b"d".to_vec()) }],
            vec![rtdb_format::census::CensusCounter {
                name: "balance".into(),
                table: rtdb_value::id::TableRef::new("public", "balances"),
                key: b"one".to_vec(),
                field: rtdb_format::census::COUNTER_FIELD.into(),
            }],
        ).unwrap();
        let edit = CensusRegisterEdit { previous: 1, declaration: register };
        assert_eq!(CensusRegisterEdit::try_decode(&edit.encode().unwrap()).unwrap(), edit);
        assert!(CensusRegisterEdit::try_decode(&proto::CensusRegisterEdit {
            previous: None, version: Some(2), groups: Vec::new(), counters: Vec::new(),
        }.encode_to_vec()).is_err());

        let snapshot = CensusSnapshot {
            entries: vec![PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [13; 32] }],
        };
        assert_eq!(CensusSnapshot::try_decode(&snapshot.encode().unwrap()).unwrap(), snapshot);
        assert!(CensusSnapshot { entries: Vec::new() }.encode().is_err());
        assert!(CensusSnapshot::try_decode(&proto::CensusSnapshot { entries: Vec::new() }.encode_to_vec()).is_err());
    }
}
