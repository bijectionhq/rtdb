//! Owner-defined persisted history sections folded by `rtdb-fold-persisted`.

pub mod catalog;
pub mod rows;
mod addresses;
mod text_erase;
mod text_writes;
pub use catalog::{BATCH_SEAL_BYTES, CatalogPublish, FlushCut, Removed, RootPublish, SketchesDropped};
pub use addresses::{KeyedRowAddress, RowAddress, RowAddresses, RowSlot};
pub use rows::TxBatch;
pub use text_erase::{TextEraseCorrections, TextErasePartitions, TextEraseSources};
pub use text_writes::{SqlTextWriteEdit, SqlTextWriteProjections, TextEvidenceShare, TextWriteEdit, TextWriteProjections, TextWriteUpdates};

use std::collections::BTreeSet;

use prost::Message;
use rtdb_value::schema::{Ancestor, Schema, SchemaId};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Result},
};

use crate::{
    proto,
    schemas::{
        CENSUS_REGISTER_EDIT_ID, CENSUS_REGISTER_EDIT_NAME, CENSUS_SNAPSHOT_ID, CENSUS_SNAPSHOT_NAME,
        HISTORY_PIN_ID, HISTORY_PIN_NAME, HISTORY_PIN_RELEASED_ID, HISTORY_PIN_RELEASED_NAME,
        HISTORY_FLOOR_RAISED_ID, HISTORY_FLOOR_RAISED_NAME, HISTORY_WINDOW_ID, HISTORY_WINDOW_NAME, LINEAGE_MASK_ID, LINEAGE_MASK_NAME,
        PUNCTURED_ID, PUNCTURED_NAME,
    },
};

/// Holds this database's history from system time `time` (microseconds) under `name` until `expires`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryPin {
    pub name: String,
    pub time: i64,
    pub expires: i64,
    pub after: Option<Version>,
    pub original_at: Option<Version>,
    pub cursor_started: Option<i64>,
}

impl Schema for HistoryPin {
    const NAME: &'static str = HISTORY_PIN_NAME;
    const ID: SchemaId = HISTORY_PIN_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: crate::schemas::NAMED_HISTORY_PIN_ID, decode_and_upgrade: Self::decode_named,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HistoryPin {
            name: Some(self.name.clone()),
            time: Some(self.time),
            expires: Some(self.expires),
            after: self.after.map(|version| version.0),
            original_at: self.original_at.map(|version| version.0),
            cursor_started_at_micros: self.cursor_started,
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryPin::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl HistoryPin {
    fn decode_named(bytes: &[u8]) -> Result<Self> {
        let pin = Self::try_decode(bytes)?;
        if pin.cursor_started.is_some() {
            return Err(invalid("The named pin schema cannot encode a cursor enrollment"));
        }
        Ok(pin)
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
            cursor_started: pin.cursor_started_at_micros,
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
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: crate::schemas::NAMED_HISTORY_PIN_RELEASED_ID, decode_and_upgrade: Self::try_decode,
    }];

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
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: crate::schemas::NAMED_HISTORY_WINDOW_ID, decode_and_upgrade: Self::try_decode,
    }];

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

/// Raises the database's history floor to its batch at `position`, whose system time is `time` (microseconds): reads
/// below it are refused `CutRetired` from the record on, and the history below it becomes collectable. A raise is
/// monotone: the head refuses one that does not lie above the floor it raised last (spec/history.allium `RaiseFloor`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryFloorRaised {
    pub position: Version,
    pub time: i64,
}

impl Schema for HistoryFloorRaised {
    const NAME: &'static str = HISTORY_FLOOR_RAISED_NAME;
    const ID: SchemaId = HISTORY_FLOOR_RAISED_ID;
    const ANCESTORS: &'static [Ancestor<Self>] = &[Ancestor {
        id: crate::schemas::NAMED_HISTORY_FLOOR_RAISED_ID, decode_and_upgrade: Self::try_decode,
    }];

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::HistoryFloorRaised { position: Some(self.position.0), time: Some(self.time) }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryFloorRaised::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::HistoryFloorRaised> for HistoryFloorRaised {
    type Error = Anomaly;

    fn try_from(raised: proto::HistoryFloorRaised) -> Result<Self> {
        let position = raised.position.ok_or_else(|| invalid("A history floor raise requires its position"))?;
        let time = raised.time.ok_or_else(|| invalid("A history floor raise requires its system time"))?;
        Ok(Self { position: Version(position), time })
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
    /// The counted rows the erases end, captured payload-free at their owners before the mask applied (SHARD-v2 R44). Additive:
    /// empty at one shard and in a record written before it.
    pub rows: Vec<crate::history::MaskedRow>,
    /// The erase marks of the rows the erases name, which every owner retires from the text sources it holds when the record
    /// folds (SHARD-v2 R57 §3.1, R51): no owner can read the ancestor's ledger at a replay. Additive: empty at one shard, where
    /// the record's `TextEraseCorrections` section carries the evidence, and in a record written before it.
    pub subjects: crate::history::MaskedTextSubjects,
}

impl Schema for LineageMask {
    const NAME: &'static str = LINEAGE_MASK_NAME;
    const ID: SchemaId = LINEAGE_MASK_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.erases.is_empty() {
            return Err(invalid("A lineage mask names at least one ancestor erase"));
        }
        for ((issuer_slot, _, _), marks) in &self.subjects {
            let (_, through) = self.erases.get(*issuer_slot as usize)
                .ok_or_else(|| invalid("A lineage mask subject names an unknown issuer slot"))?;
            if !marks.within_prefix(through.0) {
                return Err(invalid("A lineage mask subject lies beyond its issuer prefix"));
            }
        }
        Ok(proto::LineageMask {
            erases: self.erases.iter().map(|(database_id, position)| proto::LineageMaskEntry {
                database_id: Some(database_id.0.to_vec()),
                position: Some(position.0),
                reflected_at: None,
            }).collect(),
            rows: self.rows.iter().map(masked_row_to_proto).collect(),
            subjects: self.subjects.iter().map(masked_subject_to_proto).collect(),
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
            if entry.reflected_at.is_some() { return Err(invalid("A lineage mask record takes its version from its frame")); }
            let database_id = entry.database_id.and_then(|bytes| bytes.try_into().ok())
                .map(DatabaseId)
                .ok_or_else(|| invalid("A lineage mask names its ancestor by 16 bytes"))?;
            let position = entry.position.ok_or_else(|| invalid("A lineage mask entry requires its position"))?;
            Ok((database_id, Version(position)))
        }).collect::<Result<Vec<_>>>()?;
        let rows = mask.rows.into_iter().map(masked_row_of_proto).collect::<Result<Vec<_>>>()?;
        let mut subjects = crate::history::MaskedTextSubjects::new();
        for subject in mask.subjects {
            let (address, marks) = masked_subject_of_proto(subject)?;
            let (_, through) = erases.get(address.0 as usize)
                .ok_or_else(|| invalid("A lineage mask subject names an unknown issuer slot"))?;
            if !marks.within_prefix(through.0) {
                return Err(invalid("A lineage mask subject lies beyond its issuer prefix"));
            }
            if subjects.insert(address, marks).is_some() {
                return Err(invalid("A lineage mask names a row's erase marks twice for one issuer"));
            }
        }
        Ok(Self { erases, rows, subjects })
    }
}

fn masked_row_to_proto(row: &crate::history::MaskedRow) -> proto::MaskedRowEntry {
    proto::MaskedRowEntry {
        schema: Some(row.table.schema.clone()), table: Some(row.table.table.clone()), generation: Some(row.generation),
        place: Some(row.place.clone()),
        cell: match row.cell { rtdb_value::cell::Cell::Home => None, rtdb_value::cell::Cell::At(cell) => Some(cell) },
        row: Some(row.row.to_vec()), version_time: Some(row.version.0), version_position: Some(row.version.1), version_ordinal: Some(row.version.2), deadline: row.deadline,
        projections: row.projections.iter().map(|projection| projection.to_vec()).collect(),
        groups: row.groups.iter().map(|group| proto::MaskedGroupEntry {
            projection: Some(group.projection.to_vec()), expiry_folded: Some(group.expiry_folded),
            ordered_group: Some(group.group.key().to_vec()),
            sums_i128: group.group.sums().iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
        }).collect(),
    }
}

fn masked_subject_to_proto(
    ((issuer_slot, table, iid), marks): (&(u32, rtdb_value::id::TableRef, rtdb_value::id::Iid), &crate::history::InheritedEraseMarks),
) -> proto::MaskedSubjectEntry {
    proto::MaskedSubjectEntry {
        issuer_slot: Some(*issuer_slot),
        schema: Some(table.schema.clone()), table: Some(table.table.clone()), row: Some(iid.0.to_vec()),
        through_time: marks.through.map(|mark| mark.time.0), through_version: marks.through.map(|mark| mark.version), through_ordinal: marks.through.map(|mark| mark.ordinal),
        exact: marks.exact.iter().map(|mark| proto::MaskedVersionMark { time: Some(mark.time.0), version: Some(mark.version), ordinal: Some(mark.ordinal) }).collect(),
    }
}

fn masked_subject_of_proto(
    subject: proto::MaskedSubjectEntry,
) -> Result<((u32, rtdb_value::id::TableRef, rtdb_value::id::Iid), crate::history::InheritedEraseMarks)> {
    use rtdb_fold_core::erasure::EraseMark;
    let missing = || invalid("A lineage mask subject requires its issuer slot, table, row and marks");
    let through = match (subject.through_time, subject.through_version, subject.through_ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Some(EraseMark { time: rtdb_value::timestamp::Timestamp(time), version, ordinal }),
        (None, None, None) => None,
        _ => return Err(missing()),
    };
    let exact = subject.exact.into_iter().map(|mark| match (mark.time, mark.version, mark.ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Ok(EraseMark { time: rtdb_value::timestamp::Timestamp(time), version, ordinal }),
        _ => Err(missing()),
    }).collect::<Result<std::collections::BTreeSet<_>>>()?;
    if through.is_none() && exact.is_empty() { return Err(missing()); }
    let table = rtdb_value::id::TableRef::new(subject.schema.ok_or_else(missing)?, subject.table.ok_or_else(missing)?);
    let row: [u8; 16] = subject.row.and_then(|bytes| bytes.try_into().ok()).ok_or_else(missing)?;
    let issuer_slot = subject.issuer_slot.ok_or_else(missing)?;
    Ok(((issuer_slot, table, rtdb_value::id::Iid(row)), crate::history::InheritedEraseMarks { through, exact }))
}

fn masked_row_of_proto(row: proto::MaskedRowEntry) -> Result<crate::history::MaskedRow> {
    let missing = || invalid("A lineage mask row requires every field of its evidence");
    let place = row.place.ok_or_else(missing)?;
    let projections = row.projections.into_iter().map(|bytes| bytes.try_into().map_err(|_| missing())).collect::<Result<Vec<[u8; 32]>>>()?;
    let mut groups: Vec<crate::history::MaskedGroup> = Vec::with_capacity(row.groups.len());
    for entry in row.groups {
        let projection: [u8; 32] = entry.projection.and_then(|bytes| bytes.try_into().ok()).ok_or_else(missing)?;
        let sums = entry.sums_i128.into_iter()
            .map(|sum| <[u8; 16]>::try_from(sum).map(i128::from_be_bytes).map_err(|_| missing()))
            .collect::<Result<Vec<_>>>()?;
        let group = rtdb_index::kept_total::KeptGroup::new(entry.ordered_group.ok_or_else(missing)?, sums).ok_or_else(missing)?;
        // A group is one of the row's own projections, once, at the row's own place.
        if !projections.contains(&projection) || groups.iter().any(|held| held.projection == projection)
            || !rtdb_value::index_key::split_ordered_place(group.key()).is_some_and(|(at, _)| at == place.as_slice())
        {
            return Err(invalid("A lineage mask row's group must be one of its projections, once, at its place"));
        }
        groups.push(crate::history::MaskedGroup { projection, expiry_folded: entry.expiry_folded.ok_or_else(missing)?, group });
    }
    Ok(crate::history::MaskedRow {
        table: rtdb_value::id::TableRef::new(row.schema.ok_or_else(missing)?, row.table.ok_or_else(missing)?),
        generation: row.generation.ok_or_else(missing)?,
        place,
        cell: row.cell.map_or(rtdb_value::cell::Cell::Home, rtdb_value::cell::Cell::At),
        row: row.row.and_then(|bytes| bytes.try_into().ok()).ok_or_else(missing)?,
        version: (row.version_time.ok_or_else(missing)?, row.version_position.ok_or_else(missing)?, row.version_ordinal.ok_or_else(missing)?),
        deadline: row.deadline,
        projections,
        groups,
    })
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
                rtdb_value::place::Selector::Places(places) => proto::census_selector::Kind::Places(
                    proto::census_selector::Places { places: places.iter().cloned().collect() },
                ),
                rtdb_value::place::Selector::Family(family) => proto::census_selector::Kind::Family(family.clone()),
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
                rtdb_value::place::Selector::Places(places.places.into_iter().collect())
            }
            Some(proto::census_selector::Kind::Family(family)) => rtdb_value::place::Selector::Family(family),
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
    fn named_pin_frames_replay_under_the_pre_cursor_descriptor() -> Result<()> {
        use crate::history::DbHead;
        use rtdb_value::{schema::Framed, timestamp::Timestamp};

        let pin = HistoryPin {
            name: "nightly".into(), time: 10, expires: 100, after: Some(Version(2)),
            original_at: None, cursor_started: None,
        };
        let prior = crate::schemas::NAMED_HISTORY_PIN_ID;
        assert_ne!(prior, HistoryPin::ID);
        let frame = Framed::from_parts(HistoryPin::NAME.into(), prior, pin.encode()?);
        let head = DbHead::genesis([1; 16]);
        assert_eq!(head.fold_control(&frame, 3)?.oldest_pin(), Some(Timestamp(10)));

        let cursor = HistoryPin { cursor_started: Some(20), ..pin };
        let invalid = Framed::from_parts(HistoryPin::NAME.into(), prior, cursor.encode()?);
        assert!(invalid.decode::<HistoryPin>().is_err());
        Ok(())
    }

    #[test]
    fn retention_and_erasure_sections_round_trip_and_refuse_absent_fields() {
        let pin = HistoryPin {
            name: "feed".into(),
            time: 150,
            expires: 350,
            after: Some(Version(7)),
            original_at: Some(Version(8)),
            cursor_started: Some(33),
        };
        assert_eq!(HistoryPin::try_decode(&pin.encode().unwrap()).unwrap(), pin);
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: None, time: Some(1), expires: Some(2), after: None, original_at: None, cursor_started_at_micros: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: None, expires: Some(2), after: None, original_at: None, cursor_started_at_micros: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: Some(1), expires: None, after: None, original_at: None, cursor_started_at_micros: None }.encode_to_vec()).is_err());

        let released = HistoryPinReleased { name: "nightly".into() };
        assert_eq!(HistoryPinReleased::try_decode(&released.encode().unwrap()).unwrap(), released);
        assert!(HistoryPinReleased::try_decode(&proto::HistoryPinReleased { name: None }.encode_to_vec()).is_err());

        let window = HistoryWindow { micros: 35 * 24 * 60 * 60 * 1_000_000 };
        assert_eq!(HistoryWindow::try_decode(&window.encode().unwrap()).unwrap(), window);
        assert!(HistoryWindow::try_decode(&proto::HistoryWindow { micros: None }.encode_to_vec()).is_err());
        let raised = HistoryFloorRaised { position: Version(7), time: 70 };
        assert_eq!(HistoryFloorRaised::try_decode(&raised.encode().unwrap()).unwrap(), raised);
        assert!(HistoryFloorRaised::try_decode(&proto::HistoryFloorRaised { position: Some(7), time: None }.encode_to_vec()).is_err());

        let punctured = Punctured { issuer: DatabaseId([11; 16]), erase: Version(4) };
        assert_eq!(Punctured::try_decode(&punctured.encode().unwrap()).unwrap(), punctured);
        assert!(Punctured::try_decode(&proto::Punctured { issuer: None, erase: Some(4) }.encode_to_vec()).is_err());
        assert!(Punctured::try_decode(&proto::Punctured { issuer: Some(vec![1; 15]), erase: Some(4) }.encode_to_vec()).is_err());
        assert!(Punctured::try_decode(&proto::Punctured { issuer: Some(vec![1; 16]), erase: None }.encode_to_vec()).is_err());

        let mask = LineageMask {
            erases: vec![(DatabaseId([1; 16]), Version(5)), (DatabaseId([2; 16]), Version(9))],
            rows: vec![crate::history::MaskedRow {
                table: rtdb_value::id::TableRef::new("app", "rows"), generation: 2, place: b"eu".to_vec(), cell: rtdb_value::cell::Cell::At(7),
                row: [3; 16], version: (90, 8, 1), deadline: Some(500), projections: vec![[7; 32], [8; 32]],
                groups: vec![crate::history::MaskedGroup {
                    projection: [8; 32], expiry_folded: true,
                    group: rtdb_index::kept_total::KeptGroup::new(rtdb_value::index_key::ordered_place(b"eu"), vec![i128::MIN, 5]).unwrap(),
                }],
            }],
            subjects: crate::history::MaskedTextSubjects::from([
                ((0, rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::id::Iid([3; 16])), crate::history::InheritedEraseMarks {
                    through: Some(rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(80), version: 0, ordinal: 2 }),
                    exact: std::collections::BTreeSet::from([rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(95), version: 0, ordinal: 4 }]),
                }),
                ((1, rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::id::Iid([3; 16])), crate::history::InheritedEraseMarks {
                    through: None,
                    exact: std::collections::BTreeSet::from([rtdb_fold_core::erasure::EraseMark { time: rtdb_value::timestamp::Timestamp(96), version: 0, ordinal: 1 }]),
                }),
            ]),
        };
        assert_eq!(LineageMask::try_decode(&mask.encode().unwrap()).unwrap(), mask);
        assert!(LineageMask { erases: Vec::new(), rows: Vec::new(), subjects: Default::default() }.encode().is_err());
        assert!(LineageMask::try_decode(&proto::LineageMask { erases: Vec::new(), rows: Vec::new(), subjects: Vec::new() }.encode_to_vec()).is_err());
        // A subject that marks nothing, or names one row twice, is no record.
        let mut empty = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        empty.subjects[0].through_time = None;
        empty.subjects[0].through_ordinal = None;
        empty.subjects[0].exact.clear();
        assert!(LineageMask::try_decode(&empty.encode_to_vec()).is_err());
        let mut twice = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        twice.subjects.push(twice.subjects[0].clone());
        assert!(LineageMask::try_decode(&twice.encode_to_vec()).is_err());
        let mut issuer = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        issuer.subjects[0].issuer_slot = None;
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        issuer.subjects[0].issuer_slot = Some(2);
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        issuer.subjects[0].issuer_slot = Some(0);
        issuer.subjects[0].through_version = Some(6);
        assert!(LineageMask::try_decode(&issuer.encode_to_vec()).is_err());
        // SHARD-v2 R44: a group names one of its row's projections, once, at the row's own place.
        let regroup = |edit: &dyn Fn(&mut proto::MaskedGroupEntry)| {
            let mut frame = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
            edit(&mut frame.rows[0].groups[0]);
            LineageMask::try_decode(&frame.encode_to_vec())
        };
        assert!(regroup(&|group| group.projection = Some(vec![9; 32])).is_err(), "a group of no projection of the row");
        assert!(regroup(&|group| group.ordered_group = Some(rtdb_value::index_key::ordered_place(b"us"))).is_err(), "a group at another place");
        assert!(regroup(&|group| { group.sums_i128[0].pop(); }).is_err(), "a coefficient of another width");
        let mut doubled = proto::LineageMask::decode(mask.encode().unwrap().as_slice()).unwrap();
        let duplicate = doubled.rows[0].groups[0].clone();
        doubled.rows[0].groups.push(duplicate);
        assert!(LineageMask::try_decode(&doubled.encode_to_vec()).is_err(), "one projection grouped twice");

        let register = rtdb_format::census::CensusRegister::with_counters(
            2,
            vec![rtdb_format::census::CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"d".to_vec()) }],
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

    /// SHARD-v2 R57 §3.1 (#3): a shared place's text evidence is split by the cell of each source row. An owner keeps the
    /// records of the rows at its own cells, never another owner's, and no label partition of the place, which sums every
    /// owner's rows; a place one shard owns keeps its evidence whole, and a place the owner holds no cell of none of it.
    #[test]
    fn a_shared_place_s_text_evidence_is_split_by_the_cells_of_its_rows() -> Result<()> {
        use std::collections::BTreeMap;
        use rtdb_index::{projection::VersionId, section::SectionKey, text::epochs::{CorpusDelta, PartitionDelta, SourceErase}};
        use rtdb_value::{coord::{Cut, TimedCut}, id::TableRef, timestamp::Timestamp};

        let cut = TimedCut { basis: Cut::new([1; 16], 12), system_time: Timestamp(120) };
        let key = SectionKey { table: TableRef::new("app", "docs"), identity: [3; 32], generation: 2 };
        // Guessed fixture: rows 1 and 2 lie at cells this owner owns, row 3 at another owner's.
        let row = |id: u8| VersionId { iid: [id; 16], system_from: 100, version: 0, ordinal: 1 };
        let mine = |iid: [u8; 16]| iid[0] != 3;
        let document = |sign| (None, PartitionDelta {
            corpus: CorpusDelta { documents: sign, length: sign, frequencies: Default::default() }, ..PartitionDelta::default()
        });
        let changes = BTreeMap::from([(row(1), document(1)), (row(3), document(1))]);
        let share = |place: &[u8]| -> Result<TextEvidenceShare> { Ok(match place {
            b"shared" => TextEvidenceShare::Cells,
            b"whole" => TextEvidenceShare::Whole,
            _ => TextEvidenceShare::Nothing,
        }) };
        let writes = TextWriteUpdates::new(cut, TextWriteProjections::from([(key.clone(), BTreeMap::from([
            (b"shared".to_vec(), TextWriteEdit::Advance(changes.clone())),
            (b"whole".to_vec(), TextWriteEdit::Advance(changes.clone())),
            (b"foreign".to_vec(), TextWriteEdit::Advance(changes.clone())),
        ]))]), SqlTextWriteProjections::new())?;
        let kept = writes.retaining_places(|_, place| share(place), |_, place| share(place), &mine)?.unwrap();
        let places = &kept.projections()[&key];
        assert_eq!(places[b"shared".as_slice()], TextWriteEdit::Advance(BTreeMap::from([(row(1), document(1))])), "only this owner's rows");
        assert_eq!(places[b"whole".as_slice()], TextWriteEdit::Advance(changes.clone()), "a place one shard owns is kept whole");
        assert!(!places.contains_key(b"foreign".as_slice()));

        let address = |place: &[u8]| (key.clone(), place.to_vec());
        let erased = TextEraseCorrections::from_transitions(cut, BTreeMap::from([
            (address(b"shared"), BTreeMap::new()), (address(b"theirs"), BTreeMap::new()),
        ]), BTreeMap::from([
            (address(b"shared"), SourceErase { retired: [row(2), row(3)].into_iter().collect(), changes: changes.clone() }),
            (address(b"theirs"), SourceErase { retired: [row(3)].into_iter().collect(), changes: BTreeMap::new() }),
        ]))?;
        let share = |place: &[u8]| -> Result<TextEvidenceShare> {
            Ok(if place == b"shared" || place == b"theirs" { TextEvidenceShare::Cells } else { TextEvidenceShare::Nothing })
        };
        let kept = erased.retaining_places(|_, place| share(place), &mine)?.unwrap();
        let edit = &kept.source_transitions()[&address(b"shared")];
        assert_eq!(edit.retired, [row(2)].into_iter().collect(), "an owner retires only its own rows' records");
        assert_eq!(edit.changes, BTreeMap::from([(row(1), document(1))]));
        assert!(!kept.covers(&key, b"theirs"), "a place where none of the erased rows are this owner's keeps nothing");

        let numeric = TextEraseCorrections::new(cut, BTreeMap::from([(address(b"shared"), BTreeMap::from([(None, Default::default())]))]))?;
        assert!(numeric.retaining_places(|_, place| share(place), &mine).is_err(), "numeric evidence cannot be split by cell");
        Ok(())
    }
}
