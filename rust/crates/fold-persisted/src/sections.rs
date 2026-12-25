//! Owner-defined persisted history sections folded by `rtdb-fold-persisted`.

pub mod catalog;
pub mod rows;
mod addresses;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod fields;
mod ordered_codec;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plain;
mod text_erase;
mod text_writes;
use rtdb_value::coord::HOME_OWNER;
pub(crate) use catalog::opened_base;
pub use catalog::{BATCH_SEAL_BYTES, CatalogPublish, FOLD_ENCODER, FlushCut, Removed, RootPublish, SketchesDropped};
pub use plain::{HistoryFloorRaised, HistoryPinRequestRefused, HistoryWindow, Punctured, RootCovered};
pub use addresses::{KeyedRowAddress, RowAddress, RowAddresses, RowSlot};
pub use rows::TxBatch;
pub use text_erase::{TextEraseCorrections, TextErasePartitions, TextEraseSources};
pub use text_writes::{SqlTextWriteEdit, SqlTextWriteProjections, TextWriteEdit, TextWriteProjections, TextWriteUpdates};

use std::collections::BTreeSet;

use prost::Message;
use rtdb_value::schema::{Schema, SchemaId};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    proto_field::FieldError,
    timestamp::Timestamp,
};

use crate::{
    proto,
    schemas::{
        CENSUS_REGISTER_EDIT_ID, CENSUS_REGISTER_EDIT_NAME, CENSUS_SNAPSHOT_ID, CENSUS_SNAPSHOT_NAME,
        HISTORY_PIN_ID, HISTORY_PIN_NAME, HISTORY_PIN_RELEASED_ID, HISTORY_PIN_RELEASED_NAME,
        HISTORY_PIN_REQUEST_REFUSED_ID, HISTORY_PIN_REQUEST_REFUSED_NAME,
        HISTORY_FLOOR_RAISED_ID, HISTORY_FLOOR_RAISED_NAME, HISTORY_WINDOW_ID, HISTORY_WINDOW_NAME,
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
    /// The register class the pin is counted in (R45).
    pub class: rtdb_history::history_pin::PinClass,
    /// The request whose receipt settles the pin ([`rtdb_history::history_pin::settle_pin`]).
    pub settling: Option<rtdb_history::history_pin::PinSettling>,
    pub account: Option<rtdb_history::history_pin::PinAccount>,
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
            cursor_started_at_micros: self.cursor_started,
            pin_class: Some(self.class.number()),
            settling_request: self.settling.map(|settling| settling.request.to_vec()),
            settles_on: self.settling.map(|settling| settling.on.number()),
            settling_fence: self.settling.map(|settling| settling.fence.0),
            account: self.account.map(|account| account.id.to_vec()),
            account_quota: self.account.map(|account| account.quota),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::HistoryPin::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::HistoryPin> for HistoryPin {
    type Error = Anomaly;

    fn try_from(pin: proto::HistoryPin) -> Result<Self> {
        use crate::history::folded_fields::PinFields;
        let PinFields {
            name, time, expires, after, original_at, cursor_started_at_micros, pin_class, settling_request, settles_on,
            settling_fence, account, account_quota,
        } = crate::history::folded_fields::pin(pin);
        let name = name.ok_or_else(|| invalid("A history pin requires its name"))?;
        let time = time.ok_or_else(|| invalid("A history pin requires its time"))?;
        let expires = expires.ok_or_else(|| invalid("A history pin requires its expiry"))?;
        let class = pin_class.ok_or_else(|| invalid("A history pin names its register class"))?;
        let class = rtdb_history::history_pin::PinClass::from_number(class)?;
        let settling = settling_of(settling_request, settles_on, settling_fence)?;
        let account = account_of(account, account_quota)?;
        Ok(Self {
            name,
            time,
            expires,
            after: after.map(Version),
            original_at: original_at.map(Version),
            cursor_started: cursor_started_at_micros,
            class,
            settling,
            account,
        })
    }
}

/// A pin's settlement from its record: all three fields or none.
pub(crate) fn settling_of(
    request: Option<Vec<u8>>, on: Option<i32>, fence: Option<i64>,
) -> Result<Option<rtdb_history::history_pin::PinSettling>> {
    match (request, on, fence) {
        (None, None, None) => Ok(None),
        (Some(request), Some(on), Some(fence)) => Ok(Some(rtdb_history::history_pin::PinSettling {
            request: request.try_into().map_err(|_| invalid("A pin's settling request is a 32-byte digest"))?,
            on: rtdb_history::history_pin::SettlesOn::from_number(on)?,
            fence: Timestamp(fence),
        })),
        _ => Err(invalid("A pin names its settling request, the receipt that frees it and its fence together")),
    }
}

pub(crate) fn account_of(id: Option<Vec<u8>>, quota: Option<u32>) -> Result<Option<rtdb_history::history_pin::PinAccount>> {
    match (id, quota) {
        (None, None) => Ok(None),
        (Some(id), Some(quota)) => Ok(Some(rtdb_history::history_pin::PinAccount {
            id: id.try_into().map_err(|_| invalid("A pin's account is a 32-byte id"))?,
            quota,
        })),
        _ => Err(invalid("A pin names its account and the account's quota together")),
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
        Ok(fields::write_text(&self.name))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        Ok(Self { name: fields::read_text(bytes, |raw| std::str::from_utf8(raw).ok().map(str::to_owned)).map_err(unread)? })
    }
}

impl Schema for HistoryPinRequestRefused {
    const NAME: &'static str = HISTORY_PIN_REQUEST_REFUSED_NAME;
    const ID: SchemaId = HISTORY_PIN_REQUEST_REFUSED_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.payload()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> { Self::read_payload(bytes).map_err(unread) }
}

impl Schema for HistoryWindow {
    const NAME: &'static str = HISTORY_WINDOW_NAME;
    const ID: SchemaId = HISTORY_WINDOW_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.payload()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> { Self::read_payload(bytes).map_err(unread) }
}

impl Schema for HistoryFloorRaised {
    const NAME: &'static str = HISTORY_FLOOR_RAISED_NAME;
    const ID: SchemaId = HISTORY_FLOOR_RAISED_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.payload()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> { Self::read_payload(bytes).map_err(unread) }
}

impl Schema for Punctured {
    const NAME: &'static str = PUNCTURED_NAME;
    const ID: SchemaId = PUNCTURED_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.payload()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> { Self::read_payload(bytes).map_err(unread) }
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
    pub shard: u32,
    pub digest: [u8; 32],
}

/// Persisted census snapshot digests carried alongside a census-changing entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CensusSnapshot {
    pub entries: Vec<PersistedCensus>,
}

impl CensusSnapshot {
    pub fn base(digest: [u8; 32]) -> Self {
        Self { entries: vec![PersistedCensus { shard: rtdb_value::coord::HOME_OWNER, digest }] }
    }

    pub(crate) fn base_digest(&self) -> Result<[u8; 32]> {
        match self.entries.as_slice() {
            [PersistedCensus { shard: rtdb_value::coord::HOME_OWNER, digest }] => Ok(*digest),
            _ => Err(Anomaly::from_code(crate::errors::SNAPSHOT_MISMATCH, "A Home transition requires exactly its census root")),
        }
    }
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
        Ok(proto::PersistedCensusEntry { shard: Some(entry.shard), digest: Some(entry.digest.to_vec()) })
    }).collect()
}

/// The persisted census digests protobuf entries carry, refusing an absent field and a shard named twice.
pub(crate) fn persisted_from_proto(entries: Vec<proto::PersistedCensusEntry>) -> Result<Vec<PersistedCensus>> {
    let mut seen = BTreeSet::new();
    entries.into_iter().map(|entry| {
        let shard = entry.shard.ok_or_else(|| invalid("A persisted census entry requires its shard id"))?;
        if !seen.insert(shard) {
            return Err(invalid("A census snapshot names a shard more than once"));
        }
        let digest = entry.digest.and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invalid("A persisted census entry requires a 32-byte digest"))?;
        Ok(PersistedCensus { shard, digest })
    }).collect()
}

pub(crate) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::FOLD_INVALID_SECTION, message)
}

/// Bytes that are not the message of the section that names them.
fn unread(error: FieldError) -> Anomaly { invalid(format!("A section does not decode: {error}")) }

#[cfg(test)]
mod tests {
    use rtdb_value::coord::DatabaseId;

    use super::*;

    #[test]
    fn a_cursorless_history_pin_requires_its_exact_current_descriptor() -> Result<()> {
        use rtdb_value::schema::Framed;

        let pin = HistoryPin {
            name: "nightly".into(), time: 150, expires: 350,
            after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Durable,
            settling: None, account: None,
        };
        let framed = Framed::encode(&pin)?;
        assert_eq!(framed.decode::<HistoryPin>()?, pin);

        let mut other = framed.schema();
        other.0[0] ^= 1;
        let unreadable = Framed::from_parts(framed.family().into(), other, framed.bytes().to_vec());
        assert_eq!(unreadable.decode::<HistoryPin>().unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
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
            class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        };
        assert_eq!(HistoryPin::try_decode(&pin.encode().unwrap()).unwrap(), pin);
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: None, time: Some(1), expires: Some(2), after: None, original_at: None, cursor_started_at_micros: None, pin_class: Some(1), settling_request: None, settles_on: None, settling_fence: None, account: None, account_quota: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: None, expires: Some(2), after: None, original_at: None, cursor_started_at_micros: None, pin_class: Some(1), settling_request: None, settles_on: None, settling_fence: None, account: None, account_quota: None }.encode_to_vec()).is_err());
        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: Some(1), expires: None, after: None, original_at: None, cursor_started_at_micros: None, pin_class: Some(1), settling_request: None, settles_on: None, settling_fence: None, account: None, account_quota: None }.encode_to_vec()).is_err());

        assert!(HistoryPin::try_decode(&proto::HistoryPin { name: Some("a".into()), time: Some(1), expires: Some(2), after: None, original_at: None, cursor_started_at_micros: None, pin_class: None, settling_request: None, settles_on: None, settling_fence: None, account: None, account_quota: None }.encode_to_vec()).is_err(),
            "a pin names its register class");

        let released = HistoryPinReleased { name: "nightly".into() };
        assert_eq!(HistoryPinReleased::try_decode(&released.encode().unwrap()).unwrap(), released);
        assert!(HistoryPinReleased::try_decode(&proto::HistoryPinReleased { name: None }.encode_to_vec()).is_err());
        let refused = HistoryPinRequestRefused { request: [3; 32] };
        assert_eq!(HistoryPinRequestRefused::try_decode(&refused.encode().unwrap()).unwrap(), refused);
        assert!(HistoryPinRequestRefused::try_decode(&proto::HistoryPinRequestRefused { request: Some(vec![3; 31]) }.encode_to_vec()).is_err());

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
            entries: vec![PersistedCensus { shard: HOME_OWNER, digest: [13; 32] }],
        };
        assert_eq!(CensusSnapshot::try_decode(&snapshot.encode().unwrap()).unwrap(), snapshot);
        assert!(CensusSnapshot { entries: Vec::new() }.encode().is_err());
        assert!(CensusSnapshot::try_decode(&proto::CensusSnapshot { entries: Vec::new() }.encode_to_vec()).is_err());
    }
}
