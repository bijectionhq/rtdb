//! Owner-defined persisted history sections folded by `rtdb-fold-persisted`.

use prost::Message;
use rtdb_format::schema::{Schema, SchemaId};
use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Result},
};

use crate::{
    proto,
    schemas::{
        HISTORY_PIN_ID, HISTORY_PIN_NAME, HISTORY_PIN_RELEASED_ID, HISTORY_PIN_RELEASED_NAME,
        HISTORY_WINDOW_ID, HISTORY_WINDOW_NAME, PUNCTURED_ID, PUNCTURED_NAME,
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

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.fold/invalid-section", message)
}

#[cfg(test)]
mod tests {
    use super::*;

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
    }
}
