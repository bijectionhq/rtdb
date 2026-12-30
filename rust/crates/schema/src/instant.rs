//! A stored sample occupies exactly one valid instant.

use std::collections::{BTreeMap, BTreeSet};
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sample_step;
pub use sample_step::sample_end;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Sample {
    pub at_micros: i64,
    pub accepted_micros: Option<i64>,
    pub expires_after_micros: Option<i64>,
    pub expires_micros: Option<i64>,
    pub value: Vec<u8>,
    pub label: Vec<u8>,
    pub units: BTreeSet<Vec<u8>>,
}

impl Sample {
    pub fn into_row(self, place: Vec<u8>, id: Vec<u8>) -> crate::model::Row {
        use crate::model::{Row, ValidTime, Value};
        Row {
            key: crate::model::PrimaryKey { prefix: place, suffix: id }, units: self.units,
            valid: ValidTime { from: self.at_micros, to: sample_end(self.at_micros) }, expires: self.expires_micros,
            columns: BTreeMap::from([
                ("accepted_micros".into(), self.accepted_micros.map_or(Value::Null, Value::Int64)),
                ("value".into(), Value::Binary(self.value)),
                ("label".into(), Value::Binary(self.label)),
            ]),
        }
    }
}

impl Sample {
    /// Each attachment independently closes the whole sample, including at historical cuts.
    pub fn is_erased(&self, mut closed: impl FnMut(&rtdb_storage_encoding::key_id::KeyId) -> bool) -> bool {
        self.units.iter().any(|unit| closed(&rtdb_storage_encoding::key_id::KeyId::of(unit)))
    }
}
