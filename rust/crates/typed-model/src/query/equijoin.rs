pub use super::join_mode::{Mode, left_alone, shows_right};
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod join_key;
pub use join_key::{JoinKey, KeyEquality, MAX_JOIN_KEYS};
use join_key::KeyFault;
use super::tuple_expr::{ScalarError, compare_values};
use crate::{errors::INVALID_PREDICATE, model::Value};
use rtdb_value::error::{Anomaly, Result};
use std::{cmp::Ordering, collections::BTreeMap};

impl JoinKey {
    /// The key that holds `values`, NULL among them.
    pub fn new(values: Vec<Value>) -> Result<Self> {
        key_of(values, KeyEquality::Exact)?
            .ok_or_else(|| Anomaly::from_code(INVALID_PREDICATE, "A join key holds every value it is made of"))
    }

    /// Bytes this key holds in memory, for [`Admission`] accounting.
    pub fn held_bytes(&self) -> usize {
        size_of::<Self>().saturating_add(self.values().iter().fold(0usize, |bytes, value| bytes.saturating_add(value.held_bytes())))
    }
}

/// The key of a row from what its key expressions gave, by the one rule of [`join_key`]: a NULL component joins nothing under
/// [`KeyEquality::Standard`], and otherwise the first component that failed or has no order fails the join.
pub fn row_key(
    parts: Vec<std::result::Result<Value, ScalarError>>, equality: KeyEquality,
) -> std::result::Result<Option<JoinKey>, ScalarError> {
    join_key::of_row(parts, equality).map_err(|fault| match fault {
        KeyFault::Component(error) => error,
        KeyFault::Unordered(at) => {
            let component = at.saturating_add(1);
            ScalarError::Invalid(format!("Component {component} of a join key holds a value of a kind that has no order"))
        },
        KeyFault::Width => ScalarError::Invalid(format!("A join key names 1 to {MAX_JOIN_KEYS} fields")),
    })
}

/// Lower a key tuple under `equality`: under [`KeyEquality::Standard`] any null component
/// yields `None` (matches nothing); under [`KeyEquality::Exact`] every component stays present.
pub fn key_of(values: Vec<Value>, equality: KeyEquality) -> Result<Option<JoinKey>> {
    row_key(values.into_iter().map(Ok).collect(), equality).map_err(ScalarError::into_anomaly)
}

/// One side's disclosed fields, lowered under its table's codecs.
pub type JoinedRow = BTreeMap<String, Value>;

impl JoinKey {
    pub fn cmp_prefix(&self, other: &Self, width: usize) -> Ordering {
        self.values().iter().zip(other.values()).take(width)
            .map(|(a, b)| compare_values(a, b)).find(|c| c.is_ne()).unwrap_or(Ordering::Equal)
    }
}
