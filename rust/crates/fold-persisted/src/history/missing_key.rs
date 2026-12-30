//! The missing-key law: a unit whose key is missing reads as absent only where an erase explains it.

use rtdb_value::error::{Anomaly, Result};

/// What explains a unit whose key is missing, so that the unit reads as absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absence {
    /// The erase ledger covers the unit's entity.
    Erased,
}

pub const UNIT_UNREADABLE: &str = "rtdb/unit-unreadable";

/// Why a unit whose key is missing reads as absent, refusing [`UNIT_UNREADABLE`] where no erase
/// explains it.
pub fn explain_missing_key(erased: bool) -> Result<Absence> {
    if erased { return Ok(Absence::Erased); }
    Err(unit_unreadable())
}

pub fn unit_unreadable() -> Anomaly {
    Anomaly::from_code(rtdb_unit_contract::error::UNIT_UNREADABLE, "A unit's key is missing and no erase explains it")
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::AnomalyCategory;

    use super::*;

    #[test]
    fn a_missing_key_reads_as_absent_where_an_erase_covers_the_entity() {
        assert_eq!(explain_missing_key(true).unwrap(), Absence::Erased);
    }

    #[test]
    fn an_unexplained_missing_key_refuses_unit_unreadable() {
        let refusal = explain_missing_key(false).unwrap_err();
        assert_eq!((refusal.category(), refusal.code.name), (AnomalyCategory::Fault, UNIT_UNREADABLE));
    }
}
