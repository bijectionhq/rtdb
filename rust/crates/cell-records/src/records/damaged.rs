//! Which errors say that a record stands and does not decode.

use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
pub(super) use step::{Apart, Indexed, StartRuling, indexed, start_over};

/// Why a record that stands cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Undecoded {
    /// Its bytes do not decode.
    Damaged,
    /// Another version of the format wrote it.
    OtherFormat,
}

/// Why the record of a failed read cannot be read, if the store gave it. `None` says that the read itself failed, so nothing is
/// known of the record.
pub fn undecoded(error: &Anomaly) -> Option<Undecoded> {
    if error.code == rtdb_store::errors::CODEC {
        Some(Undecoded::Damaged)
    } else if error.code == rtdb_store::errors::FORMAT_UNSUPPORTED {
        Some(Undecoded::OtherFormat)
    } else {
        None
    }
}

/// The answer of one read, with a damaged record apart from a read that failed.
pub(super) fn told_apart<T>(read: Result<Option<T>>) -> Result<Apart<T, Anomaly>> {
    let undecodable = matches!(&read, Err(error) if undecoded(error).is_some());
    step::told_apart(read, undecodable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_record_is_neither_absent_nor_an_error_of_the_store() {
        let failed = |code| told_apart::<u8>(Err(Anomaly::from_code(code, "read")));
        assert!(matches!(failed(rtdb_store::errors::CODEC), Ok(Apart::Damaged(_))));
        assert!(matches!(failed(rtdb_store::errors::FORMAT_UNSUPPORTED), Ok(Apart::Damaged(_))));
        assert_eq!(failed(rtdb_store::errors::STORE).unwrap_err().code, rtdb_store::errors::STORE);
        assert!(matches!(told_apart::<u8>(Ok(None)), Ok(Apart::Absent)));
        assert!(matches!(told_apart(Ok(Some(1_u8))), Ok(Apart::Found(1))));
    }
}
