//! Which errors say that a record stands and does not decode.

use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
pub use step::Undecoded;
pub(super) use step::{Apart, Indexed, StartRuling, indexed, start_over};

/// Why the record of a failed read cannot be read, if the store gave it. `None` says that the read itself failed, so nothing is
/// known of the record.
pub fn undecoded(error: &Anomaly) -> Option<Undecoded> {
    step::decode_failure(error.code == rtdb_store::errors::CODEC, error.code == rtdb_store::errors::FORMAT_UNSUPPORTED)
}

/// The answer of one read, with a damaged record apart from a read that failed.
pub(super) fn told_apart<T>(read: Result<Option<T>>) -> Result<Apart<T, (Undecoded, Anomaly)>> {
    let why = read.as_ref().err().and_then(undecoded);
    step::told_apart(read, why)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_record_is_neither_absent_nor_an_error_of_the_store() {
        let failed = |code| told_apart::<u8>(Err(Anomaly::from_code(code, "read")));
        for (code, expected) in [(rtdb_store::errors::CODEC, Undecoded::Damaged),
            (rtdb_store::errors::FORMAT_UNSUPPORTED, Undecoded::OtherFormat)]
        {
            let Ok(Apart::Damaged((why, error))) = failed(code.clone()) else { panic!("expected an unreadable record") };
            assert_eq!(why, expected);
            assert_eq!(error.code, code);
        }
        assert_eq!(failed(rtdb_store::errors::STORE).unwrap_err().code, rtdb_store::errors::STORE);
        assert!(matches!(told_apart::<u8>(Ok(None)), Ok(Apart::Absent)));
        assert!(matches!(told_apart(Ok(Some(1_u8))), Ok(Apart::Found(1))));
    }
}
