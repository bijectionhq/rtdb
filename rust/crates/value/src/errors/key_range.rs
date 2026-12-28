//! A malformed range has one typed refusal, whether the upper bound was supplied or optional.

use crate::{error::{Anomaly, Code, IncorrectKind, Kind, Result}, key_range::KeyRange};
#[cfg(verus_keep_ghost)]
use crate::{errors, lex};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_KEY_RANGE: Code = Code { detail: None, name: "rtdb/invalid-key-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> start@.len() <= 64 && match end {
            Some(stop) => stop@.len() <= 64 && lex::before(start@, stop@),
            None => true,
        },
        out matches Ok(range) ==> range.low() == start@ && range.high() == match end {
            Some(stop) => Some(stop@),
            None => None,
        },
        out matches Err(failed) ==> failed.raised_by(errors::INVALID_KEY_RANGE),
    ))]
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        match Self::checked(start, end) {
            Some(range) => Ok(range),
            None => Err(Anomaly::from_code(
                crate::errors::INVALID_KEY_RANGE, "A key range requires bounds of at most 64 bytes with start < end",
            )),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> start@.len() <= 64 && end@.len() <= 64 && lex::before(start@, end@),
        out matches Ok(range) ==> range.low() == start@ && range.high() == Some(end@),
        out matches Err(failed) ==> failed.raised_by(errors::INVALID_KEY_RANGE),
    ))]
    pub fn bounded(start: Vec<u8>, end: Vec<u8>) -> Result<Self> {
        Self::new(start, Some(end))
    }
}
