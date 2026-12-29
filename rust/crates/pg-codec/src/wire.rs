//! Format tags and fallible writes shared by PostgreSQL codecs.

use std::io::{self, Write};
use rtdb_value::error::{Anomaly, Result};
use crate::{codec_step::{self, WireFormat}, errors::invalid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format { Text, Binary }
impl Format {
    pub fn from_code(code: i16) -> Result<Self> {
        match codec_step::format_from_code(code) {
            Some(WireFormat::Text) => Ok(Self::Text),
            Some(WireFormat::Binary) => Ok(Self::Binary),
            None => Err(invalid("PostgreSQL format code must be zero or one")),
        }
    }
    pub fn code(self) -> i16 {
        codec_step::format_to_code(match self { Self::Text => WireFormat::Text, Self::Binary => WireFormat::Binary })
    }
}

pub(super) fn write_bytes(output: &mut impl Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(write_error)
}

pub(super) fn write_error(error: io::Error) -> Anomaly {
    match error.downcast::<Anomaly>() {
        Ok(anomaly) => anomaly,
        Err(error) => invalid(error),
    }
}
