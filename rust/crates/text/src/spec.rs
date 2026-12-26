//! The options carried by a native search declaration.

use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{Analyzer, text_step};

/// The catalog header names the entire remaining slice, before UTF-8 and analyzer lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) <==> (bytes@.len() >= 3 && bytes@[0] == 1 && bytes@[1] <= 1
        && bytes@.len() == 3 + bytes@[2] as int),
    out matches Ok(fields) ==> fields.0 == (bytes@[1] == 1)
        && fields.1@ == bytes@.subrange(3, bytes@.len() as int),
    out matches Err(error) ==> error.raised_by(crate::errors::INVALID_SPEC),
))]
fn declaration(bytes: &[u8]) -> Result<(bool, &[u8])> {
    use text_step::HeaderError;
    let message = match text_step::read_header(bytes) {
        Ok(fields) => return Ok(fields),
        Err(HeaderError::Header) => "Malformed search index specification",
        Err(HeaderError::History) => "Invalid search history flag",
        Err(HeaderError::Extent) => "Truncated search analyzer specification",
    };
    Err(Anomaly::from_code(crate::errors::INVALID_SPEC, message))
}

/// Search declaration options as stored in the SQL catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchSpec {
    pub analyzer: Analyzer,
    pub history: bool,
}

impl SearchSpec {
    pub fn named(analyzer: &str, history: bool) -> Result<Self> {
        Ok(Self { analyzer: Analyzer::require(analyzer)?, history })
    }

    pub fn encode(&self) -> Vec<u8> {
        text_step::write_header(self.history, self.analyzer.name().as_bytes())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (history, name) = declaration(bytes)?;
        let name = std::str::from_utf8(name)
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_SPEC, "Search analyzer name is not UTF-8"))?;
        Self::named(name, history)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_analyzer_round_trips_with_both_history_settings() {
        for name in Analyzer::names() {
            assert!(u8::try_from(name.len()).is_ok());
            for history in [true, false] {
                let spec = SearchSpec::named(name, history).unwrap();
                assert_eq!(SearchSpec::decode(&spec.encode()).unwrap(), spec);
            }
        }
        assert_eq!(SearchSpec::decode(b"\x01\x00\x01\xff").unwrap_err().code, crate::errors::INVALID_SPEC);
        assert_eq!(SearchSpec::decode(b"\x01\x00\x01x").unwrap_err().code, crate::errors::UNKNOWN_ANALYZER);
    }

    #[test]
    fn a_search_declaration_requires_the_complete_version_one_header() {
        for bytes in [b"".as_slice(), b"\x01", b"\x01\x00", b"\x02\x01\x06simple", b"\x01\x00\x06simple!"] {
            assert_eq!(SearchSpec::decode(bytes).unwrap_err().code, crate::errors::INVALID_SPEC);
        }
        let mut bytes = vec![1, 1, 255];
        bytes.extend([b'a'; 255]);
        assert_eq!(declaration(&bytes).unwrap(), (true, &bytes[3..]));
    }

    #[test]
    fn search_spec_retains_its_catalog_bytes() {
        let bytes = b"\x01\x01\x06simple";
        let spec = SearchSpec::named("simple", true).unwrap();
        assert_eq!(spec.encode(), bytes);
        assert_eq!(SearchSpec::decode(bytes).unwrap(), spec);
        assert_eq!(SearchSpec::decode(b"\x01\x00\x06simple").unwrap(), SearchSpec::named("simple", false).unwrap());
        assert!(SearchSpec::decode(b"\x01\x02\x06simple").is_err());
        assert!(SearchSpec::decode(b"\x01\x01\x05simple").is_err());
        assert!(SearchSpec::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}
