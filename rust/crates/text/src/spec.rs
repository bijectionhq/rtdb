//! The options carried by a native search declaration.

use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{Analyzer, text_step};

/// The catalog header names the entire remaining slice, before UTF-8 and analyzer lookup.
#[allow(clippy::indexing_slicing, reason = "The header has three bytes before any field is read.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) <==> (bytes@.len() >= 3 && bytes@[0] == 1 && bytes@[1] <= 1
        && bytes@.len() == 3 + bytes@[2] as int),
    out matches Ok(fields) ==> fields.0 == (bytes@[1] == 1)
        && fields.1@ == bytes@.subrange(3, bytes@.len() as int),
    out matches Err(error) ==> error.raised_by(crate::errors::INVALID_SPEC),
))]
fn declaration(bytes: &[u8]) -> Result<(bool, &[u8])> {
    if bytes.len() < 3 || bytes[0] != 1 {
        return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed search index specification"));
    }
    let history = match text_step::history_flag(bytes[1]) {
        Some(history) => history,
        None => return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Invalid search history flag")),
    };
    let (_, name) = bytes.split_at(3);
    if !text_step::analyzer_extent(bytes[2], name.len()) {
        return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Truncated search analyzer specification"));
    }
    Ok((history, name))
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
        let analyzer = self.analyzer.name().as_bytes();
        let mut out = Vec::with_capacity(3 + analyzer.len());
        out.push(1); // spec version
        out.push(u8::from(self.history));
        out.push(analyzer.len() as u8);
        out.extend_from_slice(analyzer);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (history, name) = declaration(bytes)?;
        let name = std::str::from_utf8(name)
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_SPEC, "Search analyzer name is not UTF-8"))?;
        let analyzer = Analyzer::require(name)?;
        Ok(Self { analyzer, history })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
