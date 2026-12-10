//! The options carried by a native search declaration.

use rtdb_value::error::{Anomaly, Result};

use crate::Analyzer;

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
        if bytes.len() < 3 || bytes[0] != 1 {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Malformed search index specification"));
        }
        let history = match bytes[1] {
            0 => false,
            1 => true,
            _ => return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Invalid search history flag")),
        };
        let len = usize::from(bytes[2]);
        if bytes.len() != 3 + len {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPEC, "Truncated search analyzer specification"));
        }
        let name = std::str::from_utf8(&bytes[3..])
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_SPEC, "Search analyzer name is not UTF-8"))?;
        let analyzer = Analyzer::require(name)?;
        Ok(Self { analyzer, history })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_spec_retains_its_catalog_bytes() {
        let bytes = b"\x01\x01\x06simple";
        let spec = SearchSpec::named("simple", true).unwrap();
        assert_eq!(spec.encode(), bytes);
        assert_eq!(SearchSpec::decode(bytes).unwrap(), spec);
        assert!(SearchSpec::decode(&bytes[..bytes.len() - 1]).is_err());
    }
}
