//! The persisted SQL spatial declaration.

use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};

use crate::derived::KindId;

pub const SPATIAL_KIND: KindId = KindId::literal("spatial");
pub const TAGGED_WKB_V1: &str = "tagged-wkb-v1";

const INVALID_SPEC: Code = Code::new("rtdb.spatial/invalid-spec", Kind::Incorrect(IncorrectKind::Invalid));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialSpec {
    pub encoding: String,
}

impl SpatialSpec {
    pub fn validate_partition_columns(columns: &[String]) -> Result<()> {
        if columns.len() > 16
            || columns.iter().any(|column| column.is_empty() || crate::SystemColumn::is_reserved_name(column))
            || columns.iter().collect::<BTreeSet<_>>().len() != columns.len()
        {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPATIAL_PARTITION, "A spatial index supports up to 16 distinct stored partition columns"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let bytes = self.encoding.as_bytes();
        let length = u8::try_from(bytes.len())
            .map_err(|_| Anomaly::from_code(INVALID_SPEC, "A spatial encoding name exceeds 255 bytes"))?;
        let mut out = Vec::with_capacity(2 + bytes.len());
        out.push(1);
        out.push(length);
        out.extend_from_slice(bytes);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 2 || bytes[0] != 1 {
            return Err(Anomaly::from_code(INVALID_SPEC, "Malformed spatial index specification"));
        }
        let len = usize::from(bytes[1]);
        if bytes.len() != 2 + len {
            return Err(Anomaly::from_code(INVALID_SPEC, "Truncated spatial encoding specification"));
        }
        let encoding = std::str::from_utf8(&bytes[2..])
            .map_err(|_| Anomaly::from_code(INVALID_SPEC, "Spatial encoding is not UTF-8"))?
            .to_owned();
        Ok(Self { encoding })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_spatial_spec_preserves_catalog_bytes() {
        let bytes = b"\x01\x0dtagged-wkb-v1";
        let spec = SpatialSpec::decode(bytes).unwrap();
        assert_eq!(spec.encoding, TAGGED_WKB_V1);
        assert_eq!(spec.encode().unwrap(), bytes);
        assert!(SpatialSpec { encoding: "a".repeat(256) }.encode().is_err());
    }
}
