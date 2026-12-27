//! The persisted SQL spatial declaration.

use std::collections::BTreeSet;

use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};

use rtdb_schema_vocab::index_declaration::KindId;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame;

pub const SPATIAL_KIND: KindId = KindId::literal("spatial");
pub const TAGGED_WKB_V1: &str = "tagged-wkb-v1";

const INVALID_SPEC: Code = Code::new("rtdb.spatial/invalid-spec", Kind::Incorrect(IncorrectKind::Invalid));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpatialSpec {
    pub encoding: String,
}

impl SpatialSpec {
    pub fn validate_partition_columns(columns: &[String]) -> Result<()> {
        let mut seen = BTreeSet::new();
        if !frame::partition_width(columns.len())
            || !columns.iter().all(|column| frame::partition_column(
                column.len(), rtdb_schema_vocab::SystemColumn::is_reserved_name(column), seen.insert(column),
            ))
        {
            return Err(Anomaly::from_code(crate::errors::INVALID_SPATIAL_PARTITION, "A spatial index supports up to 16 distinct stored partition columns"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        frame::write(self.encoding.as_bytes())
            .ok_or_else(|| Anomaly::from_code(INVALID_SPEC, "A spatial encoding name exceeds 255 bytes"))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let name = frame::read(bytes).map_err(|why| Anomaly::from_code(INVALID_SPEC, why.reason()))?;
        let encoding = std::str::from_utf8(name)
            .map_err(|error| Anomaly::from_code(INVALID_SPEC, format!("Spatial encoding is not UTF-8: {error}")))?
            .to_owned();
        Ok(Self { encoding })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_spatial_partition_has_at_most_sixteen_distinct_stored_names() {
        let validate = SpatialSpec::validate_partition_columns;
        assert!(validate(&[]).is_ok());
        let mut columns: Vec<_> = (0..16).map(|i| format!("column_{i}")).collect();
        assert!(validate(&columns).is_ok());
        columns.push("column_16".to_owned());
        assert!(validate(&columns).is_err());
        for invalid in ["", "_id", "_valid_time", "place"] {
            assert!(validate(&["place".to_owned(), "region".to_owned(), invalid.to_owned()]).is_err());
        }
    }

    #[test]
    fn the_spatial_length_byte_counts_utf8_bytes_and_excludes_any_suffix() {
        for encoding in [String::new(), "é".repeat(127) + "a"] {
            let spec = SpatialSpec { encoding };
            let mut image = spec.encode().unwrap();
            assert_eq!(image[1] as usize, spec.encoding.len());
            assert_eq!(SpatialSpec::decode(&image).unwrap(), spec);
            image.push(0);
            assert!(SpatialSpec::decode(&image).is_err());
        }
        assert!(SpatialSpec { encoding: "é".repeat(128) }.encode().is_err());
    }

    #[test]
    fn sql_spatial_spec_preserves_catalog_bytes() {
        let bytes = b"\x01\x0dtagged-wkb-v1";
        let spec = SpatialSpec::decode(bytes).unwrap();
        assert_eq!(spec.encoding, TAGGED_WKB_V1);
        assert_eq!(spec.encode().unwrap(), bytes);
        assert!(SpatialSpec { encoding: "a".repeat(256) }.encode().is_err());
        for refused in [&b""[..], b"\x01", b"\x02\x00", b"\x01\x02a", b"\x01\x01ab", b"\x01\x01\xff"] {
            assert!(SpatialSpec::decode(refused).is_err(), "{refused:?}");
        }
    }
}
