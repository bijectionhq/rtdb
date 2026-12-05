use crate::error::{Anomaly, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SpatialGeometryEncoding {
    #[default]
    TaggedWkb,
    BijectionGeometry,
    BijectionPosition,
}

impl SpatialGeometryEncoding {
    pub fn name(self) -> &'static str {
        match self {
            Self::TaggedWkb => "tagged-wkb-v1",
            Self::BijectionGeometry => "bijection-geometry-v1",
            Self::BijectionPosition => "bijection-position-v1",
        }
    }

    /// A path declared before encodings were named records none, and is tagged WKB.
    pub fn parse_declared(name: Option<&str>) -> Result<Self> {
        name.map_or(Ok(Self::TaggedWkb), Self::parse)
    }

    pub fn parse(name: &str) -> Result<Self> {
        match name {
            "tagged-wkb-v1" => Ok(Self::TaggedWkb),
            "bijection-geometry-v1" => Ok(Self::BijectionGeometry),
            "bijection-position-v1" => Ok(Self::BijectionPosition),
            _ => Err(Anomaly::incorrect(
                "rtdb.owned/spatial-encoding",
                "Unrecognized spatial geometry encoding",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SpatialGeometryEncoding;

    #[test]
    fn an_undeclared_encoding_is_tagged_wkb_and_a_declared_one_is_parsed() {
        assert_eq!(SpatialGeometryEncoding::parse_declared(None).unwrap(), SpatialGeometryEncoding::TaggedWkb);
        assert_eq!(SpatialGeometryEncoding::parse_declared(Some("bijection-position-v1")).unwrap(),
            SpatialGeometryEncoding::BijectionPosition);
        assert_eq!(SpatialGeometryEncoding::parse_declared(Some("wkt")).unwrap_err().code, "rtdb.owned/spatial-encoding");
    }
}
