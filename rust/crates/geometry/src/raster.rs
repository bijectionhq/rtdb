//! Typed raster band and coordinate frame declarations.
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::CoordinateFrame;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(feature = "bindings", ts(rename = "RasterBand"))]
pub struct Band {
    pub name: String,
    /// An explicit measurement label; absence carries no unit assertion.
    pub unit: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(feature = "bindings", ts(rename = "RasterType"))]
pub struct RasterType {
    pub frame: CoordinateFrame,
    pub bands: Vec<Band>,
}
impl RasterType {
    pub fn validate(&self) -> Result<(), crate::GeometryRefusal> {
        self.frame.validate().map_err(crate::unsupported_space)?;
        if self.bands.is_empty() {
            return Err(crate::invalid("A raster requires bands"));
        }
        let mut names = BTreeSet::new();
        for band in &self.bands {
            let valid_name = !band.name.is_empty()
                    && band.name.len() <= 64
                    && band
                        .name
                        .bytes()
                        .enumerate()
                        .all(|(index, c)| c.is_ascii_alphabetic()
                            || c == b'_'
                            || index > 0 && c.is_ascii_digit())
                    && names.insert(&band.name);
            if !valid_name {
                return Err(crate::invalid("Raster bands require distinct identifiers"));
            }
            if band.unit.as_ref().is_some_and(|unit| {
                unit.is_empty() || unit.len() > 128 || unit.chars().any(char::is_control)
            }) {
                return Err(crate::invalid("Invalid raster measurement unit"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GeometryRefusalCode;

    #[test]
    fn raster_band_admission_preserves_identifier_and_unit_bounds() {
        let mut raster = RasterType {
            frame: CoordinateFrame::Wgs84,
            bands: vec![Band {
                name: "R".repeat(64),
                unit: Some("m".repeat(128)),
            }],
        };
        raster.validate().unwrap();

        raster.bands.push(raster.bands[0].clone());
        assert_eq!(raster.validate().unwrap_err().code, GeometryRefusalCode::InvalidGeometry);
        raster.bands.pop();
        raster.bands[0].name.push('R');
        assert_eq!(raster.validate().unwrap_err().code, GeometryRefusalCode::InvalidGeometry);
        raster.bands[0].name.pop();
        raster.bands[0].unit.as_mut().unwrap().push('m');
        assert_eq!(raster.validate().unwrap_err().code, GeometryRefusalCode::InvalidGeometry);
    }
}
