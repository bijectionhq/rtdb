//! Typed raster band and coordinate frame declarations.

#[path = "raster_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raster_step;
use raster_step::BandFault;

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
        if !raster_step::declares_bands(self.bands.len()) {
            return Err(crate::invalid("A raster requires bands"));
        }
        let mut names = BTreeSet::new();
        self.bands.iter().try_for_each(|band| band.admit(names.insert(&band.name)))
    }
}

impl Band {
    /// `distinct` says that no earlier band of the raster has the name.
    fn admit(&self, distinct: bool) -> Result<(), crate::GeometryRefusal> {
        let named = raster_step::is_identifier(self.name.as_bytes());
        match raster_step::band_fault(named, distinct, self.unit.as_deref().is_none_or(is_unit)) {
            None => Ok(()),
            Some(BandFault::Name) => Err(crate::invalid("Raster bands require distinct identifiers")),
            Some(BandFault::Unit) => Err(crate::invalid("Invalid raster measurement unit")),
        }
    }
}

fn is_unit(unit: &str) -> bool {
    raster_step::is_unit_length(unit.len()) && !unit.chars().any(char::is_control)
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

    #[test]
    fn a_band_name_is_an_identifier_and_is_judged_before_its_unit() {
        let refusal = |name: &str, unit: Option<&str>| {
            let bands = vec![Band { name: name.into(), unit: unit.map(Into::into) }];
            RasterType { frame: CoordinateFrame::Wgs84, bands }.validate().map_err(|refusal| refusal.message)
        };
        for name in ["R", "_", "_9", "b04", "Zz_0"] { assert_eq!(refusal(name, None), Ok(()), "{name}"); }
        for name in ["", "4b", "a-b", "a b", "é", "a\0"] {
            assert!(refusal(name, Some("")).unwrap_err().contains("distinct identifiers"), "{name}");
        }
        assert_eq!(refusal("R", Some("m²")), Ok(()));
        for unit in ["", "m\n", "\u{85}"] {
            assert!(refusal("R", Some(unit)).unwrap_err().contains("measurement unit"), "{unit:?}");
        }
        let none = RasterType { frame: CoordinateFrame::Wgs84, bands: vec![] }.validate().unwrap_err();
        assert!(none.message.contains("requires bands"));
    }
}
