use rtdb_value::error::{Anomaly, Result};

#[path = "spatial_geometry_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_geometry_step;
use spatial_geometry_step::{Layout, framed};

/// RTDB's single tagged-WKB spatial value encoding.
///
/// Tag `0` holds a WKB geometry; tag `1` holds an observed WKB Point without accuracy;
/// tag `2` holds an 8-byte little-endian finite nonnegative accuracy in metres followed
/// by an observed WKB Point.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SpatialValue<'a> {
    Geometry(&'a [u8]),
    Position { point: &'a [u8], accuracy: Option<f64> },
}

impl<'a> SpatialValue<'a> {
    pub fn decode(bytes: &'a [u8]) -> Result<Self> {
        let Some((&tag, payload)) = bytes.split_first() else {
            return Err(invalid("Missing location encoding"));
        };
        match spatial_geometry_step::layout(tag) {
            Some(Layout::Geometry) => Ok(Self::Geometry(payload)),
            Some(Layout::Position) => Ok(Self::Position { point: payload, accuracy: None }),
            Some(Layout::Measured) => measured(payload),
            None => Err(invalid("Unknown location encoding")),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        Ok(match *self {
            Self::Geometry(wkb) => framed(Layout::Geometry, &[], wkb),
            Self::Position { point, accuracy: None } => framed(Layout::Position, &[], point),
            Self::Position { point, accuracy: Some(accuracy) } => {
                framed(Layout::Measured, &admitted(accuracy)?.to_le_bytes(), point)
            }
        })
    }
}

fn measured(payload: &[u8]) -> Result<SpatialValue<'_>> {
    let Some((accuracy, point)) = payload.split_first_chunk::<8>() else {
        return Err(invalid("Missing position accuracy"));
    };
    let accuracy = admitted(f64::from_le_bytes(*accuracy))?;
    Ok(SpatialValue::Position { point, accuracy: Some(accuracy) })
}

fn admitted(accuracy: f64) -> Result<f64> {
    if spatial_geometry_step::is_accuracy(accuracy.to_bits()) {
        Ok(accuracy)
    } else {
        Err(invalid("Position accuracy must be finite and nonnegative"))
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::INVALID_GEOMETRY, message)
}

#[cfg(test)]
mod tests {
    use super::SpatialValue;

    #[test]
    fn tagged_wkb_round_trips_geometry_and_positions_and_refuses_invalid_tags_or_accuracy() {
        let wkb = [1u8, 1, 0, 0, 0];
        let cases = [
            SpatialValue::Geometry(&wkb),
            SpatialValue::Position { point: &wkb, accuracy: None },
            SpatialValue::Position { point: &wkb, accuracy: Some(12.5) },
        ];
        for value in cases {
            let encoded = value.encode().unwrap();
            assert_eq!(SpatialValue::decode(&encoded).unwrap(), value);
        }
        assert_eq!(SpatialValue::decode(&[]).unwrap_err().code.name, "rtdb.spatial/invalid");
        assert_eq!(SpatialValue::decode(&[3, 0]).unwrap_err().code.name, "rtdb.spatial/invalid");
        assert_eq!(SpatialValue::decode(&[2, 0, 0]).unwrap_err().code.name, "rtdb.spatial/invalid");
        let neg = [vec![2], (-1.0f64).to_le_bytes().to_vec(), wkb.to_vec()].concat();
        assert_eq!(SpatialValue::decode(&neg).unwrap_err().code.name, "rtdb.spatial/invalid");
        let nan = [vec![2], f64::NAN.to_le_bytes().to_vec(), wkb.to_vec()].concat();
        assert_eq!(SpatialValue::decode(&nan).unwrap_err().code.name, "rtdb.spatial/invalid");
    }
}
