use crate::error::{Anomaly, Result};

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
        match tag {
            0 => Ok(Self::Geometry(payload)),
            1 => Ok(Self::Position { point: payload, accuracy: None }),
            2 => {
                let Some((accuracy, wkb)) = payload.split_first_chunk::<8>() else {
                    return Err(invalid("Missing position accuracy"));
                };
                let accuracy = f64::from_le_bytes(*accuracy);
                if !accuracy.is_finite() || accuracy < 0.0 {
                    return Err(invalid("Position accuracy must be finite and nonnegative"));
                }
                Ok(Self::Position { point: wkb, accuracy: Some(accuracy) })
            }
            _ => Err(invalid("Unknown location encoding")),
        }
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        match *self {
            Self::Geometry(wkb) => {
                let mut out = Vec::with_capacity(1 + wkb.len());
                out.push(0);
                out.extend_from_slice(wkb);
                Ok(out)
            }
            Self::Position { point, accuracy: None } => {
                let mut out = Vec::with_capacity(1 + point.len());
                out.push(1);
                out.extend_from_slice(point);
                Ok(out)
            }
            Self::Position { point, accuracy: Some(accuracy) } => {
                if !accuracy.is_finite() || accuracy < 0.0 {
                    return Err(invalid("Position accuracy must be finite and nonnegative"));
                }
                let mut out = Vec::with_capacity(9 + point.len());
                out.push(2);
                out.extend_from_slice(&accuracy.to_le_bytes());
                out.extend_from_slice(point);
                Ok(out)
            }
        }
    }
}

fn invalid(message: impl crate::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_GEOMETRY, message)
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
