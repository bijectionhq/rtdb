use serde::{Deserialize, Deserializer, Serialize};

/// Finite binary64 constants normalize signed zero at semantic admission.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(transparent)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct Finite(f64);
impl Eq for Finite {}
impl Finite {
    pub fn get(self) -> f64 {
        self.0
    }
}
impl TryFrom<f64> for Finite {
    type Error = String;

    fn try_from(value: f64) -> Result<Self, String> {
        crate::measurement_step::canonical_finite(value.to_bits())
            .map(|bits| Self(f64::from_bits(bits)))
            .ok_or_else(|| "A numerical constant is finite".into())
    }
}
impl<'de> Deserialize<'de> for Finite {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let number = serde_json::Number::deserialize(deserializer)?;
        let value = number
            .as_f64()
            .ok_or_else(|| serde::de::Error::custom("A numerical constant is finite"))?;
        Self::try_from(value).map_err(serde::de::Error::custom)
    }
}
