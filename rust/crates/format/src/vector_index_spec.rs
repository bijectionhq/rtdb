//! The persisted SQL vector declaration.

use rtdb_value::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    value::Value,
};

use crate::derived::KindId;

pub const VECTOR_KIND: KindId = KindId::literal("vector");

const INVALID_SPEC: Code = Code::new(
    "rtdb.vector/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
const METHOD: Code = Code::new("rtdb.vector/method", Kind::Incorrect(IncorrectKind::Invalid));

/// How an approximate index selects candidates.
/// IVF is the only SQL vector declaration method.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Method { Ivf }

impl Method {
    pub fn name(self) -> &'static str { match self { Self::Ivf => "ivf" } }

    pub fn parse(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "ivf" => Ok(Self::Ivf),
            _ => Err(Anomaly::from_code(METHOD, format!("Unknown approximate method {name}; the supported method is ivf"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct VectorSpec {
    pub dimensions: u32,
    pub method: Method,
    pub recall: f64,
}

impl VectorSpec {
    pub fn validate_partition_columns(columns: &[String]) -> Result<()> {
        if !columns.is_empty() {
            return Err(Anomaly::from_code(crate::errors::INVALID_VECTOR_PARTITION, "A vector index does not support partition columns"));
        }
        Ok(())
    }

    /// What both the writer and the reader of a declaration require of it.
    fn check(&self) -> Result<()> {
        if self.dimensions == 0 || !(self.recall > 0.0 && self.recall <= 1.0) {
            return Err(Anomaly::from_code(INVALID_SPEC, "Invalid vector dimensions or recall"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        let mut out = Vec::with_capacity(14);
        out.push(1);
        out.push(match self.method { Method::Ivf => 1 });
        out.extend_from_slice(&self.dimensions.to_be_bytes());
        out.extend_from_slice(&self.recall.to_bits().to_be_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 14 || bytes[0] != 1 {
            return Err(Anomaly::from_code(INVALID_SPEC, "Malformed vector index specification"));
        }
        let method = match bytes[1] {
            1 => Method::Ivf,
            _ => return Err(Anomaly::from_code(INVALID_SPEC, "Unknown vector index method tag")),
        };
        let dimensions = u32::from_be_bytes(bytes[2..6].try_into().unwrap());
        let recall = f64::from_bits(u64::from_be_bytes(bytes[6..14].try_into().unwrap()));
        let spec = Self { dimensions, method, recall };
        spec.check()?;
        Ok(spec)
    }
}

/// SQL's exact cosine operand and its projection into the router's float32 domain.
/// Scale before narrowing so a finite, nonzero operand remains finite and nonzero.
pub fn cosine_components(value: &Value) -> Option<(Vec<f64>, Vec<f32>)> {
    let view = value.list_view()?;
    if !(1..=4096).contains(&view.len()) { return None; }
    let components = (0..view.len()).map(|index| view.cosine_component(index)).collect::<Option<Vec<_>>>()?;
    let scale = components.iter().fold(0.0f64, |scale, component| scale.max(component.abs()));
    if scale == 0.0 { return None; }
    let routing = components.iter().map(|component| (component / scale) as f32).collect();
    Some((components, routing))
}

pub fn routing_components(value: &Value) -> Option<Vec<f32>> {
    cosine_components(value).map(|(_, routing)| routing)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_vector_spec_preserves_catalog_bytes() {
        let bytes = [1, 1, 0, 0, 0, 3, 0x3f, 0xe8, 0, 0, 0, 0, 0, 0];
        let spec = VectorSpec::decode(&bytes).unwrap();
        assert_eq!(spec, VectorSpec { dimensions: 3, method: Method::Ivf, recall: 0.75 });
        assert_eq!(spec.encode().unwrap(), bytes);
    }

    #[test]
    fn a_declaration_that_no_reader_takes_is_not_written() {
        let spec = |dimensions, recall| VectorSpec { dimensions, method: Method::Ivf, recall };
        for refused in [spec(0, 0.5), spec(3, 0.0), spec(3, 1.5), spec(3, f64::NAN)] { assert!(refused.encode().is_err()); }
    }
}
