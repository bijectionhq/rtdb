//! The persisted SQL vector declaration.

use {rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result}, rtdb_storage_encoding::value::Value};

use rtdb_schema_vocab::index_declaration::KindId;

#[path = "vector_index_spec_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vector_index_spec_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
pub use stored::Method;

pub const VECTOR_KIND: KindId = KindId::literal("vector");

const INVALID_SPEC: Code = Code::new(
    "rtdb.vector/invalid-spec",
    Kind::Incorrect(IncorrectKind::Invalid),
);
const METHOD: Code = Code::new("rtdb.vector/method", Kind::Incorrect(IncorrectKind::Invalid));

impl Method {
    pub fn name(self) -> &'static str { match self { Self::Ivf => "ivf" } }

    pub fn parse(name: &str) -> Result<Self> {
        if vector_index_spec_step::names_ivf(name.as_bytes()) { return Ok(Self::Ivf); }
        Err(Anomaly::from_code(METHOD, format!("Unknown approximate method {name}; the supported method is ivf")))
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
        if !vector_index_spec_step::is_unpartitioned(columns.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_VECTOR_PARTITION, "A vector index does not support partition columns"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        stored::write_checked(&stored::Declaration {
            method: self.method, dimensions: self.dimensions, recall_bits: self.recall.to_bits(),
        }).ok_or_else(|| Anomaly::from_code(INVALID_SPEC, "Invalid vector dimensions or recall"))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let stored = stored::read_checked(bytes)
            .map_err(|_| Anomaly::from_code(INVALID_SPEC, "Malformed vector index specification"))?
            .ok_or_else(|| Anomaly::from_code(INVALID_SPEC, "Invalid vector dimensions or recall"))?;
        Ok(Self {
            dimensions: stored.dimensions, method: stored.method, recall: f64::from_bits(stored.recall_bits),
        })
    }
}

/// SQL's exact cosine operand and its projection into the router's float32 domain.
/// Scale before narrowing so a finite, nonzero operand remains finite and nonzero.
pub fn cosine_components(value: &Value) -> Option<(Vec<f64>, Vec<f32>)> {
    let view = value.list_view()?;
    if !vector_index_spec_step::is_operand_length(view.len()) { return None; }
    let components = (0..view.len()).map(|index| view.cosine_component(index)).collect::<Option<Vec<_>>>()?;
    // Every component is finite.
    let scale = components.iter().fold(0, |held, component| vector_index_spec_step::raised(held, component.to_bits()));
    if !vector_index_spec_step::has_direction(scale) { return None; }
    let scale = f64::from_bits(scale);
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
        for end in 0..bytes.len() { assert!(VectorSpec::decode(&bytes[..end]).is_err(), "{end}"); }
        assert!(VectorSpec::decode(&[&bytes[..], &[0]].concat()).is_err());
        for tag in (0..=u8::MAX).filter(|tag| *tag != 1) {
            for at in 0..2 {
                let mut unknown = bytes;
                unknown[at] = tag;
                assert!(VectorSpec::decode(&unknown).is_err(), "{tag} at {at}");
            }
        }
    }

    #[test]
    fn a_declaration_that_no_reader_takes_is_not_written() {
        let spec = |dimensions, recall| VectorSpec { dimensions, method: Method::Ivf, recall };
        for recall in [f64::from_bits(1), f64::MIN_POSITIVE, 0.5, 1.0] {
            let accepted = spec(u32::MAX, recall);
            assert_eq!(VectorSpec::decode(&accepted.encode().unwrap()).unwrap(), accepted);
        }
        for refused in [
            spec(0, 0.5), spec(3, 0.0), spec(3, -0.0), spec(3, -0.5), spec(3, f64::from_bits(1.0f64.to_bits() + 1)),
            spec(3, 1.5), spec(3, f64::INFINITY), spec(3, f64::NEG_INFINITY), spec(3, f64::NAN), spec(3, -f64::NAN),
        ] {
            assert!(refused.encode().is_err());
            let bytes = rtdb_value::codec::image(&stored::Declaration {
                method: refused.method, dimensions: refused.dimensions, recall_bits: refused.recall.to_bits(),
            });
            assert!(VectorSpec::decode(&bytes).is_err());
        }
    }
}
