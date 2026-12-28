//! Framing and readability for owner-defined persisted schemas.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame;

pub use frame::{Framed, SchemaId};

use rtdb_value::error::{Anomaly, Result};

pub trait Schema: Sized + 'static {
    const NAME: &'static str;
    const ID: SchemaId;

    fn encode(&self) -> Result<Vec<u8>>;
    fn try_decode(bytes: &[u8]) -> Result<Self>;
}

impl Framed {
    pub fn encode<T: Schema>(value: &T) -> Result<Self> {
        Ok(Self::from_parts(T::NAME.into(), T::ID, value.encode()?))
    }

    pub fn decode<T: Schema>(&self) -> Result<T> {
        use frame::Mismatch;
        match self.open_as(T::NAME, T::ID) {
            Ok(bytes) => T::try_decode(bytes),
            Err(Mismatch::Family) => Err(Anomaly::from_code(rtdb_value::errors::WRONG_FAMILY, format!(
                "Expected section family {}, received {}", T::NAME, self.family(),
            ))),
            Err(Mismatch::Schema) => Err(behind_schema(self.family(), self.schema())),
        }
    }
}

pub fn behind_schema(family: &str, schema: SchemaId) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BEHIND_SCHEMA, format!(
        "This node cannot read schema {:02x?} for {family}", schema.0,
    )).with_context("family", family.into())
      .with_context("schema", format!("{:02x?}", schema.0).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    struct Counter(u32);

    impl Schema for Counter {
        const NAME: &'static str = "rtdb.test.Counter";
        const ID: SchemaId = SchemaId([0x4d; 32]);

        fn encode(&self) -> Result<Vec<u8>> {
            Ok(self.0.to_le_bytes().to_vec())
        }

        fn try_decode(bytes: &[u8]) -> Result<Self> {
            let bytes = bytes
                .try_into()
                .map_err(|_| Anomaly::from_code(rtdb_value::errors::WRONG_FAMILY, "Expected four counter bytes"))?;
            Ok(Self(u32::from_le_bytes(bytes)))
        }
    }

    #[test]
    fn framing_preserves_the_family_schema_and_payload_bytes() {
        let framed = Framed::encode(&Counter(0x1234_5678)).unwrap();
        assert_eq!(framed, Framed::from_parts(
            Counter::NAME.into(), Counter::ID, 0x1234_5678_u32.to_le_bytes().to_vec(),
        ));
        assert_eq!(framed.family(), "rtdb.test.Counter");
        assert_eq!(framed.schema().0, [0x4d; 32]);
        assert_eq!(framed.bytes(), b"\x78\x56\x34\x12");
        assert_eq!(framed.decode::<Counter>().unwrap(), Counter(0x1234_5678));
    }

    #[test]
    fn matching_payload_with_an_unknown_schema_identity_is_refused() {
        let frame = Framed::from_parts(Counter::NAME.into(), SchemaId([1; 32]), 3_u32.to_le_bytes().to_vec());
        assert_eq!(frame.decode::<Counter>().unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
    }

    #[test]
    fn a_matching_identity_under_another_family_is_refused_before_the_schema_check() {
        for id in [Counter::ID, SchemaId([1; 32])] {
            let frame = Framed::from_parts("rtdb.test.Other".into(), id, 3_u32.to_le_bytes().to_vec());
            assert_eq!(frame.decode::<Counter>().unwrap_err().code, rtdb_value::errors::WRONG_FAMILY);
        }
    }
}
