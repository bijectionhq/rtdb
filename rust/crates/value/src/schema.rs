//! Framing and readability for owner-defined persisted schemas.

use std::marker::PhantomData;

use crate::error::{Anomaly, Result};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SchemaId(pub [u8; 32]);

pub trait Schema: Sized + 'static {
    const NAME: &'static str;
    const ID: SchemaId;

    fn encode(&self) -> Result<Vec<u8>>;
    fn try_decode(bytes: &[u8]) -> Result<Self>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Framed<T = ()> {
    family: String,
    schema: SchemaId,
    bytes: Vec<u8>,
    value: PhantomData<fn() -> T>,
}

impl<T: Schema> Framed<T> {
    pub fn encode(value: &T) -> Result<Self> {
        Ok(Self {
            family: T::NAME.into(),
            schema: T::ID,
            bytes: value.encode()?,
            value: PhantomData,
        })
    }

    pub fn into_untyped(self) -> Framed {
        Framed::from_parts(self.family, self.schema, self.bytes)
    }
}

impl Framed {
    pub fn from_parts(family: String, schema: SchemaId, bytes: Vec<u8>) -> Self {
        Self { family, schema, bytes, value: PhantomData }
    }

    pub fn family(&self) -> &str { &self.family }
    pub fn schema(&self) -> SchemaId { self.schema }
    pub fn bytes(&self) -> &[u8] { &self.bytes }

    pub fn decode<T: Schema>(&self) -> Result<T> {
        if self.family != T::NAME {
            return Err(Anomaly::from_code(crate::errors::WRONG_FAMILY, format!(
                "Expected section family {}, received {}", T::NAME, self.family,
            )));
        }
        if self.schema != T::ID {
            return Err(behind_schema(&self.family, self.schema));
        }
        T::try_decode(&self.bytes)
    }
}

pub fn behind_schema(family: &str, schema: SchemaId) -> Anomaly {
    Anomaly::from_code(crate::errors::BEHIND_SCHEMA, format!(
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
                .map_err(|_| Anomaly::from_code(crate::errors::WRONG_FAMILY, "Expected four counter bytes"))?;
            Ok(Self(u32::from_le_bytes(bytes)))
        }
    }

    #[test]
    fn framing_preserves_the_family_schema_and_payload_bytes() {
        let framed = Framed::encode(&Counter(0x1234_5678)).unwrap().into_untyped();
        assert_eq!(framed.family(), "rtdb.test.Counter");
        assert_eq!(framed.schema().0, [0x4d; 32]);
        assert_eq!(framed.bytes(), b"\x78\x56\x34\x12");
        assert_eq!(framed.decode::<Counter>().unwrap(), Counter(0x1234_5678));
    }

    #[test]
    fn matching_payload_with_an_unknown_schema_identity_is_refused() {
        let frame = Framed::from_parts(Counter::NAME.into(), SchemaId([1; 32]), 3_u32.to_le_bytes().to_vec());
        assert_eq!(frame.decode::<Counter>().unwrap_err().code, crate::errors::BEHIND_SCHEMA);
    }

    #[test]
    fn a_matching_identity_under_another_family_is_refused_before_the_schema_check() {
        for id in [Counter::ID, SchemaId([1; 32])] {
            let frame = Framed::from_parts("rtdb.test.Other".into(), id, 3_u32.to_le_bytes().to_vec());
            assert_eq!(frame.decode::<Counter>().unwrap_err().code, crate::errors::WRONG_FAMILY);
        }
    }
}
