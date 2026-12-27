//! The one text form of a byte field in a control that a head annex holds: unpadded URL-safe Base64.
//!
//! JSON writes bytes as a list of numbers, up to four characters for each, and the annex has little room
//! ([`rtdb_log::head_annex::CONTROL_ROOM`]). A field takes this form with `#[serde(with = "crate::byte_text")]`. A value has
//! one text, and any other form is refused: a list, padding, another alphabet, and trailing bits that are not zero.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_log::EvidenceDigest;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod byte_text_step;

/// A value that is written as one text, or as null where it is an option without a value.
pub trait ByteText: Sized {
    fn to_text(&self) -> Option<String>;
    fn from_text(text: Option<String>) -> Option<Self>;
}

impl ByteText for Vec<u8> {
    fn to_text(&self) -> Option<String> { Some(URL_SAFE_NO_PAD.encode(self)) }
    fn from_text(text: Option<String>) -> Option<Self> { URL_SAFE_NO_PAD.decode(text?).ok() }
}

impl ByteText for [u8; 32] {
    fn to_text(&self) -> Option<String> { Some(URL_SAFE_NO_PAD.encode(self)) }
    fn from_text(text: Option<String>) -> Option<Self> { Vec::from_text(text)?.try_into().ok() }
}

impl ByteText for EvidenceDigest {
    fn to_text(&self) -> Option<String> { self.bytes().to_text() }
    fn from_text(text: Option<String>) -> Option<Self> { <[u8; 32]>::from_text(text).map(Self::stored) }
}

impl<T: ByteText> ByteText for Option<T> {
    fn to_text(&self) -> Option<String> { self.as_ref().and_then(T::to_text) }
    fn from_text(text: Option<String>) -> Option<Self> {
        byte_text_step::nullable(text.is_some(), T::from_text(text))
    }
}

pub fn serialize<T: ByteText, S: Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
    value.to_text().serialize(serializer)
}

/// A field that is left out is refused, also for an option.
pub fn deserialize<'de, T: ByteText, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
    T::from_text(Option::deserialize(deserializer)?).ok_or_else(|| D::Error::custom("a byte field is not in its one text form"))
}

/// The children of a split, each with the digest of its filter.
pub mod children {
    use super::*;

    #[derive(Serialize, Deserialize)]
    #[serde(transparent)]
    struct Filter(#[serde(with = "super")] [u8; 32]);

    pub fn serialize<S: Serializer>(children: &[(Uuid, [u8; 32])], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(children.iter().map(|(child, filter)| (child, Filter(*filter))))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<(Uuid, [u8; 32])>, D::Error> {
        Ok(Vec::<(Uuid, Filter)>::deserialize(deserializer)?.into_iter().map(|(child, Filter(filter))| (child, filter)).collect())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Fields {
        #[serde(with = "crate::byte_text")]
        key: Vec<u8>,
        #[serde(with = "crate::byte_text")]
        digest: Option<[u8; 32]>,
        #[serde(with = "crate::byte_text::children")]
        children: Vec<(Uuid, [u8; 32])>,
    }

    #[test]
    fn a_byte_field_has_one_text_and_every_other_form_is_refused() {
        let value = Fields { key: vec![255, 254], digest: Some([7; 32]), children: vec![(Uuid::from_u128(1), [255; 32])] };
        let written = serde_json::to_value(&value).unwrap();
        assert_eq!(written["key"], json!("__4"));
        assert_eq!(written["digest"].as_str().unwrap().len(), 43);
        assert_eq!(serde_json::from_value::<Fields>(written.clone()).unwrap(), value);
        let with = |field: &str, text: serde_json::Value| {
            let mut other = written.clone();
            other[field] = text;
            serde_json::from_value::<Fields>(other)
        };
        assert_eq!(with("digest", json!(null)).unwrap().digest, None);
        for other in [json!([255, 254]), json!("__4="), json!("//4"), json!("__5"), json!("_"), json!(null)] {
            assert!(with("key", other.clone()).is_err(), "{other}");
        }
        for other in [json!(vec![7; 32]), json!("__4"), json!("")] { assert!(with("digest", other.clone()).is_err(), "{other}"); }
        assert!(with("children", json!([[Uuid::from_u128(1), vec![7; 32]]])).is_err());
        let mut short = written.clone();
        short.as_object_mut().unwrap().remove("digest").unwrap();
        assert!(serde_json::from_value::<Fields>(short).is_err());
    }
}
