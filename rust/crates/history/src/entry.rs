use std::collections::BTreeSet;

use prost::Message;
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};

use crate::proto;

use crate::schemas::{ENTRY_ID, ENTRY_NAME};

pub type Section = Framed;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Entry {
    sections: Vec<Section>,
}

impl Entry {
    pub fn new(sections: Vec<Section>) -> Result<Self> {
        let mut families = BTreeSet::new();
        for section in &sections {
            if section.family().is_empty() {
                return Err(invalid("Section family is empty"));
            }
            if matches!(section.family(),
                "rtdb.fold.SlicedDefinitions" | "rtdb.fold.SlicedDefinitionsSnapshot"
                | "rtdb.fold.TenancyEdits" | "rtdb.fold.TenancySnapshot")
            {
                return Err(invalid(format!("Retired C9 section family: {}", section.family())));
            }
            if !families.insert(section.family()) {
                return Err(invalid(format!("Duplicate section family: {}", section.family())));
            }
        }
        Ok(Self { sections })
    }

    pub fn single<T: Schema>(value: &T) -> Result<Self> {
        Self::new(vec![Framed::encode(value)?.into_untyped()])
    }

    pub fn sections(&self) -> &[Section] { &self.sections }

    pub fn is_empty(&self) -> bool { self.sections.is_empty() }

    pub fn section(&self, family: &str) -> Option<&Section> {
        self.sections.iter().find(|section| section.family() == family)
    }

    pub fn decode_section<T: Schema>(&self) -> Result<Option<T>> {
        self.section(T::NAME).map(Section::decode).transpose()
    }
}

impl Schema for Entry {
    const NAME: &'static str = ENTRY_NAME;
    const ID: SchemaId = ENTRY_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::Entry {
            sections: self.sections.iter().map(|section| proto::Section {
                family: Some(section.family().into()),
                schema: Some(section.schema().0.to_vec()),
                payload: Some(section.bytes().to_vec()),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::Entry::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::Entry> for Entry {
    type Error = Anomaly;

    fn try_from(entry: proto::Entry) -> Result<Self> {
        Self::new(entry.sections.into_iter().map(decode_section).collect::<Result<_>>()?)
    }
}

fn decode_section(section: proto::Section) -> Result<Section> {
    let family = section.family.filter(|family| !family.is_empty()).ok_or_else(|| invalid("Section family is absent"))?;
    let schema = section.schema.and_then(|schema| schema.try_into().ok()).map(SchemaId)
        .ok_or_else(|| invalid("Section schema must contain 32 bytes"))?;
    let payload = section.payload.ok_or_else(|| invalid("Section payload is absent"))?;
    Ok(Section::from_parts(family, schema, payload))
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ENTRY, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn section(family: &str) -> Section {
        Section::from_parts(family.into(), SchemaId([1; 32]), Vec::new())
    }

    #[test]
    fn entry_round_trip_preserves_section_order_and_empty_payload() {
        let entry = Entry::new(vec![section("rtdb.Z"), section("rtdb.A")]).unwrap();
        let frame = Framed::encode(&entry).unwrap().into_untyped();
        assert_eq!(frame.decode::<Entry>().unwrap(), entry);
        assert_eq!(Entry::try_decode(&[]).unwrap(), Entry::default());
    }

    #[test]
    fn entry_decoder_refuses_duplicate_families_and_absent_payloads() {
        let section = proto::Section { family: Some("rtdb.A".into()), schema: Some(vec![1; 32]), payload: Some(vec![]) };
        let repeated = proto::Entry { sections: vec![section.clone(), section.clone()] };
        let absent = proto::Entry { sections: vec![proto::Section { payload: None, ..section }] };
        for entry in [repeated, absent] {
            assert_eq!(Entry::try_decode(&entry.encode_to_vec()).unwrap_err().code.name, "rtdb.history/invalid-entry");
        }
    }

    #[test]
    fn retired_c9_families_are_refused_before_opening_their_payloads() {
        for family in ["rtdb.fold.SlicedDefinitions", "rtdb.fold.SlicedDefinitionsSnapshot",
            "rtdb.fold.TenancyEdits", "rtdb.fold.TenancySnapshot"] {
            let frame = proto::Entry { sections: vec![proto::Section {
                family: Some(family.into()), schema: Some(vec![1; 32]), payload: Some(vec![0xff]),
            }] };
            assert_eq!(Entry::try_decode(&frame.encode_to_vec()).unwrap_err().code, crate::errors::INVALID_ENTRY);
        }
    }

    #[test]
    fn framing_refuses_unreadable_schemas_before_decoding() {
        let mut id = Entry::ID;
        id.0[0] ^= 1;
        let frame = Section::from_parts(Entry::NAME.into(), id, Vec::new());
        assert_eq!(frame.decode::<Entry>().unwrap_err().code.name, "rtdb.history/behind-schema");
    }
}
