use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod validation;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wire;

pub use placement::Entry;
use validation::Invalid;

use crate::{SectionFamily, schemas::{ENTRY_ID, ENTRY_NAME}};

pub type Section = Framed;

impl Entry {
    pub fn new(sections: Vec<Section>) -> Result<Self> {
        Self::checked(sections).map_err(|(_, why, frame)| match why {
            Invalid::Empty => invalid("Section family is empty"),
            Invalid::Retired => invalid(format!("Retired C9 section family: {}", frame.family())),
            Invalid::Duplicate => invalid(format!("Duplicate section family: {}", frame.family())),
        })
    }

    pub fn single<T: Schema>(value: &T) -> Result<Self> {
        Self::new(vec![Framed::encode(value)?])
    }

    pub fn decode_section<T: Schema>(&self) -> Result<Option<T>> {
        self.section(T::NAME).map(Section::decode).transpose()
    }

    /// Whether a section's family is one of `class`. A name without a family is in none.
    pub fn any_in(&self, class: fn(SectionFamily) -> bool) -> bool {
        self.sections().iter().any(|section| SectionFamily::of(section.family()).is_some_and(class))
    }

    /// Whether every section's family is one of `class`. A name without a family is in none.
    pub fn all_in(&self, class: fn(SectionFamily) -> bool) -> bool {
        self.sections().iter().all(|section| SectionFamily::of(section.family()).is_some_and(class))
    }

    /// Exact wire byte length of one section frame in [`Entry::encode`] without allocating.
    pub fn section_encoded_len(family_len: usize, payload_len: usize) -> usize {
        in_memory(wire::section_len(family_len as u64, payload_len as u64))
    }

    /// Exact wire byte length of [`Entry::encode`] without allocating.
    pub fn encoded_len(&self) -> usize {
        in_memory(wire::encoded_len(self.sections()))
    }
}

impl Schema for Entry {
    const NAME: &'static str = ENTRY_NAME;
    const ID: SchemaId = ENTRY_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(wire::encode(&self.sections))
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let sections = wire::decode(bytes, |name| std::str::from_utf8(name).ok().map(str::to_owned))
            .map_err(|why| invalid(match why {
                wire::Refusal::Envelope => "A history entry requires complete canonical sections",
                wire::Refusal::Section => "A section requires its family, 32-byte schema and payload in canonical order",
                wire::Refusal::Family => "A section family requires UTF-8",
            }))?;
        Self::new(sections)
    }
}

/// A length past what this process can address reads as the largest one, which no budget admits.
fn in_memory(len: Option<u64>) -> usize {
    len.and_then(|len| usize::try_from(len).ok()).unwrap_or(usize::MAX)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_ENTRY)))]
fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ENTRY, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reference as proto;
    use prost::Message;

    fn section(family: &str) -> Section {
        Section::from_parts(family.into(), SchemaId([1; 32]), Vec::new())
    }

    #[test]
    fn entry_round_trip_preserves_section_order_and_empty_payload() {
        let entry = Entry::new(vec![section("rtdb.Z"), section("rtdb.A")]).unwrap();
        assert_eq!(entry.encoded_len(), entry.encode().unwrap().len());
        let frame = Framed::encode(&entry).unwrap();
        assert_eq!(frame.decode::<Entry>().unwrap(), entry);
        assert_eq!(Entry::try_decode(&[]).unwrap(), Entry::default());
        assert_eq!(Entry::default().encoded_len(), 0);
        let big = Entry::new(vec![
            Section::from_parts("rtdb.big".into(), SchemaId([2; 32]), vec![0xab; 105_000]),
            Section::from_parts("rtdb.small".into(), SchemaId([3; 32]), vec![1, 2, 3]),
        ]).unwrap();
        assert_eq!(big.encoded_len(), big.encode().unwrap().len());
    }

    #[test]
    fn register_pages_move_payloads_and_preserve_every_lookup() {
        let sections: Vec<_> = ["named-1", "other-1", "other-2", "named-2"].into_iter().enumerate()
            .map(|(i, name)| Section::from_parts(name.into(), SchemaId([i as u8; 32]), vec![i as u8; 8])).collect();
        let pointers: Vec<_> = sections.iter().map(|section| section.bytes().as_ptr()).collect();
        let entry = Entry::new(sections).unwrap();
        let original = entry.clone();
        let names = ["named-2", "named-1"];
        let (other, named) = entry.split(&names);
        assert_eq!(other.sections(), &original.sections()[1..3]);
        assert_eq!(named.sections(), &[original.sections()[0].clone(), original.sections()[3].clone()]);
        let joined = other.join(named, &names).unwrap();
        assert_ne!(joined, original);
        for (i, section) in original.sections().iter().enumerate() {
            let actual = joined.section(section.family()).unwrap();
            assert_eq!(actual, section);
            assert_eq!(actual.bytes().as_ptr(), pointers[i]);
        }
        assert_eq!(joined.section("absent"), None);
    }

    #[test]
    fn register_pages_require_disjoint_placement_even_when_one_page_is_empty() {
        let named = Entry::new(vec![section("A")]).unwrap();
        let other = Entry::new(vec![section("B")]).unwrap();
        let names = ["A"];
        assert!(named.clone().join(Entry::default(), &names).is_none());
        assert!(Entry::default().join(other.clone(), &names).is_none());
        assert!(named.clone().join(named.clone(), &names).is_none());
        assert_eq!(Entry::default().join(named.clone(), &names), Some(named));
        assert_eq!(other.clone().join(Entry::default(), &names), Some(other));
        assert_eq!(Entry::default().split(&names), (Entry::default(), Entry::default()));
    }

    #[test]
    fn canonical_sections_match_the_declared_protobuf_and_refuse_torn_fields() {
        for size in [0, 1, 127, 128, 16_383, 16_384] {
            let frame = Section::from_parts("rtdb.Δ".into(), SchemaId([2; 32]), vec![7; size]);
            let entry = Entry::new(vec![frame, section("rtdb.A")]).unwrap();
            let declared = proto::Entry {
                sections: entry.sections().iter().map(|s| proto::Section {
                    family: Some(s.family().into()),
                    schema: Some(s.schema().0.to_vec()),
                    payload: Some(s.bytes().to_vec()),
                }).collect(),
            }.encode_to_vec();
            assert_eq!(entry.encode().unwrap(), declared);
            assert_eq!(Entry::try_decode(&declared).unwrap(), entry);
        }
        let one = Entry::new(vec![section("rtdb.A")]).unwrap().encode().unwrap();
        for end in 1..one.len() {
            assert_eq!(Entry::try_decode(&one[..end]).unwrap_err().code, crate::errors::INVALID_ENTRY);
        }
    }

    #[test]
    fn a_history_entry_rejects_noncanonical_wrappers_and_noncanonical_sections() {
        use rtdb_storage_encoding::submessage;
        let good = proto::Section {
            family: Some("A".into()), schema: Some(vec![3; 32]), payload: Some(Vec::new()),
        }.encode_to_vec();
        let correct = submessage::pack(10, std::slice::from_ref(&good));
        assert_eq!(Entry::try_decode(&correct).unwrap().sections()[0].family(), "A");
        let mut bad_utf8 = good.clone();
        bad_utf8[2] = 255;
        for body in [
            bad_utf8,
            [&[10, 1, 65][..], &good].concat(),
            [&good[3..], &good[..3]].concat(),
            [&[10, 129, 0, 65][..], &good[3..]].concat(),
            [good.as_slice(), &[26, 0]].concat(),
            [good.as_slice(), &[34, 0]].concat(),
        ] {
            let bytes = submessage::pack(10, &[body]);
            assert_eq!(Entry::try_decode(&bytes).unwrap_err().code, crate::errors::INVALID_ENTRY);
        }
        for bytes in [
            [&[10, 128 | good.len() as u8, 0][..], &good].concat(),
            [correct.as_slice(), &[16, 0]].concat(),
            [correct.as_slice(), &[10, 1]].concat(),
            submessage::pack(18, &[good]),
        ] {
            assert_eq!(Entry::try_decode(&bytes).unwrap_err().code, crate::errors::INVALID_ENTRY);
        }
    }

    #[test]
    fn outer_envelope_precedes_the_first_bad_section_or_family() {
        use rtdb_storage_encoding::submessage;
        let mut bad_name = proto::Section {
            family: Some("A".into()), schema: Some(vec![3; 32]), payload: Some(Vec::new()),
        }.encode_to_vec();
        bad_name[2] = 255;
        let bad_section = vec![10, 0];
        let first = submessage::pack(10, &[bad_name.clone(), bad_section.clone()]);
        let second = submessage::pack(10, &[bad_section, bad_name]);
        let text = |name: &[u8]| std::str::from_utf8(name).ok().map(str::to_owned);
        assert!(matches!(wire::decode(&first, text), Err(wire::Refusal::Family)));
        assert!(matches!(wire::decode(&second, text), Err(wire::Refusal::Section)));
        let mut torn = first;
        torn.push(10);
        assert!(matches!(wire::decode(&torn, text), Err(wire::Refusal::Envelope)));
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
    fn first_invalid_family_in_order_determines_the_refusal() {
        let retired = "rtdb.fold.TenancyEdits";
        let result = |names: &[&str]| Entry::checked(names.iter().map(|name| section(name)).collect());
        assert!(matches!(result(&["ok", "", retired]), Err((1, Invalid::Empty, name)) if name.family().is_empty()));
        assert!(matches!(result(&["ok", retired, "ok"]), Err((1, Invalid::Retired, name)) if name.family() == retired));
        assert!(matches!(result(&["ok", "Δ", "ok", retired]), Err((2, Invalid::Duplicate, name)) if name.family() == "ok"));
        assert!(result(&["A", "A\u{301}", "Á", "a"]).is_ok());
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
