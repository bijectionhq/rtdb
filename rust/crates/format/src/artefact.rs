//! Interpret the generated trie records in the storage key vocabulary.

use rtdb_format_keys::{
    derived::{FormatGeneration, OwnerView},
    table_keys::{ArtefactId, ArtefactOwner, ArtefactPack, TableSlug, TrieKey},
    table_keys_step,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::ordered_hex::invalid_storage_key};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_step;

macro_rules! named_by_artefact_id {
    ($($record:ty),*) => {$(
        impl $record {
            /// The definition and layout the record names, by ordinal and encoding.
            pub fn artefact_id(&self) -> ArtefactId { ArtefactId::new(self.definition_ordinal(), self.encoding()) }

            pub fn names(&self, id: &ArtefactId) -> bool {
                table_keys_step::artefact_record_names(self.definition_ordinal(), id.ordinal, self.encoding() == id.encoding)
            }
        }
    )*};
}

named_by_artefact_id!(crate::trie::proto::ArtefactRecord);

/// The owner of a record on `trie`'s entry: the trie, or its partition group for a group-scoped record.
pub fn artefact_owner(trie: &TrieKey, record: &crate::trie::proto::ArtefactRecord) -> Result<ArtefactOwner> {
    // A record that lost its scope would name the object of one trie where it stands for a group.
    let scope = record.scope.and_then(|scope| crate::trie::proto::ArtefactScope::try_from(scope).ok())
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARTEFACT_SCOPE, format!("A derived file of trie {trie} states no known scope")))?;
    match scope {
        crate::trie::proto::ArtefactScope::Trie => Ok(ArtefactOwner::Trie(trie.clone())),
        crate::trie::proto::ArtefactScope::PartGroup => trie.part_group().map(ArtefactOwner::Group)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ARTEFACT_SCOPE, format!("Trie {trie} belongs to no partition group"))),
        crate::trie::proto::ArtefactScope::Pack => {
            if !table_keys_step::pack_members_len_valid(record.pack_members.len(), ArtefactPack::MAX_MEMBERS) {
                return Err(invalid_storage_key("artefact pack members"));
            }
            let members = record.pack_members.iter().map(|key| key.parse()).collect::<Result<Vec<_>>>()?;
            let pack = ArtefactPack::new(members)?;
            let canonical_members = pack.members().iter().map(ToString::to_string).eq(record.pack_members.iter().map(String::as_str));
            if !owner_step::accepts_pack(pack.members().contains(trie), canonical_members) {
                return Err(invalid_storage_key("artefact pack owner"));
            }
            Ok(ArtefactOwner::Pack(pack))
        }
    }
}

impl crate::trie::proto::ArtefactRecord {
    /// The resolved [`OwnerView`] this record was built over (X8''', X8'''').
    pub fn typed_owner_view(&self) -> OwnerView {
        OwnerView::from_metadata_overlay(self.owner_view.as_deref())
    }

    /// The typed format generation of this derived record, when recorded and non-zero.
    pub fn typed_format_generation(&self) -> Option<FormatGeneration> {
        self.format_generation.and_then(FormatGeneration::new)
    }
}

/// The object a record on `trie`'s entry names: under the trie's own prefix, or under its partition group's for a group-scoped record.
pub fn recorded_artefact_key(slug: &TableSlug, trie: &TrieKey, record: &crate::trie::proto::ArtefactRecord) -> Result<String> {
    slug.owner_artefact_key(&artefact_owner(trie, record)?, record.kind(), &record.artefact_id(), record.definition_version())
}

#[cfg(test)]
mod artefact_record_tests {
    use super::*;

    #[test]
    fn artefact_records_hold_no_index_name() {
        let id = ArtefactId::new(16_390, "standard.a1p2f16");
        let record = crate::trie::proto::ArtefactRecord {
            kind: Some("search".into()), definition_ordinal: Some(id.ordinal), encoding: Some(id.encoding.clone()),
            definition_version: Some(7), ..Default::default()
        };
        assert_eq!(record.artefact_id(), id);
        let encoded = prost::Message::encode_to_vec(&record);
        assert!(!encoded.windows(b"my_index".len()).any(|window| window == b"my_index"), "a record carries no index name");
    }
}
