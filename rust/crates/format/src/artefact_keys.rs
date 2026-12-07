use {rtdb_value::error::{Anomaly, Result}, rtdb_columnar::object_keys::{ArtefactId, ArtefactOwner, ArtefactPack, TableSlug, TrieKey}};

use crate::derived::{BuildId, DerivedOrigin, FormatGeneration, KindId, OwnerView, ReadPattern};

macro_rules! named_by_artefact_id {
    ($($record:ty),*) => {$(
        impl $record {
            /// The definition and layout the record names, by ordinal and encoding.
            pub fn artefact_id(&self) -> ArtefactId { ArtefactId::new(self.definition_ordinal(), self.encoding()) }

            pub fn names(&self, id: &ArtefactId) -> bool { self.definition_ordinal() == id.ordinal && self.encoding() == id.encoding }

            /// Whether the record names a definition at all: an empty encoding names none.
            pub fn names_any(&self) -> bool { self.definition_ordinal.is_some() && !self.encoding().is_empty() && self.encoding().len() <= 512 }
        }
    )*};
}

named_by_artefact_id!(crate::log::proto::ArtefactRecord, crate::log::proto::SearchRun, crate::log::proto::TermDirectoryRoot);

fn invalid_key(value: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-key", format!("Invalid storage key: {value}"))
}

/// The owner of a record on `trie`'s entry: the trie, or its partition group for a group-scoped record.
pub fn artefact_owner(trie: &TrieKey, record: &crate::log::proto::ArtefactRecord) -> Result<ArtefactOwner> {
    match record.scope() {
        crate::log::proto::ArtefactScope::Trie => Ok(ArtefactOwner::Trie(trie.clone())),
        crate::log::proto::ArtefactScope::PartGroup => trie.part_group().map(ArtefactOwner::Group)
            .ok_or_else(|| Anomaly::incorrect("rtdb.format/invalid-artefact-scope", format!("Trie {trie} belongs to no partition group"))),
        crate::log::proto::ArtefactScope::Pack => {
            if record.pack_members.len() > ArtefactPack::MAX_MEMBERS { return Err(invalid_key("artefact pack members")); }
            let members = record.pack_members.iter().map(|key| key.parse()).collect::<Result<Vec<_>>>()?;
            let pack = ArtefactPack::new(members)?;
            if !pack.members().contains(trie) || !pack.members().iter().map(ToString::to_string).eq(record.pack_members.iter().cloned()) {
                return Err(invalid_key("artefact pack owner"));
            }
            Ok(ArtefactOwner::Pack(pack))
        }
    }
}

/// The host-owned object key for a derived record: `tables/{slug}/artefacts/{owner}/{kind}/{origin}/{build}.{format}`.
///
/// Plug-ins never format or parse this key; every build mints a fresh [`BuildId`], so no two builds share an address.
pub fn derived_object_key(
    slug: &TableSlug,
    owner: &ArtefactOwner,
    kind: &KindId,
    origin: DerivedOrigin,
    build: BuildId,
    format: FormatGeneration,
) -> String {
    format!(
        "{}/artefacts/{owner}/{kind}/{}/{build}.{format}",
        slug.table_prefix(),
        origin.key_segment(),
    )
}

impl crate::log::proto::ArtefactRecord {
    /// The resolved [`OwnerView`] this record was built over (X8''', X8'''').
    pub fn owner_view(&self) -> OwnerView {
        OwnerView::from_metadata_overlay(self.owner_view.as_deref())
    }

    /// The declared read pattern of this derived object, defaulting to `Whole` when unset.
    pub fn declared_read_pattern(&self) -> ReadPattern {
        match self.read_pattern {
            Some(1) => ReadPattern::Ranged,
            _ => ReadPattern::Whole,
        }
    }

    /// The typed format generation of this derived record, when recorded and non-zero.
    pub fn typed_format_generation(&self) -> Option<FormatGeneration> {
        self.format_generation.and_then(FormatGeneration::new)
    }

    /// The unique build identity minted when this record's object was built, if recorded.
    pub fn build_id(&self) -> Result<Option<BuildId>> {
        self.build_id.as_deref().map(BuildId::from_slice).transpose()
    }
}

/// The object a record on `trie`'s entry names: under the trie's own prefix, or under its partition group's for a group-scoped record.
pub fn recorded_artefact_key(slug: &TableSlug, trie: &TrieKey, record: &crate::log::proto::ArtefactRecord) -> Result<String> {
    slug.owner_artefact_key(&artefact_owner(trie, record)?, record.kind(), &record.artefact_id(), record.definition_version())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn artefact_records_hold_no_index_name() {
        let id = ArtefactId::new(16_390, "standard.a1p2f16");
        let record = crate::log::proto::ArtefactRecord {
            kind: Some("search".into()), definition_ordinal: Some(id.ordinal), encoding: Some(id.encoding.clone()),
            definition_version: Some(7), ..Default::default()
        };
        assert_eq!(record.artefact_id(), id);
        let encoded = prost::Message::encode_to_vec(&record);
        assert!(!encoded.windows(b"my_index".len()).any(|window| window == b"my_index"), "a record carries no index name");
    }
}
