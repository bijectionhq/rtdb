use std::collections::BTreeSet;

use prost::Message;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::log::proto::{ArtefactRecord, SearchRun, SearchRunChange, SourceReceipt};

pub const RECORD_KIND: &str = "logical-search";
pub const MAX_RUN_BLOCKS: usize = 256;
/// The half-open shard interval [0, 256), encoded as two big-endian u16 endpoints.
pub const FULL_SHARD_RANGE: [u8; 4] = [0, 0, 1, 0];

impl SourceReceipt {
    fn validates_run(&self, run: &SearchRun) -> bool {
        !self.lineage().is_empty() && self.lineage().len() <= 512
            && self.table().split_once('/').is_some_and(|(schema, table)| !schema.is_empty() && !table.is_empty() && !table.contains('/'))
            && self.table().len() <= 4096 && self.shard_range() == FULL_SHARD_RANGE
            && self.source_rows == run.source_rows && self.blocks == run.blocks
            && self.erase_frontier_digest().len() == 32
            && self.suffix_through.is_some_and(|end| end >= 0)
            && self.checkpoint_boundary == Some(-1) && self.checkpoint_catalog_sha256.is_none()
    }

    pub fn extends(&self, previous: &Self) -> bool {
        self.lineage == previous.lineage && self.table == previous.table && self.shard_range == previous.shard_range
            && self.suffix_through() >= previous.suffix_through()
            && (self.suffix_through() > previous.suffix_through()
                || self.erase_frontier_digest == previous.erase_frontier_digest)
    }
}

impl SearchRun {
    pub fn encoded_size(&self) -> usize { self.encoded_len() }
    pub fn identity(&self) -> Result<[u8; 32]> {
        self.digest.as_deref().and_then(|value| value.try_into().ok())
            .ok_or_else(|| invalid("Search object has no SHA-256 identity"))
    }

    pub fn validate(&self) -> Result<()> {
        self.identity()?;
        if !self.names_any()
            || self.blocks.is_empty() || self.blocks.len() > MAX_RUN_BLOCKS
            || self.blocks[0] < 0 || self.blocks.windows(2).any(|pair| pair[0] >= pair[1])
            || self.source_rows() <= 0 || self.file_size() <= 0 || self.rebuild() < 0
            || self.allocation.as_ref().is_some_and(|value| value.len() != 16)
            || self.locator().is_empty() || self.locator().len() > 32 * 1024
            || self.source_receipt.as_ref().is_some_and(|receipt| !receipt.validates_run(self))
        {
            return Err(invalid("Search run has an invalid definition, extent, or locator"));
        }
        Ok(())
    }

    /// The tail positions of the L0 tries the run covers; `validate` admits only non-negative ones.
    pub fn sources(&self) -> impl Iterator<Item = Version> + '_ {
        self.blocks.iter().map(|&source| Version(source as u64))
    }

    /// The store key of the object the run was published as: a fresh allocation, so the name carries neither the
    /// run's digest nor its table.
    /// A run not yet published as a derived file of a trie has no object to read.
    pub fn object_key(&self) -> Result<String> {
        self.validate()?;
        let object = self.object.clone().ok_or_else(|| Anomaly::incorrect("rtdb.format/unpublished-search-run",
            "A search run is read only from the object it was published as"))?;
        rtdb_columnar::object_keys::published_object_key(object.try_into()?)
    }
}

impl SearchRunChange {
    pub fn from_artefact(record: &ArtefactRecord) -> Result<Self> {
        let decoded = Self::decode(record.stats()).map_err(invalid)?;
        let run = decoded.run.as_ref().ok_or_else(|| invalid("Search publication has no run"))?;
        run.validate()?;
        if record.kind() != RECORD_KIND || run.artefact_id() != record.artefact_id()
            || run.definition_version != record.definition_version || decoded.replaces.len() > MAX_RUN_BLOCKS
            || decoded.replaces.iter().any(|digest| digest.len() != 32)
            || decoded.replaces.iter().collect::<BTreeSet<_>>().len() != decoded.replaces.len()
            || (decoded.retire_only() && !decoded.replaces.is_empty())
            || (decoded.abandon() && (!decoded.retire_only() || run.allocation.is_none()))
            || decoded.prune_settled_at.is_some_and(|position| position < 0 || !decoded.retire_only()
                || decoded.abandon() || run.allocation.is_none() || decoded.term_directory.is_some()
                || decoded.replaces_directory.is_some())
        {
            return Err(invalid("Search publication has inconsistent receipts"));
        }
        Ok(decoded)
    }

    pub fn to_artefact(&self) -> Result<ArtefactRecord> {
        let run = self.run.as_ref().ok_or_else(|| invalid("Search publication has no run"))?;
        Ok(ArtefactRecord {
            kind: Some(RECORD_KIND.into()),
            definition_ordinal: run.definition_ordinal, encoding: run.encoding.clone(),
            definition_version: run.definition_version,
            stats: Some(self.encode_to_vec()),
            ..Default::default()
        })
    }
}

fn invalid(reason: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/search-manifest", reason.to_string())
}

#[cfg(test)]
mod naming_tests {
    use super::*;
    use rtdb_columnar::object_keys::PhysicalObjectName;

    fn run() -> SearchRun {
        SearchRun {
            definition_ordinal: Some(16_390), encoding: Some("docs-body".into()), definition_version: Some(1), blocks: vec![0], digest: Some(vec![0xab; 32]),
            locator: Some(vec![1]), file_size: Some(1), source_rows: Some(1), ..Default::default()
        }
    }

    #[test]
    fn a_search_run_is_read_only_from_its_published_object_whose_name_reveals_no_digest() {
        assert_eq!(run().object_key().unwrap_err().code, "rtdb.format/unpublished-search-run");
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let published = SearchRun { object: Some(producer.history_name().into()), ..run() };
        let key = published.object_key().unwrap();
        assert_eq!(key, rtdb_columnar::object_keys::published_object_key(producer.history_name()).unwrap());
        assert!(!key.contains(&"ab".repeat(32)) && !key.contains("docs"));
    }
}
