//! Table and trie catalogs, publication records and decisions, and derived artefacts.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod rebuild_account;
mod artefact_kind;
mod cold_run;
mod manifest;
mod published_object;
mod trie_entry;
pub mod cold_manifest;
mod named;
mod publication_fields;
mod descriptor;
pub mod derived;
pub mod errors;
pub mod io;
mod publication;
mod erasure_behind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_stage_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_cap;
pub mod page_names;
mod page_view;
mod pressure;
pub mod publish;
mod publish_record;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_record_step;
mod registry;
mod successors;
mod taint;
mod trie_catalog;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trie_catalog_step;
mod unit_filter;
mod unit_segments;
mod unit_set;

pub use cold_manifest::{
    COLD_MANIFEST_VERSION, ColdArchiveRoot, ColdManifest, ColdManifestSummary, ColdOffloadOutcome,
    ColdRunEntry, ColdSource, MAX_COLD_MANIFEST_RUNS, load_cold_manifest, put_cold_manifest,
    holds_none_below, read_cold_manifest,
};
pub use page_view::{page_overlay, page_view};
pub use fork_cap::ForkCap;
pub use erasure_behind::{ErasureBehind, ErasureBehindRegistry, ErasureStage, ErasureStep};
pub use pressure::{Admission, LEVEL_ZERO_FILES, Limits, StagingRoom, UnpublishedBudget, WritePressure, admit_bytes};
pub use publication::{Decision, PublicationRequest};
pub use named::{DroppedBelow, RetryFloor, RunsThrough};
pub use descriptor::file_meta;
pub use publish_record::{
    ColdEraseSettlement, ColdPlan, ColdReplacement, ColdSuccession, ColdSuccessor, Derivation, PlannedRoot, PublishRecord, Retirement, Rewrite, derived_publication, derived_retirement, index_backfill, recorded_rows,
};
pub use publish::{CatalogEvent, CatalogRefusal, Leaf, Life, LiveFile, TableCat};
pub use registry::{
    DefinitionEvent, DefinitionKey, DefinitionRow, HeldDefinition, SketchDrop, SketchGeneration,
    TableCatalog, TableMeta, TableOids, built_in_schema,
};
pub use successors::{FollowedFile, NoSuccessors, PatchedBy, Successors};
pub use unit_filter::{
    RecordedUnits, SegmentUnits, UnitEvidence, erasure_units_of, event_units, posting_unit_of, readable,
};
pub use unit_filter::attachment_digests;
pub(crate) use unit_filter::encoded_unit_digests;
pub use unit_segments::{FailSafe, SegmentEvidence, SegmentSet, UnitSegmentIndex};
pub use unit_set::{PublishedUnitSet, UnitSet, fingerprint as unit_fingerprint, put_unit_set, read_unit_set};
pub use taint::{Erase, ErasedRows, OwedErase, OwedNotice, Taint};
pub use published_object::{PublishedObject, sealed_under};
pub use trie_entry::{CatalogTrie, TrieSections};
pub use trie_catalog::{RestoringIndexes, TrieCatalog};

/// `rtdb.fold.catalog`: a table's publication record and each trie's catalog entry.
pub mod proto;
