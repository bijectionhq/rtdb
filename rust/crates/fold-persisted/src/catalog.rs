mod anchor_table;
mod erasure_behind;
mod extension;
mod page_view;
mod pages;
mod placed;
mod pressure;
mod publication;
pub mod publish;
mod publish_record;
mod registry;
pub mod retirement;
pub mod roots;
mod successors;
mod taint;
mod tiered_publication;
mod trie_catalog;
mod unit_filter;
mod unit_set;

pub use extension::{CatalogExtension, CatalogMasks, CatalogRefs, CatalogScope};
pub use page_view::{page_overlay, page_view};
pub use placed::{placed, selects_placed};
pub(crate) use placed::RETIRED_RESTORE_CAUSE;
pub use pages::{
    AbsorbedSketches, BoundedCatalog, CatalogChanges, ComposedBirth, CatalogDelta, FoldImage, OutputSketches,
    CatalogFile, ShardRoot, TableTries, catalog_id, database_id, exact_read_root, page_key, root_key,
    root_name, root_ref, shard_catalog_id, write_census_snapshot,
};
pub use pages::read::{DEFAULT_SKETCH_FETCHES, PageCache, reachable_index_pages, reachable_pages};
pub use erasure_behind::{ErasureBehind, ErasureBehindRegistry, ErasureStage, ErasureStep};
pub use pressure::{Admission, Limits, Share, Shortfall, UnpublishedBudget, WritePressure, admit_bytes};
pub use publication::{Decision, PublicationRequest, PublicationView};
pub use crate::proto::catalog as proto;
pub use publish_record::{
    Derivation, PublishRecord, Retirement, derived_publication, derived_retirement, file_meta,
    sealed_under,
};
pub use publish::{CatalogEvent, CatalogRefusal, Leaf, Life, LiveFile, MergeFence, OwnedCells, TableCat, TableRetirement, file_span, owned_cells};
pub use registry::{
    DefinitionEvent, DefinitionKey, DefinitionRow, HeldDefinition, SketchDrop, SketchGeneration,
    TableCatalog, TableMeta,
};
pub use successors::{NoSuccessors, Successors};
pub use anchor_table::AnchorTable;
pub use rtdb_typed::{erase::hold_unit, seek::is_held_units};
pub use unit_filter::{
    SegmentUnits, UnitEvidence, erasure_units_of, event_units, held_copy_source, require_hold_selected, unit_anchor_keys_of,
};
pub(crate) use unit_filter::{attachment_digests, encoded_unit_digests};
pub use unit_set::{UNIT_SET_ENCODING, UNIT_SET_KIND, UnitSet, fingerprint as unit_fingerprint, put_unit_set, read_unit_set};
pub use taint::{OwedNotice, Taint};
pub use trie_catalog::{
    CatalogTrie, PublishedObject, RestoringIndexes, Shard, TrieCatalog, TrieObjects, TrieSections, TrieState,
};
