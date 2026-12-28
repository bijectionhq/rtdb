//! Exact content reads for one physical file view of one catalog table.

use rtdb_value::error::public;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::ErasedSubjects;
use rtdb_catalog::{CatalogTrie, ForkCap};
use rtdb_fold_persisted::persisted::{ErasedPages, HeldVersions, emptied_versions_of, erased_pages_of, held_versions_of};
use rtdb_format_keys::table_keys::TableSlug;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};
use tokio_util::sync::CancellationToken;

pub(super) struct FileContent<'a> {
    buffers: &'a Arc<BufferPool>,
    memory: &'a Arc<MemoryBudget>,
    slug: &'a TableSlug,
    trie: &'a CatalogTrie,
    table: &'a TableRef,
}

impl<'a> FileContent<'a> {
    pub(super) fn new(
        buffers: &'a Arc<BufferPool>,
        memory: &'a Arc<MemoryBudget>,
        slug: &'a TableSlug,
        trie: &'a CatalogTrie,
        table: &'a TableRef,
    ) -> Self {
        Self { buffers, memory, slug, trie, table }
    }

    pub(super) async fn held_versions(&self, units: &[[u8; 32]]) -> Result<HeldVersions> {
        held_versions_of(self.buffers, self.memory, self.slug, self.trie, self.table, units, None).await
    }

    /// Those of [`Self::held_versions`] that a view under `cap` shows.
    pub(super) async fn shown_versions(&self, units: &[[u8; 32]], cap: Option<ForkCap>) -> Result<HeldVersions> {
        held_versions_of(self.buffers, self.memory, self.slug, self.trie, self.table, units, cap).await
    }

    pub(super) async fn emptied_versions(&self) -> Result<HeldVersions> {
        emptied_versions_of(self.buffers, self.memory, self.trie).await
    }

    pub(super) async fn locate(&self, subjects: &ErasedSubjects) -> Result<ErasedPages> {
        self.pages(subjects, true).await
    }

    /// The audit reads from the data footer if the routing metadata is already punctured.
    pub(super) async fn audit(&self, subjects: &ErasedSubjects) -> Result<ErasedPages> {
        let error = match self.locate(subjects).await {
            Ok(pages) => return Ok(pages),
            Err(error) => error,
        };
        super::audit::require_lost_route(error.has_detail(public::KEY_LOST), error)?;
        self.pages(subjects, false).await
    }

    async fn pages(&self, subjects: &ErasedSubjects, routed: bool) -> Result<ErasedPages> {
        erased_pages_of(
            self.buffers, self.memory, &CancellationToken::new(),
            self.slug, self.trie, subjects, self.table, routed,
        ).await
    }
}
