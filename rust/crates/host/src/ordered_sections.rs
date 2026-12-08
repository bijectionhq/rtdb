//! The host's ordered-index section media: each database's object store and memory budget, staging through the
//! node's artefact stager.

use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write as _},
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    artefact::ArtefactDatabase,
    catalog::Decision,
    derived::StagedDerived,
    io::{DerivedOutput, publish_derived_file},
};
use rtdb_ordered_index::{OwnerEventFile, OwnerInput, SectionFiles, SectionPublication, SectionStorage};
use rtdb_unit_store::{
    ObjectStore,
    artefact_io::{ArtefactStager, StagingDirectory, download, open_file, staged_reader_sha256},
};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

/// Opens each database's section media over its own store, staging through `stager`.
pub(crate) struct StoredSections {
    stager: &'static dyn ArtefactStager,
}

impl StoredSections {
    pub(crate) fn new(stager: &'static dyn ArtefactStager) -> Self {
        Self { stager }
    }
}

impl SectionStorage for StoredSections {
    fn database(&self, database: &ArtefactDatabase) -> Arc<dyn SectionFiles> {
        Arc::new(StoredSectionFiles {
            store: Arc::clone(&database.store),
            memory: Arc::clone(&database.memory),
            stager: self.stager,
        })
    }
}

struct StoredSectionFiles {
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
    stager: &'static dyn ArtefactStager,
}

/// A downloaded event file, which keeps its staging directory until it is dropped.
struct StagedInput {
    file: File,
    _directory: Box<dyn StagingDirectory>,
}

impl Read for StagedInput {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(buf)
    }
}

impl Seek for StagedInput {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

#[async_trait]
impl SectionFiles for StoredSectionFiles {
    async fn owner_events(
        &self,
        owner: OwnerInput<'_>,
        cancellation: &CancellationToken,
    ) -> Result<Box<dyn OwnerEventFile>> {
        match owner {
            OwnerInput::Local(path) => Ok(Box::new(open_file(path).map_err(fault)?)),
            OwnerInput::Stored { trie, slug } => {
                let key = trie.data_key(slug)?;
                if let Some(expected) = trie.data_object() {
                    self.store.prefetch_sealed(&key, &expected).await.map_err(fault)?;
                }
                let directory = self.stager.directory("rtdb-ordered-").map_err(fault)?;
                let file = download(
                    self.store.as_ref(),
                    &self.memory,
                    &key,
                    &directory.path().join("input.arrow"),
                    cancellation,
                )
                .await?;
                Ok(Box::new(StagedInput { file, _directory: directory }))
            }
        }
    }

    async fn publish(&self, section: Bytes, publication: SectionPublication<'_>) -> Result<Decision> {
        let directory = self.stager.directory("rtdb-ordered-").map_err(fault)?;
        let path = directory.path().join("ordered.cow");
        {
            let mut file = self.stager.create(&path).map_err(fault)?;
            file.write_all(&section).map_err(fault)?;
            file.flush().map_err(fault)?;
        }
        let mut staged = self.stager.open(&path).map_err(fault)?;
        let length = staged.length().map_err(fault)?;
        let sha256 = staged_reader_sha256(&mut staged)?;
        let SectionPublication { publisher, catalog, entry, base, tries, record } = publication;
        publish_derived_file(
            DerivedOutput::Unit(self.store.as_ref()),
            publisher,
            catalog,
            entry,
            base,
            tries,
            StagedDerived { file: &path, sha256, length, record },
        )
        .await
    }
}

fn fault(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/build", error.to_string())
}
