use std::{
    path::PathBuf,
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_format_keys::table_keys::ArtefactOwner;
use rtdb_storage_encoding::hash::Digest;
use rtdb_format_keys::derived::ReadPattern;
use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use super::KindDescriptor;

/// Pure synchronous cancellation check passed to passive derived builders without binding them to a runtime.
pub trait CancelCheck: Send + Sync {
    fn is_cancelled(&self) -> bool;
}

impl CancelCheck for tokio_util::sync::CancellationToken {
    fn is_cancelled(&self) -> bool {
        tokio_util::sync::CancellationToken::is_cancelled(self)
    }
}

/// One derived object staged on local storage by the host stager before publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedObject {
    pub path: PathBuf,
    pub sha256: Digest,
    pub length: u64,
}

/// Host staging port supplied to passive builders: builders stage bytes and never format object keys.
pub trait DerivedStager: Send + Sync {
    fn stage_bytes(&self, bytes: &[u8]) -> Result<StagedObject>;
}

/// The input an owner build reads: one table's owner and its decoded event batches under one owner view.
pub struct OwnerEvents {
    pub table: TableRef,
    pub owner: ArtefactOwner,
    pub owner_digest: [u8; 32],
    pub pages: Vec<(u32, FundedBatch)>,
    pub memory: Arc<MemoryBudget>,
}

/// The pure output of a passive builder: one self-contained staged object, its read pattern and its opaque receipt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuiltDerived {
    pub object: StagedObject,
    pub read: ReadPattern,
    pub receipt: Vec<u8>,
}

/// Passive builder port implemented by each side-index plug-in and by the intrinsic entity-history kind.
///
/// Builders hold no schedules, clocks or base records: the database's maintenance jobs plan
/// them, read the owner's events under one owner view, call `build`, and publish the resulting record.
#[async_trait]
pub trait DerivedBuilder: Send + Sync {
    fn descriptor(&self) -> KindDescriptor;

    async fn build(
        &self,
        declaration: Option<&IndexDeclaration>,
        owner: &OwnerEvents,
        stager: &dyn DerivedStager,
        cancellation: &dyn CancelCheck,
    ) -> Result<BuiltDerived>;
}
