#[path = "profile_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod profile_step;

use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    ops::Range,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_storage_encoding::position::PhysicalObjectVersion;
use rtdb_value::timestamp::Timestamp;

use rtdb_unit_contract::{error::Result, key::ObjectKey};
use crate::{namespace::NamespaceId, object::{BlobMeta, ListContinuation}};

/// One observed object version entry from [`VersionInventory`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionEntry {
    pub key: ObjectKey,
    pub version: PhysicalObjectVersion,
    pub size: u64,
    pub is_latest: Option<bool>,
    pub is_delete_marker: bool,
}

/// Native version cursors can carry more than one marker and are bound to their origin.
#[derive(Clone, PartialEq, Eq)]
pub enum VersionContinuation {
    Memory(ListContinuation),
    #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
    Cloud(bijection_object_store::VersionCursor),
}

impl std::fmt::Debug for VersionContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VersionContinuation(..)")
    }
}

/// One page of provider version evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionPage {
    pub entries: Vec<VersionEntry>,
    pub next: Option<VersionContinuation>,
}

/// Passive port carried by [`Versioning::Versioned`] for reading provider-neutral version evidence.
#[async_trait]
pub trait VersionInventory: Send + Sync {
    async fn observe_head(&self, key: &ObjectKey) -> Result<BlobMeta>;
    async fn observe_read(
        &self,
        key: &ObjectKey,
        range: Option<Range<u64>>,
    ) -> Result<(Bytes, Option<PhysicalObjectVersion>)>;
    async fn list_versions(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&VersionContinuation>,
        limit: usize,
    ) -> Result<VersionPage>;
}

/// Passive port carried by [`Holds::Retention`] for applying provider object-retention holds.
#[async_trait]
pub trait RetentionHolds: Send + Sync {
    async fn place_hold(
        &self,
        key: &ObjectKey,
        version: &PhysicalObjectVersion,
        retain_until: Timestamp,
    ) -> Result<()>;
}

/// An opened immutable local file for mmap-capable readers, minted only by the fs leaf.
pub struct LocalFile {
    file: File,
    length: u64,
}

impl LocalFile {
    pub fn from_file(file: File, length: u64) -> Self {
        Self { file, length }
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    pub fn into_reader(self) -> LocalFileReader {
        LocalFileReader { file: self.file }
    }
}

pub struct LocalFileReader {
    file: File,
}

impl Read for LocalFileReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(buf)
    }
}

impl Seek for LocalFileReader {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(pos)
    }
}

/// Passive port carried by [`Locality::LocalFiles`] — minted ONLY by the filesystem leaf.
#[async_trait]
pub trait LocalFiles: Send + Sync {
    async fn open_local(&self, key: &ObjectKey) -> Result<LocalFile>;
}

fn format_report(report: profile_step::Report<'_>, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match report {
        profile_step::Report::Observed(capability, text) => {
            f.debug_struct(profile_step::observed_name(capability)).field("observed", &text).finish()
        }
        profile_step::Report::Opaque(capability) => f.write_str(profile_step::port_name(capability)),
    }
}

/// Probed versioning capability of a storage provider (Pass L §3.1, decision 1).
#[derive(Clone)]
pub enum Versioning {
    Unversioned { observed: String },
    Versioned(Arc<dyn VersionInventory>),
}

impl std::fmt::Debug for Versioning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let report = match self {
            Self::Unversioned { observed } => profile_step::unversioned(observed),
            Self::Versioned(_) => profile_step::versioned(),
        };
        format_report(report, f)
    }
}

/// Probed object-retention-hold capability of a storage provider.
#[derive(Clone)]
pub enum Holds {
    None { observed: String },
    Retention(Arc<dyn RetentionHolds>),
}

impl std::fmt::Debug for Holds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let report = match self {
            Self::None { observed } => profile_step::no_holds(observed),
            Self::Retention(_) => profile_step::retention(),
        };
        format_report(report, f)
    }
}

/// Probed locality of a storage provider; `LocalFiles` is minted only by `rtdb-store-fs`.
#[derive(Clone)]
pub enum Locality {
    Remote { observed: String },
    LocalFiles(Arc<dyn LocalFiles>),
}

impl std::fmt::Debug for Locality {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let report = match self {
            Self::Remote { observed } => profile_step::remote(observed),
            Self::LocalFiles(_) => profile_step::local_files(),
        };
        format_report(report, f)
    }
}

/// Probed durability guarantee; never silently downgraded (Pass L invariant 18).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Durability {
    /// Local filesystem probed for full barrier sync (`F_FULLFSYNC` on Apple, `fsync` + parent dir sync elsewhere).
    FullSync { observed: String },
    /// A local sync policy that can leave acknowledged writes in a volatile drive cache.
    Fsync { observed: String },
    /// Remote object store confirming durability before acknowledgement.
    ProviderDurable { observed: String },
}

/// Native, age-bounded expiry of unrecorded staged uploads verified by the open probe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageExpiry {
    pub observed: String,
    pub max_age: Duration,
}

/// Probed facts and optional capability ports returned once by a provider leaf's `open` (Pass L §3.1).
/// Pass O matches the deployment against this value once, exhaustively.
#[derive(Clone, Debug)]
pub struct ProviderProfile {
    pub namespace: NamespaceId,
    pub versioning: Versioning,
    pub holds: Holds,
    pub locality: Locality,
    pub durability: Durability,
    pub stage_expiry: StageExpiry,
}
