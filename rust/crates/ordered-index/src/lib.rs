#![recursion_limit = "256"]

//! Per-owner Format 16 ordered secondary indexes on the shared packed `CowTree` (Pass K K-06r).
//! Behavioural spec: `spec/ordered-index.allium`.
//!
//! The crate reaches no object store, file system or async runtime itself: the build lane's byte access goes through
//! the [`media`] ports the host implements, and section pages are read through a `CowTree` page reader.

pub mod accelerate;
#[allow(dead_code)]
mod domain;
pub mod key;
pub mod lane;
pub mod media;
pub mod plugin;
#[allow(dead_code)]
mod replay_coverage;
pub mod section;
#[allow(dead_code)]
mod seek;

use rtdb_format::derived::IndexDeclaration;
use rtdb_value::{
    error::{Anomaly, Result},
    id::TableRef,
};
use sha2::{Digest, Sha256};

pub use accelerate::OrderedIndexAccelerator;
pub use key::{Atom, AtomRef, Family, KeyCodec, Scalar};
pub use lane::OrderedIndexArtefacts;
pub use media::{
    MemorySectionFiles, OwnerEventFile, OwnerInput, SectionFiles, SectionPublication, SectionStorage,
};
pub use plugin::{
    ClaimBoundValue, ClaimOp, DESCRIPTOR as ORDERED_DESCRIPTOR, ORDERED_FORMAT, ORDERED_KIND,
    OrderedClaimPayload, OrderedClaimProvider, OrderedDerivedBuilder, OrderedReader,
    OrderedSpecCodec, ordered_index_plugin,
};
pub use section::{
    DECODED_PAGE_KIND, ORDERED_FORMAT_VERSION, OrderedReceipt, OrderedSectionEntry,
    build_packed_ordered_section, lower_bound_entry, scan_ordered_section,
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Definition {
    pub(crate) name: String,
    pub(crate) table: TableRef,
    pub(crate) columns: Vec<String>,
    pub(crate) version: i64,
}

impl Definition {
    pub(crate) fn from_declaration(declaration: &IndexDeclaration) -> Result<Self> {
        let version = i64::try_from(declaration.generation)
            .map_err(|_| format_error("Expected an ordered index version in i64 range"))?;
        Ok(Self {
            name: declaration.name.clone(),
            table: declaration.table.clone(),
            columns: declaration.columns.clone(),
            version,
        })
    }

    pub(crate) fn artefact_id(&self) -> Result<rtdb_columnar::object_keys::ArtefactId> {
        let mut digest = Sha256::new();
        serde_json::to_writer(
            &mut digest,
            &(
                &self.table.schema,
                &self.table.table,
                &self.name,
                &self.columns,
                self.version,
                ORDERED_FORMAT_VERSION,
            ),
        )
        .map_err(format_error)?;
        let digest = hex::encode(&digest.finalize()[..16]);
        Ok(rtdb_columnar::object_keys::ArtefactId::built_in(format!(
            "oi{ORDERED_FORMAT_VERSION}h{digest}"
        )))
    }
}

pub(crate) fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/format", error.to_string())
}
