#![forbid(unsafe_code)]

//! What the decoded cache keeps: every form that a reader decodes a stored page to, and nothing else.
//!
//! Each value carries the lease that its bytes were opened under and what its reader checks before it takes it. A reader names
//! the form it looks for by its type ([`Decoded`]), and a value of another form under the same key is a miss.

use std::{ops::Range, sync::{Arc, atomic::AtomicU64}};

use rtdb_blob::key::ObjectKey;
use rtdb_format::{DataFormat, batch::EventBatch, keyed_page::KeyedPage, metadata::MetadataFile, run_index::PointDirectory};
use rtdb_index::section::{Section, part::SectionOutline};
use rtdb_storage_encoding::id::Iid;

use crate::cache::DecodedLease;

/// A decoded event page.
pub struct CachedEventPage {
    pub batch: Arc<arrow_array::RecordBatch>,
    pub events: Option<Arc<EventBatch>>,
    pub iids_sorted: bool,
    /// `rtdb_columnar::page_holds_only_rows` of `batch`. A page that an erase read stays here for the next query.
    pub rows_only: bool,
}

/// An event page under one projection.
pub struct ResidentPage {
    pub entry: Arc<CachedEventPage>,
    pub lease: DecodedLease,
    pub projection: [u8; 32],
    pub object: Option<[u8; 32]>,
    pub digest: Option<[u8; 32]>,
    pub bound: usize,
}

/// The metadata of a file with the bounds of its pages.
pub struct ResidentKeyedMetadata {
    pub data_format: DataFormat,
    pub data_key: ObjectKey,
    pub data_digest: Option<[u8; 32]>,
    pub file: Arc<MetadataFile>,
    pub point: Option<Arc<PointDirectory>>,
    pub pages: Arc<[KeyedPage]>,
    pub length: u64,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
    pub charge_bytes: usize,
}

/// A verified block of the IIDs of a file.
pub struct ResidentMembershipBlock {
    pub keys: Arc<[[u8; 16]]>,
    pub range: Range<u64>,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
}

impl ResidentMembershipBlock {
    pub fn intersects(&self, keys: &[Iid]) -> bool {
        rtdb_format::intersects_iids(&self.keys, keys)
    }
}

/// The compact point directory at the front of a file's metadata.
pub struct ResidentPointDirectory {
    pub point: Arc<PointDirectory>,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
    pub length: u64,
    pub prefix_length: u32,
    pub charge_bytes: usize,
}

/// A run of an index, decoded whole.
pub struct ResidentSection {
    pub section: Section,
    pub lease: DecodedLease,
    pub fingerprint: [u8; 32],
    pub object_digest: [u8; 32],
}

/// The outline of a run of an index.
pub struct ResidentOutline {
    pub outline: SectionOutline,
    pub lease: DecodedLease,
    pub digest: [u8; 32],
    /// The stored bytes that reads by pages took since the run was last read whole.
    pub taken: AtomicU64,
}

mod sealed {
    pub trait Sealed {}
}

/// One of the forms that [`DecodedPage`] lists.
pub trait Decoded: sealed::Sealed + Sized {
    fn into_page(self: Arc<Self>) -> DecodedPage;
    fn of(page: &DecodedPage) -> Option<&Arc<Self>>;
}

macro_rules! decoded_pages {
    ($($(#[$attribute:meta])* $form:ident($value:ty),)+) => {
        /// A value of the decoded cache.
        #[derive(Clone)]
        pub enum DecodedPage { $($(#[$attribute])* $form(Arc<$value>),)+ }

        $(
            $(#[$attribute])*
            impl sealed::Sealed for $value {}

            $(#[$attribute])*
            impl Decoded for $value {
                fn into_page(self: Arc<Self>) -> DecodedPage { DecodedPage::$form(self) }

                fn of(page: &DecodedPage) -> Option<&Arc<Self>> {
                    match page { DecodedPage::$form(value) => Some(value), _ => None }
                }
            }
        )+
    };
}

decoded_pages! {
    Events(ResidentPage),
    Metadata(ResidentKeyedMetadata),
    Membership(ResidentMembershipBlock),
    Points(ResidentPointDirectory),
    Section(ResidentSection),
    Outline(ResidentOutline),
    #[cfg(test)]
    Bytes(Vec<u8>),
}
