#![forbid(unsafe_code)]

//! What the decoded cache keeps: every form that a reader decodes a stored page to, and nothing else.
//!
//! Each value carries the lease that its bytes were opened under and what its reader checks before it takes it. A reader names
//! the form it looks for by its type ([`Decoded`]), and a value of another form under the same key is a miss.

use std::sync::{Arc, Weak, atomic::AtomicU64};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_index_section::section::{Section, part::SectionOutline};

use crate::decoded_cache::PoolId;

#[derive(Clone)]
pub struct DecodedLease {
    pub(crate) lease: rtdb_keys::keyrings::RangeLease,
    pub(crate) generation: u64,
    pub(crate) pool: PoolId,
    pub(crate) budget: Weak<dyn std::any::Any + Send + Sync>,
    pub(crate) unit: ObjectKey,
    pub(crate) evict: Arc<dyn Fn() + Send + Sync>,
}

#[cfg(feature = "arrow")]
mod arrow;
#[cfg(feature = "arrow")]
pub use arrow::{
    CachedEventPage, CachedPageSummary, CachedPutBounds, EmbeddedDirectory, PutBounds, ResidentHistoryDirectory,
    ResidentHistoryPage, ResidentKeyedMetadata,
    ResidentMembershipBlock, ResidentPage, ResidentPointDirectory, ResidentScanMetadata, ScanPublication,
};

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
    #[cfg(feature = "arrow")]
    Events(ResidentPage),
    #[cfg(feature = "arrow")]
    Metadata(ResidentKeyedMetadata),
    #[cfg(feature = "arrow")]
    ScanMetadata(ResidentScanMetadata),
    #[cfg(feature = "arrow")]
    Membership(ResidentMembershipBlock),
    #[cfg(feature = "arrow")]
    Points(ResidentPointDirectory),
    #[cfg(feature = "arrow")]
    HistoryDirectory(ResidentHistoryDirectory),
    #[cfg(feature = "arrow")]
    HistoryPage(ResidentHistoryPage),
    Section(ResidentSection),
    Outline(ResidentOutline),
    #[cfg(test)]
    Bytes(Vec<u8>),
}
