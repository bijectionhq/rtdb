//! Decision functions for folding the database log.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_methods)]

use rtdb_types::Timestamp;

#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ack;
#[allow(unexpected_cfgs)]
mod admission_bounds;
#[allow(unexpected_cfgs)]
pub mod changes;
#[allow(unexpected_cfgs)]
pub mod codec;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod cover;
pub mod cursor;
#[allow(unexpected_cfgs)]
mod cursor_decision;
pub mod digest;
pub mod erase_mask;
pub mod history;
pub mod install;
#[path = "catalog/publish_step.rs"]
pub mod publish_step;
pub mod root_metadata;
pub mod sketch;
pub mod store_writer;
pub mod table_catalog;
mod writer_fence;
pub mod search;
#[allow(unexpected_cfgs)]
pub mod intake;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod kafka;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod ready;
#[cfg(test)]
#[allow(unexpected_cfgs)]
mod select;

#[cfg(test)]
mod differential;

pub use changes::changes;
pub use cursor::{Cursor, Decision, decide};
pub use history::{Delivery, Folded, Kind, Machine, StepError, Stepped, kind, step};
pub use install::{VerifiedCut, capture, install, verify_cut};

mod fixed_range;
mod owned_changes;

pub use fixed_range::{FixedRangeEvidence, FixedRangeKey, FixedRangeRule, FIXED_RANGE_COMPONENT_BYTES, FIXED_RANGE_MAX_GROUPS, FIXED_RANGE_MAX_IDS};
pub use owned_changes::{OwnedChange, EntityRegion, RangeEvidence, OWNED_CHANGE_PAGE_GROUPS, change_feed_uncovered};

/// The table registry lookup used to address folded rows.
pub trait TableOids {
    fn oid(&self, table: &rtdb_types::TableRef) -> Option<u32>;
    fn table_of(&self, oid: u32) -> Option<&rtdb_types::TableRef>;
}

pub mod temporal;

pub mod live;

pub mod inventory;

pub mod meta;
pub mod snapshot;

pub mod persisted;

pub mod artefact;
pub mod catalog;
pub mod exact_mirror;
pub mod head;
pub mod read;
mod partition;
#[cfg(test)]
mod row_address;
pub mod table_history;


pub use head::HeadState;
pub use partition::{PartitionState, PartitionValue, PreparedWrite, TrieCollection};

pub mod placed_roots;

#[cfg(test)]
mod transaction_tests;

pub mod store;

pub mod pages;

pub mod ledger;

pub mod io;

pub mod artefact_contracts;
