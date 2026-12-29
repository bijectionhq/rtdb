//! Section scans and witnessed reads over an admitted storage cut.
//! Both retained memory and persisted pages implement the same source port.
//! The planner chooses access and the query operators bound each page.

pub mod batch;
mod covered;
pub mod index_seek;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_rule;
pub mod filter;
pub mod ordered_merge;
mod page_note;
mod page_operator;
pub mod query;
pub mod seek;
pub mod text;
pub mod total_basis;
pub mod read;
pub mod query_witness;
pub mod count_contributors;
