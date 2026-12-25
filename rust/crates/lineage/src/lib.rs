//! Fork-family manifests, lineage secrets and descendant hold fencing.
//!
//! # What a lost record costs
//!
//! Four records lead a collection from one database of a family to another: the lineage register of the child, the reference to its
//! birth catalog under the owner, the entry in the parent's list of children, and the birth record. An absent record isn't one that
//! nobody needs, so a pass that misses one keeps the files and tells the operator
//! (`rtdb_erasure_birth_record_lost_total`, which names the child and the record). Known limits, each of two independent losses:
//!
//! - The reference and the list entry of one child: a pass over the owner no longer finds the child, and can delete a file that
//!   the child reads. The metric tells of the first of the two.
//! - The register and the birth record of one child: a pass over the child takes it for a founder, and can delete a file that the
//!   owner still names. The metric tells of the first of the two.
//!
//! One limit needs a single loss: the register of the successor of an imported database that never flushed. Its birth record reads
//! like that of an import, which has no parent, so a pass over the successor doesn't find the owner. A pass over the owner still
//! finds the successor and tells of the loss.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
pub mod lineage;
pub mod lineage_secrets;
