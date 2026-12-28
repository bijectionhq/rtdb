//! Cell issuer registers and the names, roles and placements of a certified process.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod names_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod pool_role;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod subject_step;
pub mod issuer_records;
pub mod errors;
pub mod subject;
pub mod member;
pub use pool_role::{PoolRole, ProcessKind};
pub use subject::{CONTROL_POOL, INGRESS_POOL, KEEPERS_POOL, CertificatePlacement, Certified, ClientDomain, NodePool, NodeSubject, PoolAddress, SubjectCodec};
