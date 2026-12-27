//! P6 Identity: node certificates (SPEC §2 P6, OD-SP13).
//!
//! A channel's peer key belongs to the subject of an unexpired certificate
//! under the regional root. The certificate names `{node, cell, pool}` and,
//! in a data pool, whether it may write and which reader it is ([`PoolRole`]); never a database. The control
//! plane's certificates name the cell's [`CONTROL_POOL`]. The configured platform attestation port checks
//! the caller and supplies the names for issuance. A process keeps one key for its life; renewal is
//! a CSR over that same key.
//!
//! - [`IdentityPort`] is the thin port: `obtain`, `renew`, `verify`.
//! - [`issuance::Issuance`] is the stateless issuance function.
//! - [`NodeIdentity`] is the process's chain and key, with rustls client and
//!   server configurations that follow renewals, including the listener a node
//!   presents to clients. A data-pool certificate names its [`ClientDomain`]
//!   hostname, and a [`NodePool::Ingress`] certificate names the cell's client DNS wildcard.
//! - [`Renewal`] renews at `T_cert/3` and tells the agent to hand off its
//!   holdings before expiry.
//! - [`cell_authority::CellAuthority`] tells a client of the cell which writers and
//!   keepers its CAs certify, from the CAs alone.
//! - Process keys implement the signing port in `rtdb-crypto`.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod cell_authority;
mod certificate;
#[allow(clippy::expect_used, reason = "Only tests call it. A broken promise fails the test.")]
pub mod contract;
#[cfg(test)]
pub mod faulty;
pub mod ingress;
pub mod issuance;
mod key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod names_step;
pub mod local;
mod node;
mod operator;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_role;
pub use pool_role::{PoolRole, ProcessKind};
pub use operator::{OperatorSubject, OperatorIdentity, OperatorAdmission, CertifiedOperator};
mod port;
mod renewal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod renewal_step;
pub mod subject;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod subject_step;
mod trust;
pub mod errors;
pub mod issuer_records;
pub mod network_caps;

pub use certificate::{Certificate, Leaf};
pub use issuance::T_CERT;
pub use key::NodeKey;
pub use node::{MemberCertificate, NodeIdentity, PeerPolicy};
#[cfg(feature = "sim")]
pub use node::simulation_time_provider;
pub use port::IdentityPort;
pub use renewal::{InstallHook, Policy, Renewal, Standing};
pub use subject::{CONTROL_POOL, INGRESS_POOL, KEEPERS_POOL, CertificatePlacement, Certified, ClientDomain, NodePool, NodeSubject, PoolAddress, SubjectCodec, UrnSubjectCodec};
pub use trust::{Trust, Usage, stated_issuer};
