//! P6 Identity: node certificates (SPEC §2 P6, OD-SP13).
//!
//! A channel's peer key belongs to the subject of an unexpired certificate
//! under the regional root. The certificate names `{node, cell, pool}` and,
//! in a data pool, whether it may write and which reader it is ([`rtdb_identity_records::PoolRole`]); never a database. The control
//! plane's certificates name the cell's [`rtdb_identity_records::CONTROL_POOL`]. The configured platform attestation port checks
//! the caller and supplies the names for issuance. A process keeps one key for its life; renewal is
//! a CSR over that same key.
//!
//! - [`IdentityPort`] is the thin port: `obtain`, `renew`, `verify`.
//! - [`issuance::Issuance`] is the stateless issuance function.
//! - [`NodeIdentity`] is the process's chain and key, with rustls client and
//!   server configurations that follow renewals, including the listener a node
//!   presents to clients. A data-pool certificate names its [`rtdb_identity_records::ClientDomain`]
//!   hostname, and a [`rtdb_identity_records::NodePool::Ingress`] certificate names the cell's client DNS wildcard.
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

mod anchors;
#[path = "trust/trust_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trust_step;
pub mod cell_authority;
#[cfg(feature = "records")]
mod certificate;
#[cfg(feature = "issuance")]
#[allow(clippy::expect_used, reason = "Only tests call it. A broken promise fails the test.")]
pub mod contract;
#[cfg(test)]
pub mod faulty;
#[cfg(feature = "records")]
pub mod ingress;
#[cfg(feature = "issuance")]
pub mod issuance;
#[cfg(feature = "issuance")]
mod key;
#[cfg(feature = "issuance")]
pub mod local;
#[cfg(feature = "issuance")]
mod node;
#[cfg(feature = "issuance")]
mod operator;
#[cfg(feature = "records")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod peer_step;
#[cfg(feature = "issuance")]
pub use operator::{OperatorSubject, OperatorIdentity, OperatorAdmission, CertifiedOperator};
#[cfg(feature = "issuance")]
mod port;
#[cfg(feature = "issuance")]
mod renewal;
#[cfg(feature = "issuance")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod renewal_step;
#[cfg(feature = "records")]
mod urn;
#[cfg(feature = "test-support")]
pub mod test_support;
#[cfg(feature = "issuance")]
mod trust;
pub mod errors;
#[cfg(feature = "issuance")]
pub mod network_caps;

#[cfg(feature = "records")]
pub use certificate::{Certificate, Leaf};
#[cfg(feature = "issuance")]
pub use issuance::T_CERT;
#[cfg(feature = "issuance")]
pub use key::NodeKey;
#[cfg(feature = "issuance")]
pub use node::{MemberCertificate, NodeIdentity};
#[cfg(feature = "sim")]
pub use node::simulation_time_provider;
#[cfg(feature = "issuance")]
pub use port::IdentityPort;
#[cfg(feature = "issuance")]
pub use renewal::{InstallHook, Policy, Renewal, Standing};
#[cfg(feature = "records")]
pub use urn::UrnSubjectCodec;
#[cfg(feature = "issuance")]
pub use trust::{PeerPolicy, Trust, Usage, stated_issuer};
