//! P6 Identity: node certificates (SPEC §2 P6, OD-SP13).
//!
//! A channel's peer key belongs to the subject of an unexpired certificate
//! under the regional root. The certificate names `{node, cell, pool, role}`
//! and never a database. `ingress`, `reconcile` and `steward` certificates
//! are cell-wide and name the reserved pool [`CELL_WIDE`]. The subject's
//! `{cell, pool, role}` comes from the caller's ECS task role, never from a
//! field the caller chose. A process keeps one key for its life; renewal is
//! a CSR over that same key.
//!
//! - [`IdentityPort`] is the thin port: `obtain`, `renew`, `verify`.
//! - [`FakeAuthority`] is the deterministic fake for the simulator.
//! - `aws::{PrivateCa, FunctionUrlPort}` (feature `aws`) are the adapter.
//! - [`issuance::Issuance`] is the stateless issuance function.
//! - [`NodeIdentity`] is the process's chain and key, with rustls client and
//!   server configurations that follow renewals.
//! - [`Renewal`] renews at `T_cert/3` and tells the agent to release its
//!   holdings before expiry.
//! - [`Signer`] signs grants with the process key; [`verify`] checks them
//!   against the key's SPKI digest.

#[cfg(feature = "aws")]
pub mod aws;
mod certificate;
mod fake;
pub mod issuance;
mod key;
mod node;
mod port;
mod renewal;
mod sign;
mod subject;
mod trust;

pub use certificate::{Certificate, Leaf};
pub use fake::{FakeAuthority, FakePort};
pub use issuance::T_CERT;
pub use key::NodeKey;
pub use node::{Admit, NodeIdentity, admit_any, admit_cell, admit_roles};
pub use port::IdentityPort;
pub use renewal::{Clock, InstallHook, Policy, Renewal, Standing, SystemClock};
pub use sign::{SignatureAlgorithm, Signer, VerifyingKey, verify};
pub use subject::{CELL_WIDE, Certified, KeyDigest, NodeId, Role, Scope, Subject, valid_name};
pub use trust::{Trust, Usage};
