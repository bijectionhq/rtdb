//! P6 Identity: node certificates (SPEC §2 P6, OD-SP13).
//!
//! A channel's peer key belongs to the subject of an unexpired certificate
//! under the regional root. The certificate names `{node, cell, pool}`: never
//! a role and never a database. The control plane's certificates name the
//! cell's [`CONTROL_POOL`]. The subject's `{cell, pool}` comes from the
//! caller's ECS task role, never from a
//! field the caller chose. A process keeps one key for its life; renewal is
//! a CSR over that same key.
//!
//! - [`IdentityPort`] is the thin port: `obtain`, `renew`, `verify`.
//! - `fake::FakeAuthority` (feature `test-util`) is the deterministic fake for the simulator.
//! - `aws::{PrivateCa, FunctionUrlPort}` (feature `aws`) are the adapter.
//! - [`issuance::Issuance`] is the stateless issuance function.
//! - [`NodeIdentity`] is the process's chain and key, with rustls client and
//!   server configurations that follow renewals.
//! - [`Renewal`] renews at `T_cert/3` and tells the agent to hand off its
//!   holdings before expiry.
//! - [`Signer`] signs grants with the process key; [`verify`] checks them
//!   against the key's SPKI digest.

#[cfg(feature = "aws")]
pub mod aws;
mod certificate;
#[cfg(feature = "test-util")]
pub mod fake;
pub mod issuance;
mod key;
mod node;
mod port;
mod renewal;
mod sign;
mod subject;
mod trust;

pub use certificate::{Certificate, Leaf};
pub use issuance::T_CERT;
pub use key::NodeKey;
pub use node::{Admit, NodeIdentity, admit_any, admit_cell, admit_pool};
pub use port::IdentityPort;
pub use renewal::{Clock, InstallHook, Policy, Renewal, Standing, SystemClock};
pub use sign::{SignatureAlgorithm, Signer, VerifyingKey, verify};
pub use subject::{CONTROL_POOL, Certified, KEEPERS_POOL, KeyDigest, NodeId, Scope, Subject, valid_name};
pub use trust::{Trust, Usage};
