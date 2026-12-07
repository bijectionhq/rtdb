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
//! - `aws::{PrivateCa, FunctionUrlPort}` (feature `aws`) are the adapter.
//! - [`issuance::Issuance`] is the stateless issuance function.
//! - [`NodeIdentity`] is the process's chain and key, with rustls client and
//!   server configurations that follow renewals.
//! - [`Renewal`] renews at `T_cert/3` and tells the agent to hand off its
//!   holdings before expiry.
//! - Process keys implement the signing port in `rtdb-crypto`.

#[cfg(feature = "aws")]
pub mod aws;
mod certificate;
pub mod issuance;
mod key;
mod node;
mod port;
mod renewal;
mod subject;
mod trust;
pub mod trust_roots;

pub use certificate::{Certificate, Leaf};
pub use issuance::T_CERT;
pub use key::NodeKey;
pub use node::{Admit, NodeIdentity, admit_any, admit_cell, admit_pool};
pub use port::IdentityPort;
pub use renewal::{Clock, InstallHook, Policy, Renewal, Standing, SystemClock};
pub use subject::{CONTROL_POOL, Certified, KEEPERS_POOL, NodeId, Scope, Subject, valid_name};
pub use trust::{Trust, Usage};

pub mod capability;
