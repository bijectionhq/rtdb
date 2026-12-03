//! The `rtdb-identity` port (SPEC P6, C-MIGRATION-9): `obtain`, `renew`,
//! `verify`. One adapter talks to the issuance function in front of the
//! cell's private CA; a deterministic fake serves the simulator.

use std::time::SystemTime;

use async_trait::async_trait;
use rtdb_types::Result;
use rustls::pki_types::CertificateDer;

use crate::{Certificate, Certified, NodeKey, Usage};

#[async_trait]
pub trait IdentityPort: Send + Sync {
    /// A first certificate over `key`. The names come from the caller's task
    /// role, never from the request.
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate>;
    /// A fresh certificate over the same key, so the tenure key never changes.
    async fn renew(&self, key: &NodeKey) -> Result<Certificate>;
    /// `{node, cell, pool, role, not_after}` of an unexpired chain under the
    /// regional root.
    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified>;
}

/// Shared by adapters: verification needs only the trust anchors.
pub(crate) fn verify_client(
    trust: &crate::Trust,
    chain: &[CertificateDer<'_>],
    now: SystemTime,
) -> Result<Certified> {
    trust.verify(chain, now, Usage::Client)
}
