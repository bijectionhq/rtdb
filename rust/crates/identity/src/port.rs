//! The `rtdb-identity` port (SPEC P6, C-MIGRATION-9): `obtain`, `renew`,
//! `verify`. One adapter talks to the issuance function in front of the
//! cell's private CA; a deterministic fake serves the simulator.

use std::time::SystemTime;

use async_trait::async_trait;
use rtdb_value::error::Result;
use rustls::pki_types::CertificateDer;

use crate::{Certificate, Certified, NodeKey};

#[async_trait]
pub trait IdentityPort: Send + Sync {
    /// A first certificate over `key`. The issuance provider attests to the names.
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate>;
    /// A fresh certificate over the same key, so the identity key never changes.
    async fn renew(&self, key: &NodeKey) -> Result<Certificate>;
    /// `{node, cell, pool, not_after}` of an unexpired chain under the
    /// regional root.
    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified>;
}

#[async_trait]
impl<P: IdentityPort + ?Sized> IdentityPort for std::sync::Arc<P> {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        (**self).obtain(key).await
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        (**self).renew(key).await
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        (**self).verify(chain, now)
    }
}
