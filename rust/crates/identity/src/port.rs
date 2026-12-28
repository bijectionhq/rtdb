//! The `rtdb-identity` port (SPEC P6, C-MIGRATION-9): `obtain`, `renew`,
//! `verify`. One adapter talks to the issuance function in front of the
//! cell's private CA; a deterministic fake serves the simulator.

use std::time::SystemTime;

use async_trait::async_trait;
use rtdb_value::error::Result;
use rustls::pki_types::CertificateDer;

use crate::{Certificate, NodeKey};
use rtdb_identity_records::Certified;

#[path = "port_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod port_step;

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

async fn issue<P: IdentityPort + ?Sized>(port: &P, request: port_step::Issue<&NodeKey>) -> Result<Certificate> {
    let (renewing, key) = port_step::dispatch(request);
    if renewing { port.renew(key).await } else { port.obtain(key).await }
}

#[async_trait]
impl<P: IdentityPort + ?Sized> IdentityPort for std::sync::Arc<P> {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        issue(self.as_ref(), port_step::obtain_request(key)).await
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        issue(self.as_ref(), port_step::renew_request(key)).await
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        let (chain, now) = port_step::verification(chain, now);
        (**self).verify(chain, now)
    }
}
