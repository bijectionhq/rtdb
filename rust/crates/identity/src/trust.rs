//! Chain validation under the regional root (SPEC P6 `verify`).

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use rtdb_types::Result;
use rustls::{
    crypto::CryptoProvider,
    pki_types::{CertificateDer, TrustAnchor, UnixTime, pem::PemObject},
};
use webpki::{EndEntityCert, KeyUsage, anchor_from_trusted_cert};

use crate::{Certified, certificate::parse_leaf, subject::invalid};

/// Which end of a channel the verified certificate authenticates.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Usage {
    Client,
    Server,
}

/// The trust anchors: the regional root, under which every cell CA and the
/// region-scope CA issue.
#[derive(Clone)]
pub struct Trust {
    anchors: Arc<[TrustAnchor<'static>]>,
    provider: Arc<CryptoProvider>,
}

impl Trust {
    pub fn new(roots: &[CertificateDer<'_>]) -> Result<Self> {
        let anchors = roots
            .iter()
            .map(|root| {
                anchor_from_trusted_cert(root)
                    .map(|anchor| anchor.to_owned())
                    .map_err(|_| invalid("Invalid trust anchor"))
            })
            .collect::<Result<Vec<_>>>()?;
        if anchors.is_empty() {
            return Err(invalid("No trust anchors"));
        }
        Ok(Self {
            anchors: anchors.into(),
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        })
    }

    pub fn from_pem(pem: &[u8]) -> Result<Self> {
        let roots = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| invalid("Invalid trust anchor PEM"))?;
        Self::new(&roots)
    }

    /// The anchors as a rustls root store, for TLS stacks that verify chains
    /// themselves (the keepers' transport).
    pub fn root_store(&self) -> rustls::RootCertStore {
        rustls::RootCertStore { roots: self.anchors.to_vec() }
    }

    pub fn provider(&self) -> &Arc<CryptoProvider> {
        &self.provider
    }

    /// The chain is the leaf followed by intermediates. The certificate must
    /// be unexpired at `now`, chain to an anchor, permit `usage`, and name
    /// exactly one `{node, cell, pool, role}`.
    pub fn verify(
        &self,
        chain: &[CertificateDer<'_>],
        now: SystemTime,
        usage: Usage,
    ) -> Result<Certified> {
        let since = now
            .duration_since(UNIX_EPOCH)
            .map_err(|_| invalid("The clock precedes 1970"))?;
        self.verify_at(chain, UnixTime::since_unix_epoch(since), usage)
    }

    pub(crate) fn verify_at(
        &self,
        chain: &[CertificateDer<'_>],
        now: UnixTime,
        usage: Usage,
    ) -> Result<Certified> {
        let (leaf, intermediates) = chain
            .split_first()
            .ok_or_else(|| invalid("An empty certificate chain"))?;
        let end_entity =
            EndEntityCert::try_from(leaf).map_err(|_| invalid("Unparseable certificate"))?;
        let usage = match usage {
            Usage::Client => KeyUsage::client_auth(),
            Usage::Server => KeyUsage::server_auth(),
        };
        end_entity
            .verify_for_usage(
                self.provider.signature_verification_algorithms.all,
                &self.anchors,
                intermediates,
                now,
                usage,
                None,
                None,
            )
            .map_err(|_| invalid("The certificate does not chain to the regional root"))?;
        let leaf = parse_leaf(leaf)?;
        Ok(Certified {
            node: leaf.subject.node,
            scope: leaf.subject.scope,
            role: leaf.subject.role,
            not_after: leaf.not_after,
            key: leaf.key,
        })
    }
}
