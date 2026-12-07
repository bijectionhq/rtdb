//! Passive deterministic fault decorator over any [`IdentityPort`], constructible only from
//! [`Consultation`] (Pass O §3.2, N10(b)).

use std::time::SystemTime;

use async_trait::async_trait;
use rtdb_effects::deterministic::{CallDecision, CallSite, Consultation, ProcessIdentity};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rustls::pki_types::CertificateDer;

use crate::{Certificate, Certified, IdentityPort, NodeKey};

/// Passive [`IdentityPort`] decorator consulting [`Consultation`] on obtain, renew, and verify.
pub struct Faulty<P> {
    inner: P,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<P> Faulty<P> {
    pub fn new(inner: P, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }

    fn lost_ack(operation: &'static str) -> Anomaly {
        Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb.identity/ack-lost",
            format!("Deterministic fault lost identity {operation} reply"),
        )
    }
}

#[async_trait]
impl<P: IdentityPort + Send + Sync> IdentityPort for Faulty<P> {
    async fn obtain(&self, key: &NodeKey) -> Result<Certificate> {
        let site = CallSite::new("identity", "obtain", "");
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await?;
        let cert = self.inner.obtain(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("obtain"));
        }
        Ok(cert)
    }

    async fn renew(&self, key: &NodeKey) -> Result<Certificate> {
        let site = CallSite::new("identity", "renew", "");
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await?;
        let cert = self.inner.renew(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("renew"));
        }
        Ok(cert)
    }

    fn verify(&self, chain: &[CertificateDer<'_>], now: SystemTime) -> Result<Certified> {
        let site = CallSite::new("identity", "verify", "");
        match self.consultation.consult_call(&self.process, &site) {
            CallDecision::Proceed | CallDecision::Delay(_) => self.inner.verify(chain, now),
            CallDecision::Refuse(anomaly) => Err(anomaly),
            CallDecision::LoseAck => {
                let _ = self.inner.verify(chain, now)?;
                Err(Self::lost_ack("verify"))
            }
        }
    }
}
