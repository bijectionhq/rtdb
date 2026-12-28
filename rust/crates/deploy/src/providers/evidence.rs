//! Who may have signed the evidence that RTDB retains: segment geneses, checkpoints, fences and fork boundaries.
//!
//! The deployment's `trust` decides who may connect, and its CAs certify evidence of any time. A CA of `retiredTrust`
//! certifies evidence that was signed no later than its retirement, and no connection: it never enters a [`Trust`] that
//! a TLS configuration, an identity or an operator check reads.
//!
//! The log client asks for each by its own trait: a reply of this moment is judged by `trust` alone
//! ([`EvidenceVerifier::now`]). Keepers receive the same cutoffs at startup.

#[path = "evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use logkeeper_contract::{Caller, ClusterId, IdentitySignature, EvidenceVerifier, IdentityVerifier, KeeperId, SignKind, Zone};
use logkeeper_pki::{CaEvidenceVerifier, CaIdentityVerifier, RetiredCa};
use rtdb_identity::{Trust, Usage};
use rtdb_value::error::Result;

use crate::deployment::{RetiredAt, invalid};

/// How many issuers a process names in its log. A signature states its issuer itself, so the names need a bound.
const NAMED_ISSUERS: usize = 16;

/// A former CA, for the diagnosis of refused evidence. [`CaEvidenceVerifier`] judges what it certifies.
struct Former {
    trust: Trust,
    /// The last millisecond at which a signature under this CA counts.
    through_ms: u64,
}

pub(super) struct TrustedCas {
    trust: Trust,
    former: Vec<Former>,
    /// Logkeeper's own verifier, so RTDB and the cell's keepers judge evidence by one rule.
    verifier: CaEvidenceVerifier,
    /// The issuers of refused evidence that the process log has named.
    named: Mutex<BTreeSet<String>>,
}

/// The anchors of `former` as Logkeeper reads them, with the first moment of each certificate.
fn retired_ca(former: &Trust, retired_at: RetiredAt) -> Result<RetiredCa> {
    let pem: String = former.anchors().iter()
        .map(|anchor| rtdb_net::tls::pem::encode("CERTIFICATE", anchor.as_ref()))
        .collect();
    RetiredCa::from_pem(pem.as_bytes(), retired_at.epoch_ms())
        .map_err(|refusal| invalid(format!("caPem of a retired CA: {refusal}")))
}

impl TrustedCas {
    /// The verifier of keepers' replies and of retained evidence. A signature counts only under a certificate that
    /// `trust` issued, or that a CA of `retired` issued if the signature is no later than that CA's retirement.
    ///
    /// [`CaEvidenceVerifier::new`] refuses a retired CA whose key `trust` also holds, because its certificates still
    /// connect, a key that `retired` names twice, because the later retirement would win in silence, a retirement after
    /// `now`, and one before the CA's own certificate begins, because it would certify nothing.
    pub(super) fn open(trust: &Trust, retired: Vec<(Trust, RetiredAt)>, now: SystemTime) -> Result<Arc<dyn EvidenceVerifier>> {
        let now_ms = now.duration_since(UNIX_EPOCH).ok().and_then(|elapsed| u64::try_from(elapsed.as_millis()).ok())
            .ok_or_else(|| invalid("The clock of this process is outside the range of a retirement"))?;
        let cas = retired.iter().map(|(former, retired_at)| retired_ca(former, *retired_at)).collect::<Result<Vec<_>>>()?;
        let verifier = CaEvidenceVerifier::new(CaIdentityVerifier::new(logkeeper_pki::TrustAnchors::from(&trust.root_store().roots[..])), cas, now_ms)
            .map_err(|refusal| invalid(format!("retiredTrust: {refusal}")))?;
        let former = retired.into_iter()
            .map(|(trust, retired_at)| Former { trust, through_ms: retired_at.epoch_ms() })
            .collect();
        Ok(Arc::new(Self { trust: trust.clone(), former, verifier, named: Mutex::new(BTreeSet::new()) }))
    }

    /// Passes on what the verifier judged, and looks for the CA of a signature that it refused.
    fn diagnosed<T>(&self, judged: Option<T>, at_ms: u64, usage: Usage, signature: &IdentitySignature) -> Option<T> {
        if evidence_step::needs_diagnosis(judged.is_some()) {
            self.name_missing_ca(at_ms, usage, signature);
        }
        judged
    }

    /// Names the CA of a refused signature in the process log, once, if no configured CA certifies its signer. A false
    /// signature under a configured CA is another fault, and nothing is said of it here.
    fn name_missing_ca(&self, at_ms: u64, usage: Usage, signature: &IdentitySignature) {
        let at = UNIX_EPOCH + Duration::from_millis(at_ms);
        let logkeeper_contract::SignerCredential::CertChain(chain) = signature.credential() else { return };
        let live = self.trust.certifies(chain, at, usage);
        let retired = !live && self.former.iter().any(|ca| {
            evidence_step::covers(at_ms, ca.through_ms) && ca.trust.certifies(chain, at, usage)
        });
        if !evidence_step::issuer_missing(live, retired) { return; }
        let Some(issuer) = rtdb_identity::stated_issuer(chain) else { return };
        let mut named = self.named.lock().unwrap_or_else(PoisonError::into_inner);
        if !evidence_step::report_issuer(named.len(), NAMED_ISSUERS, named.contains(&issuer)) { return; }
        named.insert(issuer.clone());
        drop(named);
        tracing::error!(
            %issuer, signed_at_ms = at_ms,
            "No configured CA certifies the signer of this evidence at its time, so what rests on it does not open. \
             If a former CA of the cell issued it, that CA belongs in retiredTrust with its retiredAt, in every process of \
             the cell. Never return a retired CA to the trust bundle: its certificates would connect again",
        );
    }
}

impl IdentityVerifier for TrustedCas {
    fn verify_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        let judged = self.verifier.now().verify_identity(keeper, at_ms, kind, bytes, signature);
        self.diagnosed(judged, at_ms, Usage::Server, signature)
    }

    fn verify_keeper_node(
        &self, keeper: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        let judged = self.verifier.now().verify_keeper_node(keeper, cluster, at_ms, kind, bytes, signature);
        self.diagnosed(judged.then_some(()), at_ms, Usage::Server, signature).is_some()
    }

    fn verify_caller(
        &self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Caller> {
        let judged = self.verifier.now().verify_caller(at_ms, kind, bytes, signature);
        self.diagnosed(judged, at_ms, Usage::Client, signature)
    }

    /// `None`, as the contract asks of a verifier that always judges alike: no reload changes these anchors.
    fn snapshot(&self) -> Option<Arc<dyn IdentityVerifier>> { None }
}

impl EvidenceVerifier for TrustedCas {
    fn now(&self) -> &dyn IdentityVerifier { self }

    /// `None` for the reason of [`IdentityVerifier::snapshot`].
    fn unchanging(&self) -> Option<Arc<dyn EvidenceVerifier>> { None }

    fn kept_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        let judged = self.verifier.kept_identity(keeper, at_ms, kind, bytes, signature);
        self.diagnosed(judged, at_ms, Usage::Server, signature)
    }

    fn kept_keeper_node(
        &self, keeper: KeeperId, cluster: &ClusterId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        let judged = self.verifier.kept_keeper_node(keeper, cluster, at_ms, kind, bytes, signature);
        self.diagnosed(judged.then_some(()), at_ms, Usage::Server, signature).is_some()
    }

    fn kept_caller(
        &self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Caller> {
        let judged = self.verifier.kept_caller(at_ms, kind, bytes, signature);
        self.diagnosed(judged, at_ms, Usage::Client, signature)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::IdentitySigner;
    use rtdb_domain::names::DomainName;
    use rtdb_identity::{NodeIdentity, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_identity_records::{NodeSubject, PoolAddress};

    use super::*;

    const KIND: SignKind = SignKind::WriterBinding;

    fn authority() -> Arc<LocalAuthority> {
        LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap()
    }

    fn retired(authority: &LocalAuthority, at_ms: u64) -> Vec<(Trust, RetiredAt)> {
        vec![(authority.trust(), RetiredAt::from_epoch_ms(at_ms))]
    }

    async fn signed(authority: &Arc<LocalAuthority>, bytes: &[u8]) -> IdentitySignature {
        let subject = NodeSubject::follower(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), PoolAddress::new("cell", "pool").unwrap(),
        ).unwrap().with_domain(DomainName::try_from("bound".to_owned()).unwrap()).unwrap();
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
        super::super::keepers::transport_identity(&identity).unwrap().sign(KIND, bytes).unwrap()
    }

    fn now_ms() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
    }

    #[tokio::test]
    async fn a_retired_ca_certifies_what_was_signed_before_its_retirement_and_nothing_after() {
        let (former, current) = (authority(), authority());
        let signature = signed(&former, b"genesis").await;
        let signed_at = now_ms();
        let retirement = signed_at + 1_000;
        let later = UNIX_EPOCH + Duration::from_millis(signed_at + 60_000);
        let verifier = TrustedCas::open(&current.trust(), retired(&former, retirement), later).unwrap();
        assert!(verifier.kept_caller(signed_at, KIND, b"genesis", &signature).is_some());
        assert!(verifier.kept_caller(retirement, KIND, b"genesis", &signature).is_some());
        assert!(verifier.kept_caller(retirement + 1, KIND, b"genesis", &signature).is_none());
        assert!(verifier.kept_caller(signed_at, KIND, b"another genesis", &signature).is_none());
        // The same signature is no answer of this moment.
        assert!(verifier.now().verify_caller(signed_at, KIND, b"genesis", &signature).is_none());

        let without = TrustedCas::open(&current.trust(), Vec::new(), later).unwrap();
        assert!(without.kept_caller(signed_at, KIND, b"genesis", &signature).is_none());
        let live = signed(&current, b"genesis").await;
        assert!(without.kept_caller(now_ms(), KIND, b"genesis", &live).is_some());
    }

    #[test]
    fn a_ca_is_not_both_trusted_and_retired_nor_retired_twice_or_in_the_future() {
        let (former, current) = (authority(), authority());
        let now = SystemTime::now();
        let past = now_ms() - 60_000;
        for (trust, ca) in [
            (former.trust(), retired(&former, past)),
            (current.trust(), retired(&former, now_ms() + 60_000)),
            (current.trust(), [retired(&former, past), retired(&former, past + 1)].concat()),
        ] {
            let refused = TrustedCas::open(&trust, ca, now).err().unwrap();
            assert_eq!(refused.code, crate::errors::INVALID_DEPLOYMENT);
        }
        assert!(TrustedCas::open(&current.trust(), retired(&former, past), now).is_ok());
    }

    #[test]
    fn a_ca_is_not_retired_before_its_own_certificate_begins() {
        // A self-signed CA certificate that begins at 2026-12-23T04:38:29Z.
        const FORMER: &str = "-----BEGIN CERTIFICATE-----
MIIBbTCCARKgAwIBAgIUMBmi36DuFEhx+T+LTQsLmjhQ86MwCgYIKoZIzj0EAwIw
GzEZMBcGA1UEAwwQcnRkYiBmb3JtZXIgY2VsbDAgFw0yNjEyMjMwNDM4MjlaGA8y
MTI2MTEyOTA0MzgyOVowGzEZMBcGA1UEAwwQcnRkYiBmb3JtZXIgY2VsbDBZMBMG
ByqGSM49AgEGCCqGSM49AwEHA0IABHViIKcJFWfcWoMVMyApeDSuiPZjMrDVaJ6J
Zb8F9aoyeqycCnOzYndAnCFwSlocBbZ9SLcagouP9bizWB626HWjMjAwMB0GA1Ud
DgQWBBSTtasLVPR9zhRV+InXopKL4H7KJzAPBgNVHRMBAf8EBTADAQH/MAoGCCqG
SM49BAMCA0kAMEYCIQDo6TPiniYH2HcpAZ9pHh6ltwe/shN6i76HXzPKs76mBwIh
ALdxxOwufdzZLRz3Z7Yc2nwe1KyauFM7txI6ekJwK/uR
-----END CERTIFICATE-----";
        const BEGINS_MS: u64 = 1_798_000_709_000;

        let current = authority();
        let former = Trust::from_pem(FORMER.as_bytes(), Arc::new(UrnSubjectCodec::logkeeper())).unwrap();
        let now = UNIX_EPOCH + Duration::from_millis(BEGINS_MS + 60_000);
        let open = |at_ms| TrustedCas::open(&current.trust(), vec![(former.clone(), RetiredAt::from_epoch_ms(at_ms))], now);
        // A time in seconds, taken for milliseconds, is such a moment too.
        for early in [BEGINS_MS - 1, BEGINS_MS / 1_000] {
            assert_eq!(open(early).err().unwrap().code, crate::errors::INVALID_DEPLOYMENT, "{early}");
        }
        assert!(open(BEGINS_MS).is_ok());
    }
}
