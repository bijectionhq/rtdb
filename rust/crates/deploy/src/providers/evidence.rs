//! Who may have signed the evidence that RTDB retains: segment geneses, checkpoints, fences and fork boundaries.
//!
//! The deployment's `trust` decides who may connect, and its CAs certify evidence of any time. A CA of `retiredTrust`
//! certifies evidence that was signed no later than its retirement, and no connection: it never enters a [`Trust`] that
//! a TLS configuration, an identity or an operator check reads.
//!
//! The log client asks for each by its own trait: a reply of this moment is judged by `trust` alone
//! ([`EvidenceVerifier::now`]). The deployment still refuses a `retiredTrust` that names a CA.

#[path = "evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use logkeeper_contract::{Caller, CellId, IdentitySignature, EvidenceVerifier, IdentityVerifier, KeeperId, SignKind, Zone};
use logkeeper_net::CaIdentityVerifier;
use rtdb_identity::{Trust, Usage};
use rtdb_value::error::Result;

use crate::deployment::{RetiredAt, invalid};

/// How many issuers a process names in its log. A signature states its issuer itself, so the names need a bound.
const NAMED_ISSUERS: usize = 16;

struct Anchors {
    trust: Trust,
    verifier: CaIdentityVerifier,
}

impl Anchors {
    fn new(trust: Trust) -> Self {
        let verifier = CaIdentityVerifier::new(trust.root_store());
        Self { trust, verifier }
    }
}

struct Retired {
    anchors: Anchors,
    /// The last millisecond at which a signature under this CA counts.
    through_ms: u64,
}

pub(super) struct TrustedCas {
    live: Anchors,
    retired: Vec<Retired>,
    /// The issuers of refused evidence that the process log has named.
    named: Mutex<BTreeSet<String>>,
}

fn epoch_millis(now: SystemTime) -> Option<u128> {
    let elapsed = now.duration_since(UNIX_EPOCH).ok()?;
    Some(evidence_step::evidence_time(elapsed.as_secs(), elapsed.subsec_millis()))
}

enum Purpose {
    Fresh,
    Kept,
}

impl TrustedCas {
    /// The verifier of keepers' replies and of retained evidence. A signature counts only under a certificate that
    /// `trust` issued, or that a CA of `retired` issued if the signature is no later than that CA's retirement.
    ///
    /// It refuses a retired CA whose key `trust` also holds, because its certificates still connect, a key that `retired`
    /// names twice, because the later retirement would win in silence, and a retirement after `now`.
    pub(super) fn open(trust: &Trust, retired: Vec<(Trust, RetiredAt)>, now: SystemTime) -> Result<Arc<dyn EvidenceVerifier>> {
        if retired.iter().enumerate().any(|(at, (former, _))| {
            let end = evidence_step::prior_issuers(at, retired.len());
            retired[..end].iter().any(|(other, _)| former.shares_a_key_with(other))
        }) {
            return Err(invalid("retiredTrust names the key of one CA twice. Keep the entry with the true retirement"));
        }
        let now_ms = epoch_millis(now);
        let retired = retired.into_iter().map(|(former, retired_at)| {
            if !evidence_step::retired_only(former.shares_a_key_with(trust)) {
                return Err(invalid("A CA of retiredTrust is also in the trust bundle, so its certificates still connect. Remove it from one of the two"));
            }
            let through_ms = retired_at.epoch_ms();
            if !evidence_step::retirement_due(now_ms, through_ms) {
                return Err(invalid("A retiredAt of retiredTrust is in the future"));
            }
            Ok(Retired { anchors: Anchors::new(former), through_ms })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(Self { live: Anchors::new(trust.clone()), retired, named: Mutex::new(BTreeSet::new()) }))
    }

    /// Only retained evidence can fall back to a retired verifier.
    fn judge<T>(
        &self, purpose: Purpose, at_ms: u64, usage: Usage, signature: &IdentitySignature,
        check: impl Fn(&CaIdentityVerifier) -> Option<T>,
    ) -> Option<T> {
        let mut judged = check(&self.live.verifier);
        if evidence_step::try_retired(matches!(purpose, Purpose::Kept), judged.is_some()) {
            judged = self.retired.iter().filter(|ca| evidence_step::covers(at_ms, ca.through_ms))
                .find_map(|ca| check(&ca.anchors.verifier));
        }
        if evidence_step::needs_diagnosis(judged.is_some()) {
            self.name_missing_ca(at_ms, usage, signature);
        }
        judged
    }

    /// Names the CA of a refused signature in the process log, once, if no configured CA certifies its signer. A false
    /// signature under a configured CA is another fault, and nothing is said of it here.
    fn name_missing_ca(&self, at_ms: u64, usage: Usage, signature: &IdentitySignature) {
        let at = UNIX_EPOCH + Duration::from_millis(at_ms);
        let live = self.live.trust.certifies(signature.chain(), at, usage);
        let retired = !live && self.retired.iter().any(|ca| {
            evidence_step::covers(at_ms, ca.through_ms) && ca.anchors.trust.certifies(signature.chain(), at, usage)
        });
        if !evidence_step::issuer_missing(live, retired) { return; }
        let Some(issuer) = rtdb_identity::stated_issuer(signature.chain()) else { return };
        let mut named = self.named.lock().unwrap_or_else(PoisonError::into_inner);
        if !evidence_step::report_issuer(named.len(), NAMED_ISSUERS, named.contains(&issuer)) { return; }
        named.insert(issuer.clone());
        drop(named);
        tracing::error!(
            %issuer, signed_at_ms = at_ms,
            "No configured CA certifies the signer of this evidence at its time, so what rests on it does not open. \
             If the cell's CA was changed, put the former CA back into the trust bundle of the deployment",
        );
    }
}

impl IdentityVerifier for TrustedCas {
    fn verify_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        self.judge(Purpose::Fresh, at_ms, Usage::Server, signature, |ca| ca.verify_identity(keeper, at_ms, kind, bytes, signature))
    }

    fn verify_keeper_node(
        &self, keeper: KeeperId, cell: &CellId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        self.judge(Purpose::Fresh, at_ms, Usage::Server, signature, |ca| {
            ca.verify_keeper_node(keeper, cell, at_ms, kind, bytes, signature).then_some(())
        }).is_some()
    }

    fn verify_caller(
        &self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Caller> {
        self.judge(Purpose::Fresh, at_ms, Usage::Client, signature, |ca| ca.verify_caller(at_ms, kind, bytes, signature))
    }

    /// Its anchors are those of the process and never change.
    fn snapshot(&self) -> Option<Arc<dyn IdentityVerifier>> { None }
}

impl EvidenceVerifier for TrustedCas {
    fn now(&self) -> &dyn IdentityVerifier { self }

    fn unchanging(&self) -> Option<Arc<dyn EvidenceVerifier>> { None }

    fn kept_identity(
        &self, keeper: KeeperId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Zone> {
        self.judge(Purpose::Kept, at_ms, Usage::Server, signature, |ca| ca.verify_identity(keeper, at_ms, kind, bytes, signature))
    }

    fn kept_keeper_node(
        &self, keeper: KeeperId, cell: &CellId, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> bool {
        self.judge(Purpose::Kept, at_ms, Usage::Server, signature, |ca| {
            ca.verify_keeper_node(keeper, cell, at_ms, kind, bytes, signature).then_some(())
        }).is_some()
    }

    fn kept_caller(
        &self, at_ms: u64, kind: SignKind, bytes: &[u8], signature: &IdentitySignature,
    ) -> Option<Caller> {
        self.judge(Purpose::Kept, at_ms, Usage::Client, signature, |ca| ca.verify_caller(at_ms, kind, bytes, signature))
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::IdentitySigner;
    use rtdb_domain::names::DomainName;
    use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};

    use super::*;

    const KIND: SignKind = SignKind::WriterBinding;

    fn authority() -> Arc<LocalAuthority> {
        LocalAuthority::new(rtdb_effects::system::wall(), Duration::from_secs(3600), UrnSubjectCodec::logkeeper()).unwrap()
    }

    fn retired(authority: &LocalAuthority, at_ms: u64) -> Vec<(Trust, RetiredAt)> {
        vec![(authority.trust(), RetiredAt::from_epoch_ms(at_ms))]
    }

    async fn signed(authority: &Arc<LocalAuthority>, bytes: &[u8]) -> IdentitySignature {
        let subject = NodeSubject::follower(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), PoolAddress::new("cell", "pool").unwrap(),
        ).unwrap().with_domain(DomainName::try_from("bound".to_owned()).unwrap()).unwrap();
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), SystemTime::now()).await.unwrap();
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
}
