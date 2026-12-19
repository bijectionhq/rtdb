//! Capability-chain authentication, the one admission every transport runs for a chain (Pass N §2 `Admission`,
//! §3.3 N-7).
//!
//! A chain is authority, not a credential: it is admitted against the key the TLS handshake proved
//! (`ConnectionProof`), under the trust roots the cell registers, and the login method only decides whether the
//! resulting principal carries an account (`ChainBearer::Account`) or is key-only.
//! Flight SQL and the gRPC services call this one owner; neither re-implements it.

use std::sync::Arc;

use crate::{Authenticator, ChainBearer, MethodOutcome, Principal, TrustRootLookup};
use rtdb_crypto::ConnectionProof;
use logkeeper_contract::effects::WallTime;
use rtdb_value::error::Result;

/// Admits capability chains under one node's authenticator and the cell's trust roots.
#[derive(Clone)]
pub struct ChainAdmission {
    authenticator: Arc<Authenticator>,
    roots: Arc<dyn TrustRootLookup>,
}

impl ChainAdmission {
    pub fn new(authenticator: Arc<Authenticator>, roots: Arc<dyn TrustRootLookup>) -> Self {
        Self { authenticator, roots }
    }

    /// Reads the listener's own pool roots for a separately authenticated member read.
    pub async fn member_grant_roots(
        &self, raw: &[u8],
    ) -> Result<(rtdb_trust::capability::Chain, Arc<rtdb_trust::trust_roots::TrustRootFreshness>)> {
        let chain = super::decode_chain(raw)?;
        let versions = rtdb_trust::capability::RootVersions::naming(chain.root(), chain.root_version());
        let roots = self.roots.roots_for(chain.cell().as_str(), versions).await?;
        Ok((chain, roots))
    }

    pub async fn admit_login(
        &self, raw: &[u8], proof: ConnectionProof, outcome: MethodOutcome, now: WallTime,
    ) -> Result<Arc<Principal>> {
        self.authenticator.admit_login(
            outcome, Some(raw), proof, Some(self.roots.as_ref()), rtdb_value::timestamp::Timestamp(now.as_micros()),
        ).await
    }

    /// Admits `raw` against the connection's proved key for `bearer`.
    pub async fn admit(&self, raw: &[u8], proof: ConnectionProof, bearer: ChainBearer, now: WallTime) -> Result<Arc<Principal>> {
        self.authenticator.admit_capability_chain_with_lookup(raw, proof, bearer, self.roots.as_ref(), now).await
    }

    /// Admits a further chain presented inside an already admitted call (a watch subscription), keeping the
    /// admitted principal's account as its bearer.
    pub async fn subscription(&self, raw: &[u8], proof: ConnectionProof, admitted: &Principal, now: WallTime) -> Result<Arc<Principal>> {
        admitted.revalidate(rtdb_value::timestamp::Timestamp(now.as_micros())).await?;
        let bearer = match admitted.proved_account() {
            Some(account) => ChainBearer::Account(account),
            None => ChainBearer::KeyOnly,
        };
        self.admit(raw, proof, bearer, now).await
    }
}

#[cfg(test)]
mod tests {

    use crate::AuthConfig;
    use rtdb_trust::trust_roots::TrustRootFreshness;
    use rtdb_budget::memory::MemoryBudget;

    use super::*;

    #[derive(Debug)]
    struct Unreachable;

    #[async_trait::async_trait]
    impl TrustRootLookup for Unreachable {
        async fn roots_for(&self, _: &str, _: rtdb_trust::capability::RootVersions) -> Result<Arc<TrustRootFreshness>> {
            panic!("a chain on an anonymous connection never reads the trust roots")
        }

        fn configured_position(&self, _: &str, _: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
            panic!("an authenticator outside a cell never reads a configured policy position")
        }
    }

    async fn admission() -> ChainAdmission {
        let memory = MemoryBudget::new(1 << 20);
        let authenticator = Authenticator::open(
            AuthConfig::InsecureLocalRoot, memory, rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        ChainAdmission::new(authenticator, Arc::new(Unreachable))
    }

    #[tokio::test]
    async fn a_chain_on_an_anonymous_connection_is_refused_before_the_roots_are_read() {
        let refused = admission().await
            .admit_login(b"chain", ConnectionProof::Anonymous, MethodOutcome::NoRule, WallTime::from_micros(0))
            .await;
        assert!(refused.is_err());
    }
}
