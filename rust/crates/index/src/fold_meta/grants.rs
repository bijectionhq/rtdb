//! The destruction grants a holder has issued and not yet seen settled. A grant is anchored here, in the folded state
//! of every root that follows it, before the holder writes it to a key ledger. A checker that installs such a root can
//! therefore tell a real grant from a well-signed forgery without the key of whichever tenure issued it.

use rtdb_format::journal::{GrantAnchor, GrantKey};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::{FoldMeta, FoldMetaEffect};

/// The key a grant condemns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct GrantedKey {
    pub domain: [u8; 32],
    pub generation: u64,
}

impl From<GrantKey> for GrantedKey {
    fn from(key: GrantKey) -> Self { Self { domain: key.domain, generation: key.generation } }
}

impl From<GrantedKey> for GrantKey {
    fn from(key: GrantedKey) -> Self { Self { domain: key.domain, generation: key.generation } }
}

impl From<&GrantAnchor> for FoldMetaEffect {
    fn from(anchor: &GrantAnchor) -> Self {
        match anchor {
            GrantAnchor::Issued { ledger, key, digest } => Self::GrantIssued { ledger: ledger.clone(), key: (*key).into(), digest: *digest },
            GrantAnchor::Settled { digest } => Self::GrantSettled { digest: *digest },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct IssuedGrant {
    ledger: String,
    key: GrantedKey,
}

impl FoldMeta {
    /// Whether the grant whose digest is `digest` was issued and has not been settled.
    pub fn grant_anchored(&self, digest: &[u8; 32]) -> bool { self.grants.contains_key(digest) }

    /// How many issued grants await settlement.
    pub fn anchored_grants(&self) -> usize { self.grants.len() }

    /// Re-issuing a grant is idempotent; a second grant under the same digest for another key faults.
    pub(super) fn issue_grant(&mut self, ledger: String, key: GrantedKey, digest: [u8; 32]) -> Result<()> {
        let issued = IssuedGrant { ledger, key };
        match self.grants.get(&digest) {
            Some(existing) if *existing == issued => Ok(()),
            Some(_) => Err(Anomaly::new(AnomalyCategory::Fault, "rtdb/grant-digest", "Two grants share one digest")),
            None => {
                self.grants.insert(digest, issued);
                Ok(())
            }
        }
    }

    /// A settled grant is gone; settling one again, or one this fold never anchored, changes nothing.
    pub(super) fn settle_grant(&mut self, digest: &[u8; 32]) { self.grants.remove(digest); }
}

#[cfg(test)]
mod tests {
    use rtdb_types::{AnomalyCategory, Result, Timestamp, rtdb_v1::Basis};

    use super::*;
    use crate::{fold_meta::{FoldMetaEffect, FoldMetaLimits}, head::Cut};

    const INCARNATION: [u8; 16] = [8; 16];

    fn issued(digest: u8) -> FoldMetaEffect {
        FoldMetaEffect::GrantIssued {
            ledger: "custody".into(), key: GrantedKey { domain: [digest; 32], generation: 1 }, digest: [digest; 32],
        }
    }

    fn meta() -> FoldMeta {
        FoldMeta::new(INCARNATION).advance(Cut { basis: Basis::new(INCARNATION, 1), system_time: Timestamp(1) }).unwrap()
    }

    #[test]
    fn an_issued_grant_is_anchored_until_it_settles() -> Result<()> {
        let meta = meta().apply(issued(1))?;
        assert!(meta.grant_anchored(&[1; 32]));
        assert!(!meta.grant_anchored(&[2; 32]), "a grant never issued");
        assert!(meta.apply(issued(1))?.grant_anchored(&[1; 32]), "a re-issue");
        let settled = meta.apply(FoldMetaEffect::GrantSettled { digest: [1; 32] })?;
        assert!(!settled.grant_anchored(&[1; 32]));
        assert!(!settled.apply(FoldMetaEffect::GrantSettled { digest: [1; 32] })?.grant_anchored(&[1; 32]), "a second settlement");
        Ok(())
    }

    #[test]
    fn a_full_grant_set_refuses_busy_until_one_settles() -> Result<()> {
        let meta = meta().with_limits(FoldMetaLimits { issued_grants: 1, ..FoldMetaLimits::default() }).apply(issued(1))?;
        let refusal = meta.apply(issued(2)).unwrap_err();
        assert_eq!((refusal.category, refusal.code.as_str()), (AnomalyCategory::Busy, "rtdb/fold-meta-full"));
        assert!(meta.apply(FoldMetaEffect::GrantSettled { digest: [1; 32] })?.apply(issued(2))?.grant_anchored(&[2; 32]));
        Ok(())
    }
}
