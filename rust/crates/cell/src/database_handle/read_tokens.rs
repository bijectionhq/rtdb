use std::sync::Arc;

use rtdb_keys::{claims::{Claim, ClaimEvidence}, tokens::TokenKeyRing};
use rtdb_unit_store::crypt::tokens::{self, TokenIssuer};
use rtdb_value::{coord::{Cut as Basis, PageToken}, error::Result, labels::LabelScope, timestamp::Timestamp};
use uuid::Uuid;

/// A database's paging and claim evidence, bound to its [`TokenKeyRing`] port.
#[derive(Clone)]
pub struct ReadTokens {
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
}

impl ReadTokens {
    pub fn new(database_id: Uuid, keys: Arc<dyn TokenKeyRing>) -> Self {
        Self { database_id, keys }
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        tokens::seal_claim(self.database_id, Arc::clone(&self.keys), evidence).await
    }

    pub async fn open_claim(&self, claim: &Claim) -> Result<ClaimEvidence> {
        tokens::open_claim(self.database_id, self.keys.as_ref(), claim).await
    }

    pub async fn seal_scoped_claim(&self, basis: Basis, scope: &LabelScope) -> Result<Claim> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?.seal_scoped_claim(basis, scope).await
    }

    pub async fn issuer(&self) -> Result<ReadTokenIssuer> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await.map(ReadTokenIssuer)
    }

    pub async fn resume_page_in(
        &self, token: &[u8], scope: Option<&LabelScope>, now: Timestamp,
    ) -> Result<(PageToken, ReadTokenIssuer)> {
        tokens::resume_page_in(self.database_id, Arc::clone(&self.keys), token, scope, now)
            .await
            .map(|(page, issuer)| (page, ReadTokenIssuer(issuer)))
    }
}

/// Issues read tokens with the key that opened this page or started this read.
pub struct ReadTokenIssuer(TokenIssuer);

impl ReadTokenIssuer {
    pub async fn check_readable(&self) -> Result<()> {
        self.0.check_readable().await
    }

    pub async fn seal_page_in(
        &self, page: &PageToken, scope: Option<&LabelScope>, expires_at: Timestamp,
    ) -> Result<Vec<u8>> {
        self.0.seal_page_in(page, scope, expires_at).await
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        self.0.seal_claim(evidence).await
    }
}
