use rtdb_unit_store::crypt::tokens::{TokenAuthority, TokenIssuer};
use {
    rtdb_value::{error::Result, timestamp::Timestamp, position::WireBasis as Basis},
    rtdb_keys::{read_tokens::{CustodyReadProof, PageToken}, claims::{Claim, ClaimEvidence}},
    rtdb_budget::kernel::LabelScope,
};

/// A database's paging and custody evidence, bound to its token authority.
#[derive(Clone)]
pub struct ReadTokens(TokenAuthority);

impl From<TokenAuthority> for ReadTokens {
    fn from(authority: TokenAuthority) -> Self {
        Self(authority)
    }
}

impl ReadTokens {
    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        self.0.seal_claim(evidence).await
    }

    pub async fn open_claim(&self, claim: &Claim) -> Result<ClaimEvidence> {
        self.0.open_claim(claim).await
    }

    pub async fn seal_scoped_claim(&self, basis: Basis, scope: &LabelScope) -> Result<Claim> {
        self.0.issuer().await?.seal_scoped_claim(basis, scope).await
    }

    pub fn custody_keys(&self) -> super::custody_reads::CustodyReadKeys {
        self.0.custody_vault().into()
    }

    pub async fn issuer(&self) -> Result<ReadTokenIssuer> {
        self.0.issuer().await.map(ReadTokenIssuer)
    }

    pub async fn resume_page_in(
        &self, token: &[u8], scope: Option<&LabelScope>, now: Timestamp,
    ) -> Result<(PageToken, ReadTokenIssuer)> {
        self.0.resume_page_in(token, scope, now).await.map(|(page, issuer)| (page, ReadTokenIssuer(issuer)))
    }

    pub async fn open_custody_read(
        &self, token: &[u8], owner: [u8; 32], session: [u8; 32],
    ) -> Result<CustodyReadProof> {
        self.0.open_custody_read(token, owner, session).await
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

    pub async fn seal_workload_claim(&self, evidence: &ClaimEvidence, binding: [u8; 32]) -> Result<Claim> {
        self.0.seal_workload_claim(evidence, binding).await
    }

    pub async fn seal_custody_read(
        &self, proof: &CustodyReadProof, owner: [u8; 32], session: [u8; 32],
    ) -> Result<Vec<u8>> {
        self.0.seal_custody_read(proof, owner, session).await
    }
}
