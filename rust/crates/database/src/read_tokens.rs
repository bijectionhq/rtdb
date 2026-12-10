use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use std::sync::Arc;

use {
    rtdb_keys::{claims::{Claim, ClaimEvidence}, tokens::TokenKeyRing},
    rtdb_index::read_token::{AnswerReadToken, DerivedReadToken, SectionCursorToken, TokenPayload},
};
use rtdb_index::witness::WitnessEvidence;
use rtdb_typed::{query::SectionCursor, recorded_answer::RecordedAnswer};
use rtdb_unit_store::crypt::tokens::{self, TokenIssuer};
use rtdb_value::{coord::{Cut as Basis, PageToken}, error::Result, labels::{LabelScope, ReaderScope}, timestamp::Timestamp};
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

    /// Seal the finest cover that fits. The entire place scope is the last fallback.
    pub async fn seal_witness(&self, evidence: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> Result<Option<Vec<u8>>> {
        if evidence.cut().basis.database_id() != *self.database_id.as_bytes() {
            return Err(DerivedReadToken::invalid());
        }
        let Some(payload) = evidence.encode()? else { return Ok(None); };
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_derived_read(&payload)?;
        issuer.check_readable().await?;
        Ok(Some(token))
    }

    pub async fn open_witness(
        &self, token: &[u8], incarnation: u64, scope: &ReaderScope,
    ) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let payload = tokens::open_derived_read(self.database_id, self.keys.as_ref(), token).await?;
        let witness = WitnessEvidence::decode(&payload)?;
        witness.check_context(*self.database_id.as_bytes(), incarnation, scope)?;
        Ok(witness)
    }

    pub async fn seal_answer(&self, evidence: &RecordedAnswer) -> Result<Option<Vec<u8>>> {
        if evidence.witness().cut().basis.database_id() != *self.database_id.as_bytes() {
            return Err(AnswerReadToken::invalid());
        }
        let Some(payload) = evidence.encode()? else { return Ok(None); };
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<AnswerReadToken>(&payload)?;
        issuer.check_readable().await?;
        Ok(Some(token))
    }

    pub async fn seal_section_cursor(&self, cursor: &SectionCursor) -> Result<Vec<u8>> {
        if cursor.cut.database_id() != *self.database_id.as_bytes() { return Err(SectionCursorToken::invalid()); }
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<SectionCursorToken>(&cursor.encode()?)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub async fn open_section_cursor(&self, cut: Basis, token: &[u8]) -> Result<SectionCursor> {
        let payload = tokens::open_read_token::<SectionCursorToken>(self.database_id, self.keys.as_ref(), token).await?;
        let cursor = SectionCursor::decode(&payload)?;
        if cursor.cut != cut { return Err(SectionCursorToken::invalid()); }
        Ok(cursor)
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
