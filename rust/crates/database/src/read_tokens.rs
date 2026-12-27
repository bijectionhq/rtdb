use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::{Filter, WitnessSelection};
use std::sync::Arc;

use {
    rtdb_domain::claim::evidence::{Claim, ClaimEvidence}, rtdb_keys::tokens::TokenKeyRing,
    rtdb_index::guard_token::GuardToken,
    rtdb_index::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, DerivedReadToken, SectionCursorToken, TokenPayload},
};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_tx::transact::AnswerHolds as _;
use rtdb_typed::{query::SectionCursor, recorded_answer::{AnswerErasure, AnswerObservation, RecordedAnswer}};
use rtdb_token_issuer::{self as tokens, TokenIssuer};
use rtdb_unit_store::ephemeral::EphemeralCustody;
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use {rtdb_value::{coord::{Cut as Basis, PageToken, Version}, error::Result, timestamp::Timestamp}, rtdb_domain::scope::{ScopeGrant, ScopeFilter}};
use uuid::Uuid;
use rtdb_typed::place_census::{Cursor as PlaceCensusCursor, PageToken as PlaceCensusPageToken};

mod custody;
use custody::AnswerCustody;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_tokens_step;

/// A database's paging and claim evidence, bound to its [`TokenKeyRing`] port.
#[derive(Clone)]
pub struct ReadTokens {
    entropy: Arc<dyn logkeeper_effects::Entropy>,
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
    answers: AnswerCustody,
}

struct FamilySubjectCursor;

pub const MAX_FAMILY_SUBJECT_CURSOR_BYTES: usize = FamilySubjectCursor::MAX_SEALED_BYTES;

impl TokenPayload for FamilySubjectCursor {
    const PURPOSE: &'static str = "rtdb.read/family-subjects/v2";
    const MAX_BYTES: usize = 1 << 20;

    fn invalid() -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Invalid family subject cursor")
    }
}

struct PendingDuesToken;

pub const PENDING_DUES_TOKEN_OVERHEAD: usize =
    read_tokens_step::sealing_overhead(PendingDuesToken::MAX_SEALED_BYTES, PendingDuesToken::MAX_BYTES);

impl TokenPayload for PendingDuesToken {
    const PURPOSE: &'static str = "rtdb.read/pending-row-dues/v1";
    const MAX_BYTES: usize = read_tokens_step::dues_handle_bytes(
        rtdb_history::row_deadline::MAX_ROW_DEADLINE_KEY_BYTES, rtdb_typed::model::MAX_NAME_BYTES,
    );

    fn invalid() -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Invalid pending row dues handle")
    }
}

impl ReadTokens {
    fn is_own(&self, database: [u8; 16]) -> bool {
        read_tokens_step::is_own(u128::from_be_bytes(database), self.database_id.as_u128())
    }

    pub async fn open_pending_dues(&self, token: &[u8]) -> Result<Vec<u8>> {
        let payload = tokens::open_read_token::<PendingDuesToken>(self.database_id, self.keys.as_ref(), token).await?;
        Ok(payload.to_vec())
    }

    pub async fn seal_family_subject_cursor(&self, payload: &[u8]) -> Result<Vec<u8>> {
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<FamilySubjectCursor>(payload)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub async fn open_family_subject_cursor(&self, token: &[u8]) -> Result<Vec<u8>> {
        let payload = tokens::open_read_token::<FamilySubjectCursor>(self.database_id, self.keys.as_ref(), token).await?;
        Ok(payload.to_vec())
    }

    /// A database's read tokens over its witnesses' ephemeral custody and the store's entropy. A read holds no durable
    /// write: the witnesses it seals are held without a barrier, and nothing here can name a barrier-synced write. `names` is
    /// the object-name key of the database's lineage.
    pub fn new(
        database_id: Uuid, keys: Arc<dyn TokenKeyRing>, answers: EphemeralCustody,
        entropy: Arc<dyn logkeeper_effects::Entropy>, names: rtdb_keys::lineage::ObjectNameKey,
    ) -> Self {
        Self {
            database_id, keys, entropy,
            answers: AnswerCustody { home: HeldAnswers::new(answers, database_id, names) },
        }
    }

    pub(crate) fn with_writer(self, writer: &Arc<rtdb_writer::WriterHandle>) -> Self {
        writer.bind_answer_holds(Arc::new(self.answers.clone()));
        self
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        tokens::seal_claim(self.database_id, Arc::clone(&self.keys), evidence).await
    }

    pub async fn open_claim(&self, claim: &Claim) -> Result<ClaimEvidence> {
        tokens::open_claim(self.database_id, self.keys.as_ref(), claim).await
    }

    /// Seal the finest cover that fits. The entire place scope is the last fallback.
    pub async fn seal_witness(&self, evidence: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> Result<Option<GuardToken>> {
        if !self.is_own(evidence.cut().basis.database_id()) {
            return Err(DerivedReadToken::invalid());
        }
        let Some(payload) = evidence.encode()? else { return Ok(None); };
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_derived_read(&payload)?;
        issuer.check_readable().await?;
        Ok(Some(token))
    }

    pub async fn open_witness(
        &self, token: &[u8], incarnation: u64, scope: &ScopeFilter,
    ) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let witness = tokens::open_derived_witness(self.database_id, self.keys.as_ref(), token).await?;
        witness.check_context(*self.database_id.as_bytes(), incarnation, scope)?;
        Ok(witness)
    }

    pub async fn open_held_answer_witness(
        &self, token: &[u8], recipe: Option<&[u8]>, head: &crate::serving::AdapterWitnessHead, scope: &ScopeFilter,
        charge: &mut rtdb_budget::memory::MemoryReservation,
    ) -> Result<(WitnessEvidence<WitnessSelection, SummaryWitness>, Option<Filter>)> {
        let address = tokens::open_read_token::<AnswerReadToken>(self.database_id, self.keys.as_ref(), GuardToken::open(token)?).await?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let body = self.answers.redeem(handle).await?;
        charge.extend(body.len().saturating_mul(4))?;
        let check_erasure = |erasure: &AnswerErasure, at: Version| head.check_answer_erasure(erasure, at);
        let recipe = match recipe {
            Some(recipe) => Some(tokens::open_read_token::<AnswerRecipeToken>(self.database_id, self.keys.as_ref(), recipe).await?),
            None => None,
        };
        if let Some(recipe) = &recipe {
            charge.extend(recipe.len().saturating_mul(4))?;
        }
        let (witness, filter) = RecordedAnswer::open_live_witness(
            handle, &body, recipe.as_ref().map(|recipe| recipe.as_slice()), check_erasure,
        )?;
        witness.check_context(*self.database_id.as_bytes(), head.incarnation(), scope)?;
        Ok((witness, filter))
    }

    pub(crate) async fn open_count_answer(
        &self, request: &rtdb_typed::count_contributors::Request, budget: &mut impl rtdb_budget::admission::Admission,
    ) -> Result<RecordedAnswer> {
        let address = tokens::open_read_token::<AnswerReadToken>(self.database_id, self.keys.as_ref(), GuardToken::open(&request.handle)?).await?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = tokens::open_read_token::<AnswerRecipeToken>(self.database_id, self.keys.as_ref(), &request.answer_recipe).await?;
        let retained = self.answers.redeem(handle).await?;
        budget.charge(retained.len().saturating_mul(4) as u64)?;
        RecordedAnswer::open_recorded(handle, &retained, &recipe)
    }

    pub(crate) async fn admit_answers(&self) -> Result<rtdb_reclaim_ledger::held_answers::WitnessAdmission> {
        self.answers.home.admit().await
    }

    pub(crate) async fn reserve_answers(
        &self, admission: rtdb_reclaim_ledger::held_answers::WitnessAdmission, handles: std::collections::BTreeSet<AnswerHandle>,
    ) -> Result<rtdb_reclaim_ledger::held_answers::WitnessBatch> {
        self.answers.home.reserve(admission, handles).await
    }

    pub(crate) async fn confirm_answers(&self, batch: &rtdb_reclaim_ledger::held_answers::WitnessBatch) -> Result<()> {
        self.answers.home.confirm(batch).await
    }

    pub(crate) async fn seal_answer(
        &self, admission: &mut rtdb_reclaim_ledger::held_answers::WitnessBatch, evidence: &RecordedAnswer,
    ) -> Result<AnswerObservation> {
        if !self.is_own(evidence.witness().cut().basis.database_id()) {
            return Err(AnswerReadToken::invalid());
        }
        let (handle, body, recipe) = evidence.record_parts()?;
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let recipe = issuer.seal_read_token::<AnswerRecipeToken>(&recipe)?;
        self.answers.home.hold(admission, handle, body).await?;
        let sealed = GuardToken::sealed(issuer.seal_read_token::<AnswerReadToken>(&handle.to_bytes())?).encode();
        issuer.check_readable().await?;
        Ok(AnswerObservation { sealed, recipe })
    }

    pub async fn seal_section_cursor(&self, cursor: &SectionCursor) -> Result<Vec<u8>> {
        if !self.is_own(cursor.cut.database_id()) { return Err(SectionCursorToken::invalid()); }
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<SectionCursorToken>(&cursor.encode()?)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub(crate) async fn seal_place_census_cursor(&self, cursor: &PlaceCensusCursor) -> Result<Vec<u8>> {
        if !self.is_own(cursor.cut.basis.database_id()) { return Err(PlaceCensusPageToken::invalid()); }
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<PlaceCensusPageToken>(&cursor.encode())?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub(crate) async fn open_place_census_cursor(&self, token: &[u8]) -> Result<PlaceCensusCursor> {
        let payload = tokens::open_read_token::<PlaceCensusPageToken>(self.database_id, self.keys.as_ref(), token).await?;
        PlaceCensusCursor::decode(&payload)
    }

    pub async fn open_section_cursor(&self, cut: Basis, token: &[u8]) -> Result<SectionCursor> {
        let payload = tokens::open_read_token::<SectionCursorToken>(self.database_id, self.keys.as_ref(), token).await?;
        SectionCursor::decode_at(cut, &payload)
    }

    pub async fn seal_scoped_claim(&self, basis: Basis, valid_at: Timestamp, scope: &ScopeGrant) -> Result<Claim> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?.seal_scoped_claim(basis, valid_at, scope, self.entropy.as_ref()).await
    }

    pub async fn issuer(&self) -> Result<ReadTokenIssuer> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await.map(ReadTokenIssuer)
    }

    pub async fn resume_page_in(
        &self, token: &[u8], scope: Option<&ScopeGrant>, now: Timestamp,
    ) -> Result<(PageToken, ReadTokenIssuer)> {
        tokens::resume_page_in(self.database_id, Arc::clone(&self.keys), token, scope, now)
            .await
            .map(|(page, issuer)| (page, ReadTokenIssuer(issuer)))
    }
}

/// Issues read tokens with the key that opened this page or started this read.
pub struct ReadTokenIssuer(TokenIssuer);

impl ReadTokenIssuer {
    pub fn seal_pending_dues(&self, payload: &[u8]) -> Result<Vec<u8>> {
        self.0.seal_read_token::<PendingDuesToken>(payload)
    }

    pub async fn check_readable(&self) -> Result<()> {
        self.0.check_readable().await
    }

    pub async fn seal_page_in(
        &self, page: &PageToken, scope: Option<&ScopeGrant>, expires_at: Timestamp,
    ) -> Result<Vec<u8>> {
        self.0.seal_page_in(page, scope, expires_at).await
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        self.0.seal_claim(evidence).await
    }
}
