use rtdb_read::summary_witness::SummaryWitness;
use rtdb_read::filter::{Filter, WitnessSelection};
use std::sync::Arc;

use {
    rtdb_domain::claim::evidence::{Claim, ClaimEvidence}, rtdb_keys::tokens::TokenKeyRing,
    rtdb_index::guard_token::GuardToken,
    rtdb_storage_encoding::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, DerivedReadToken, SectionCursorToken, TokenPayload},
};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_tx::transact::open_query_replay;
use rtdb_read::{query::SectionCursor, query_witness::QueryWitness};
use rtdb_query::sections::query_witness::QueryReplay;
use rtdb_token_issuer::{self as tokens, TokenIssuer};
use rtdb_unit_store::ephemeral::EphemeralCustody;
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use {rtdb_storage_encoding::coord::{Cut as Basis, PageToken, Version}, rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::scope::{ScopeFilter}};
use uuid::Uuid;

mod custody;
use custody::AnswerCustody;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_tokens_step;

/// A database's paging and claim evidence, bound to its [`TokenKeyRing`] port.
#[derive(Clone)]
pub struct ReadTokens {
    entropy: Arc<dyn bijection_effects::Entropy>,
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
    answers: AnswerCustody,
}

/// One immutable encoding binds the cut, the address reserved for it and the
/// recipe to seal. Only the replay can supply these parts together.
pub(crate) struct AnswerRecording {
    database: [u8; 16],
    handle: AnswerHandle,
    body: Vec<u8>,
    recipe: Vec<u8>,
}

impl AnswerRecording {
    pub(crate) fn of(evidence: &QueryReplay) -> Result<Self> {
        let database = evidence.witness().cut().basis.database_id();
        let (handle, body, recipe) = evidence.record_parts()?;
        Ok(Self { database, handle, body, recipe })
    }

    pub(crate) fn handle(&self) -> AnswerHandle { self.handle }
    pub(crate) fn body(&self) -> &[u8] { &self.body }
}

impl ReadTokens {
    fn is_own(&self, database: [u8; 16]) -> bool {
        read_tokens_step::is_own(u128::from_be_bytes(database), self.database_id.as_u128())
    }


    /// A database's read tokens over its witnesses' ephemeral custody and the store's entropy. A read holds no durable
    /// write: the witnesses it seals are held without a barrier, and nothing here can name a barrier-synced write. `names` is
    /// the object-name key of the database's lineage.
    pub fn new(
        database_id: Uuid, keys: Arc<dyn TokenKeyRing>, answers: EphemeralCustody,
        entropy: Arc<dyn bijection_effects::Entropy>, names: rtdb_keys::lineage::ObjectNameKey,
    ) -> Self {
        Self {
            database_id, keys, entropy,
            answers: AnswerCustody { home: HeldAnswers::new(answers, database_id, names) },
        }
    }

    #[cfg(feature = "writer")]
    pub fn with_writer(self, writer: &impl rtdb_tx_contract::writer_ports::ReadWriter<Holds = dyn rtdb_tx::transact::AnswerHolds>) -> Self {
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

    pub async fn open_query_witness(
        &self, dependency: &QueryWitness, head: &crate::read_capture::AdapterWitnessHead, scope: &ScopeFilter,
        charge: &mut rtdb_budget::memory::MemoryReservation,
    ) -> Result<(WitnessEvidence<WitnessSelection, SummaryWitness>, Option<Filter>)> {
        let replay = open_query_replay(self.database_id, self.keys.as_ref(), &self.answers, dependency, |body, recipe| {
            charge.extend(body.saturating_mul(4))?;
            charge.extend(recipe.saturating_mul(4))
        }).await?;
        let (witness, filter) = replay.into_live_witness(|erasure, at| head.check_answer_erasure(erasure, at))?;
        witness.check_context(*self.database_id.as_bytes(), head.incarnation(), scope)?;
        Ok((witness, filter))
    }

    pub(crate) async fn open_count_answer(
        &self, request: &rtdb_read::count_contributors::Request, budget: &mut impl rtdb_budget::admission::Admission,
    ) -> Result<QueryReplay> {
        open_query_replay(self.database_id, self.keys.as_ref(), &self.answers, &request.witness, |body, _| {
            budget.charge(body.saturating_mul(4) as u64)
        }).await
    }

    pub async fn admit_answers(&self) -> Result<rtdb_reclaim_ledger::held_answers::WitnessAdmission> {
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
        &self, admission: &mut rtdb_reclaim_ledger::held_answers::WitnessBatch, recording: AnswerRecording,
    ) -> Result<QueryWitness> {
        let AnswerRecording { database, handle, body, recipe } = recording;
        if !self.is_own(database) {
            return Err(AnswerReadToken::invalid());
        }
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let recipe = issuer.seal_read_token::<AnswerRecipeToken>(&recipe)?;
        self.answers.home.hold(admission, handle, body).await?;
        let sealed = GuardToken::sealed(issuer.seal_read_token::<AnswerReadToken>(&handle.to_bytes())?).encode();
        issuer.check_readable().await?;
        Ok(QueryWitness { sealed, recipe })
    }

    pub async fn seal_section_cursor(&self, cursor: &SectionCursor) -> Result<Vec<u8>> {
        if !self.is_own(cursor.cut.database_id()) { return Err(SectionCursorToken::invalid()); }
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<SectionCursorToken>(&cursor.encode()?)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub async fn open_section_cursor(&self, cut: Basis, token: &[u8]) -> Result<SectionCursor> {
        let payload = tokens::open_read_token::<SectionCursorToken>(self.database_id, self.keys.as_ref(), token).await?;
        SectionCursor::decode_at(cut, &payload)
    }

    pub async fn issuer(&self) -> Result<ReadTokenIssuer> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await.map(ReadTokenIssuer)
    }

    pub async fn resume_page_in(
        &self, token: &[u8], now: Timestamp,
    ) -> Result<(PageToken, ReadTokenIssuer)> {
        tokens::resume_page_in(self.database_id, Arc::clone(&self.keys), token, now)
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
        &self, page: &PageToken, expires_at: Timestamp,
    ) -> Result<Vec<u8>> {
        self.0.seal_page_in(page, expires_at).await
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        self.0.seal_claim(evidence).await
    }
}
