use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::{Filter, Predicate, WitnessSelection};
use std::sync::Arc;

use {
    rtdb_keys::{claims::{Claim, ClaimEvidence}, tokens::TokenKeyRing},
    rtdb_index::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, DerivedReadToken, SectionCursorToken, TokenPayload},
};
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_tx::transact::AnswerHolds as _;
use rtdb_typed::{query::SectionCursor, recorded_answer::{AnswerErasure, AnswerObservation, RecordedAnswer}};
use rtdb_typed::{reservation::{AfterConflict, DecidingConflict, Footprint, MAX_FOOTPRINT_BYTES}, submit::Guard};
use rtdb_unit_store::{crypt::tokens, crypt::tokens::TokenIssuer, ephemeral::EphemeralCustody};
use rtdb_reclaim_ledger::held_answers::HeldAnswers;
use rtdb_value::{coord::{Cut as Basis, PageToken, Version}, error::Result, labels::{LabelScope, ReaderScope}, timestamp::Timestamp};
use uuid::Uuid;
use rtdb_typed::place_census::{Cursor as PlaceCensusCursor, PageToken as PlaceCensusPageToken};

mod custody;
use custody::AnswerCustody;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_tokens_step;

/// A database's paging and claim evidence, bound to its [`TokenKeyRing`] port.
#[derive(Clone)]
pub struct ReadTokens {
    entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
    answers: AnswerCustody,
}

struct ReservationConflictToken;

struct FamilySubjectCursor;

pub const MAX_FAMILY_SUBJECT_CURSOR_BYTES: usize = FamilySubjectCursor::MAX_SEALED_BYTES;

impl TokenPayload for FamilySubjectCursor {
    const PURPOSE: &'static str = "rtdb.read/family-subjects/v2";
    const MAX_BYTES: usize = 1 << 20;

    fn invalid() -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Invalid family subject cursor")
    }
}

struct OwnerCounterCursor;

pub const MAX_OWNER_COUNTER_CURSOR_BYTES: usize = OwnerCounterCursor::MAX_SEALED_BYTES;

impl TokenPayload for OwnerCounterCursor {
    const PURPOSE: &'static str = "rtdb.read/owner-counter-cursor/v2";
    const MAX_BYTES: usize = read_tokens_step::counter_cursor_bytes(rtdb_typed::model::MAX_KEY_BYTES);

    fn invalid() -> rtdb_value::error::Anomaly {
        rtdb_value::error::Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "Invalid owner counter cursor")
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

impl TokenPayload for ReservationConflictToken {
    const PURPOSE: &'static str = "rtdb.reservation/conflict/v1";
    const MAX_BYTES: usize = MAX_FOOTPRINT_BYTES as usize + DecidingConflict::HEADER_BYTES;

    fn invalid() -> rtdb_value::error::Anomaly {
        rtdb_tx::transact::reservation_refused(rtdb_typed::reservation::Refusal::InvalidFootprint)
    }
}

/// The footprint of a guard over a predicate. One that asks for a membership has none that a predicate states.
fn predicate_footprint(predicate: &Predicate) -> Result<Footprint> {
    let resolved = predicate.literal_union();
    let predicate = resolved.as_ref().unwrap_or(predicate);
    if predicate.has_membership() { return Err(ReservationConflictToken::invalid()); }
    Ok(Footprint::Predicate(predicate.clone()))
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

    pub async fn seal_owner_counter_cursor(&self, payload: &[u8]) -> Result<Vec<u8>> {
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<OwnerCounterCursor>(payload)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    pub async fn open_owner_counter_cursor(&self, token: &[u8]) -> Result<Vec<u8>> {
        let payload = tokens::open_read_token::<OwnerCounterCursor>(self.database_id, self.keys.as_ref(), token).await?;
        Ok(payload.to_vec())
    }

    /// A database's read tokens over its witnesses' ephemeral custody and the store's entropy. A read holds no durable
    /// write: the witnesses it seals are held without a barrier, and nothing here can name a barrier-synced write. `names` is
    /// the object-name key of the database's lineage.
    pub fn new(
        database_id: Uuid, keys: Arc<dyn TokenKeyRing>, answers: EphemeralCustody,
        entropy: Arc<dyn logkeeper_contract::effects::Entropy>, names: rtdb_keys::lineage::ObjectNameKey,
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
    pub async fn seal_witness(&self, evidence: &WitnessEvidence<WitnessSelection, SummaryWitness>) -> Result<Option<Vec<u8>>> {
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
        &self, token: &[u8], incarnation: u64, scope: &ReaderScope,
    ) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let witness = tokens::open_derived_witness(self.database_id, self.keys.as_ref(), token).await?;
        witness.check_context(*self.database_id.as_bytes(), incarnation, scope)?;
        Ok(witness)
    }

    pub async fn open_held_answer_witness(
        &self, token: &[u8], recipe: Option<&[u8]>, head: &crate::serving::AdapterWitnessHead, scope: &ReaderScope,
        charge: &mut rtdb_budget::memory::MemoryReservation,
    ) -> Result<(WitnessEvidence<WitnessSelection, SummaryWitness>, Option<Filter>)> {
        let address = tokens::open_read_token::<AnswerReadToken>(self.database_id, self.keys.as_ref(), token).await?;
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
        &self, request: &rtdb_typed::count_contributors::Request, budget: &mut impl rtdb_typed::read::Admission,
    ) -> Result<RecordedAnswer> {
        let address = tokens::open_read_token::<AnswerReadToken>(self.database_id, self.keys.as_ref(), &request.handle).await?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = tokens::open_read_token::<AnswerRecipeToken>(self.database_id, self.keys.as_ref(), &request.answer_recipe).await?;
        let retained = self.answers.redeem(handle).await?;
        budget.charge(retained.len().saturating_mul(4) as u64)?;
        RecordedAnswer::open_recorded(handle, &retained, &recipe)
    }

    pub(crate) async fn admit_answers(&self) -> Result<rtdb_unit_store::ephemeral::WitnessAdmission> {
        self.answers.home.admit().await
    }

    pub(crate) async fn reserve_answers(
        &self, admission: rtdb_unit_store::ephemeral::WitnessAdmission, handles: std::collections::BTreeSet<AnswerHandle>,
    ) -> Result<rtdb_unit_store::ephemeral::WitnessBatch> {
        self.answers.home.reserve(admission, handles).await
    }

    pub(crate) async fn confirm_answers(&self, batch: &rtdb_unit_store::ephemeral::WitnessBatch) -> Result<()> {
        self.answers.home.confirm(batch).await
    }

    pub(crate) async fn seal_answer(
        &self, admission: &mut rtdb_unit_store::ephemeral::WitnessBatch, evidence: &RecordedAnswer,
    ) -> Result<AnswerObservation> {
        if !self.is_own(evidence.witness().cut().basis.database_id()) {
            return Err(AnswerReadToken::invalid());
        }
        let (handle, body, recipe) = evidence.record_parts()?;
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let recipe = issuer.seal_read_token::<AnswerRecipeToken>(&recipe)?;
        self.answers.home.hold(admission, handle, body).await?;
        let sealed = issuer.seal_read_token::<AnswerReadToken>(&handle.to_bytes())?;
        issuer.check_readable().await?;
        Ok(AnswerObservation { sealed, recipe })
    }

    /// Seals the footprint of a failed guard under the same reader authority that submitted it.
    pub async fn seal_reservation_conflict(
        &self, evidence: DecidingConflict, guard: &Guard, scope: &ReaderScope,
        check_erasure: impl FnOnce(&AnswerErasure, Version) -> Result<()>,
    ) -> Result<Vec<u8>> {
        if evidence.database != *self.database_id.as_bytes() || evidence.scope != scope.read_fingerprint() {
            return Err(ReservationConflictToken::invalid());
        }
        let footprint = match guard {
            Guard::Global { .. } => return Err(ReservationConflictToken::invalid()),
            Guard::Absent { predicate } | Guard::Unchanged { predicate, .. } => predicate_footprint(predicate)?,
            Guard::Witnessed { sealed } => {
                let witness = self.open_witness(sealed, evidence.incarnation, scope).await?;
                Footprint::Signed { predicate: witness.selection().predicate(), dependency: witness.footprint().clone() }
            }
            Guard::Answer { sealed, recipe } => {
                let answer = rtdb_tx::transact::open_adapter_answer(self.database_id, self.keys.as_ref(), &self.answers, sealed, recipe).await?;
                let witness = answer.witness();
                witness.check_context(evidence.database, evidence.incarnation, scope)?;
                check_erasure(answer.erasure(), witness.cut().basis.version())?;
                Footprint::Signed { predicate: answer.query().predicate.clone(), dependency: witness.footprint().clone() }
            }
        };
        let footprint = Footprint::encode_all(&[footprint]).map_err(rtdb_tx::transact::reservation_refused)?;
        let payload = evidence.encode(&footprint).map_err(rtdb_tx::transact::reservation_refused)?;
        let issuer = tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?;
        let token = issuer.seal_read_token::<ReservationConflictToken>(&payload)?;
        issuer.check_readable().await?;
        Ok(token)
    }

    /// Opens a deciding conflict at a retained predecessor in this database's current incarnation.
    /// The caller obtains the range and incarnation from the same admitted head.
    pub async fn open_reservation_conflict(
        &self, token: &[u8], principal: [u8; 32], scope: &ReaderScope, incarnation: u64,
        retained: std::ops::RangeInclusive<u64>,
    ) -> Result<AfterConflict> {
        let payload = tokens::open_read_token::<ReservationConflictToken>(self.database_id, self.keys.as_ref(), token).await?;
        let (evidence, bytes) = DecidingConflict::decode(&payload).map_err(rtdb_tx::transact::reservation_refused)?;
        if evidence.database != *self.database_id.as_bytes() || evidence.principal != principal
            || evidence.scope != scope.read_fingerprint() || evidence.incarnation != incarnation
            || !retained.contains(&evidence.position)
        {
            return Err(ReservationConflictToken::invalid());
        }
        let footprint = Footprint::decode_all(bytes).map_err(rtdb_tx::transact::reservation_refused)?;
        if !read_tokens_step::is_decided(footprint.len()) { return Err(ReservationConflictToken::invalid()); }
        Ok(AfterConflict::admitted(evidence, footprint))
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
        let cursor = SectionCursor::decode(&payload)?;
        if cursor.cut != cut { return Err(SectionCursorToken::invalid()); }
        Ok(cursor)
    }

    pub async fn seal_scoped_claim(&self, basis: Basis, valid_at: Timestamp, scope: &LabelScope) -> Result<Claim> {
        tokens::issuer(self.database_id, Arc::clone(&self.keys)).await?.seal_scoped_claim(basis, valid_at, scope, self.entropy.as_ref()).await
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
    pub fn seal_pending_dues(&self, payload: &[u8]) -> Result<Vec<u8>> {
        self.0.seal_read_token::<PendingDuesToken>(payload)
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::tokens::{SealingTokenKey, TokenKeyMaterial};
    use rtdb_typed::{filter::ValidSelect, model::TableName};

    struct Key;

    fn memory_tokens(id: Uuid) -> ReadTokens {
        let units = rtdb_unit_store::memory::units();
        ReadTokens::new(
            id, Arc::new(Key), units.ephemeral_custody(), Arc::clone(units.keys().entropy()), rtdb_keys::memory::object_name_key(),
        )
    }

    #[async_trait::async_trait]
    impl TokenKeyRing for Key {
        async fn current(&self) -> Result<SealingTokenKey> {
            Ok(SealingTokenKey::newest(TokenKeyMaterial { generation: 1, key: [7; 32].into() }))
        }

        async fn get(&self, generation: u64) -> Result<Option<TokenKeyMaterial>> {
            Ok((generation == 1).then(|| TokenKeyMaterial { generation: 1, key: [7; 32].into() }))
        }

        async fn check_readable(&self, _: u64) -> Result<()> { Ok(()) }
    }

    #[tokio::test]
    async fn a_reservation_conflict_seals_the_deciding_footprint_and_binds_its_authority() {
        let id = Uuid::from_bytes([1; 16]);
        let tokens = memory_tokens(id);
        let scope = ReaderScope::Unrestricted;
        let evidence = DecidingConflict { database: [1; 16], principal: [2; 32], scope: scope.read_fingerprint(),
            incarnation: 3, position: 4, attempt: [5; 32], guard: 0 };
        let predicate = Predicate { table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None };
        let guard = Guard::Absent { predicate: predicate.clone() };
        let sealed = tokens.seal_reservation_conflict(evidence.clone(), &guard, &scope, |_, _| Ok(())).await.unwrap();
        let payload = super::tokens::open_read_token::<ReservationConflictToken>(id, &Key, &sealed).await.unwrap();
        let footprints = Footprint::decode_all(&payload[DecidingConflict::HEADER_BYTES..]).unwrap();
        assert_eq!(footprints.len(), 1);
        assert_eq!(footprints[0].predicate(), &predicate);
        let expected = [evidence.database.as_slice(), evidence.principal.as_slice(), evidence.scope.as_slice()].concat();
        assert!(payload.starts_with(&expected));
        assert!(super::tokens::open_read_token::<ReservationConflictToken>(Uuid::nil(), &Key, &sealed).await.is_err());
        assert!(super::tokens::open_read_token::<AnswerReadToken>(id, &Key, &sealed).await.is_err());
        use rtdb_typed::filter::{Filter, PlaceSetSelector, PlaceSetUnion};
        let literal_union = Guard::Absent { predicate: Predicate {
            places: Default::default(),
            filter: Some(Filter::PlaceSetUnion {
                union: PlaceSetUnion::new([PlaceSetSelector::ExactDestination(b"one".to_vec())]).unwrap(),
                residual: None,
            }),
            ..predicate
        } };
        let literal = tokens.seal_reservation_conflict(evidence.clone(), &literal_union, &scope, |_, _| Ok(())).await.unwrap();
        let literal = super::tokens::open_read_token::<ReservationConflictToken>(id, &Key, &literal).await.unwrap();
        assert_eq!(literal, payload);
        assert!(tokens.seal_reservation_conflict(evidence, &guard, &ReaderScope::PublicOnly, |_, _| Ok(())).await.is_err());
    }

    #[tokio::test]
    async fn a_conflict_opens_only_for_the_original_authority_at_a_retained_predecessor() {
        use rtdb_typed::reservation::ConflictId;

        let tokens = memory_tokens(Uuid::from_bytes([1; 16]));
        let scope = ReaderScope::Unrestricted;
        let evidence = DecidingConflict { database: [1; 16], principal: [2; 32], scope: scope.read_fingerprint(),
            incarnation: 3, position: 4, attempt: [5; 32], guard: 0 };
        let predicate = Predicate { table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None };
        let guard = Guard::Absent { predicate: predicate.clone() };
        let sealed = tokens.seal_reservation_conflict(evidence, &guard, &scope, |_, _| Ok(())).await.unwrap();
        let opened = tokens.open_reservation_conflict(&sealed, [2; 32], &scope, 3, 4..=5).await.unwrap();
        assert_eq!(opened.deciding(), Some(ConflictId { predecessor: 4, attempt: [5; 32] }));
        assert_eq!(opened.footprint().unwrap()[0].predicate(), &predicate);

        assert!(tokens.open_reservation_conflict(&sealed, [6; 32], &scope, 3, 4..=5).await.is_err());
        assert!(tokens.open_reservation_conflict(&sealed, [2; 32], &ReaderScope::PublicOnly, 3, 4..=5).await.is_err());
        assert!(tokens.open_reservation_conflict(&sealed, [2; 32], &scope, 2, 4..=5).await.is_err());
        assert!(tokens.open_reservation_conflict(&sealed, [2; 32], &scope, 3, 5..=6).await.is_err());
        assert!(tokens.open_reservation_conflict(&sealed, [2; 32], &scope, 3, 1..=3).await.is_err());
        let mut tampered = sealed;
        let last = tampered.last_mut().unwrap();
        *last ^= 1;
        assert!(tokens.open_reservation_conflict(&tampered, [2; 32], &scope, 3, 4..=5).await.is_err());
    }
}
