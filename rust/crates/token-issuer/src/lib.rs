//! The tokens that a read hands out and takes back: page tokens, claims, exports and recorded answers, sealed under the
//! token keys of a database, and the stored keys that they are sealed under.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::sync::Arc;

use {
    rtdb_index::{guard_token::GuardToken, read_token::{DerivedReadToken, TokenPayload}},
    rtdb_read_token::{TokenSealer, token_place::{lasts, of_reader}},
    rtdb_index_witness::witness::WitnessEvidence,
    rtdb_keys::tokens::{SealingTokenKey, TokenKeyMaterial, TokenKeyRing},
};
use bijection_effects::Entropy;
use {
    rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::coord::{Cut as Basis, PageToken}, rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp},
    rtdb_domain::claim::evidence::{Claim, ClaimBinding, ClaimEvidence, ClaimVerifier, MAX_CLAIM_PAYLOAD_BYTES},
    rtdb_storage_encoding::coord::SpaceId,
};
use rtdb_value::codec::{CanonicalCodec as _, image, read_image};
use uuid::Uuid;
use zeroize::Zeroizing;

use {rtdb_keys::{KeyService, random_key, record_key_failure}, rtdb_keys::names::KeyName as ServiceGeneration};

pub mod errors;
mod stored;
pub mod token_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tokens_step;

const KEY_FORMAT: &[u8] = b"RTDBT\x02";
const WRAPPING_CONTEXT: &[u8] = b"rtdb.v1/token-key/2";
const MAX_WRAPPED_KEY_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub struct TokenKey {
    generation: ServiceGeneration,
    wrapped: Vec<u8>,
}

impl TokenKey {
    /// Creates `generation` in the key service, generates a token key locally
    /// and keeps it only wrapped under that generation.
    pub async fn create(keys: &dyn KeyService, generation: ServiceGeneration) -> Result<Self> {
        keys.create(generation).await?;
        Self::wrapped(keys, generation).await
    }

    /// Generates a token key and keeps it only wrapped under `generation`, which exists.
    pub(crate) async fn wrapped(keys: &dyn KeyService, generation: ServiceGeneration) -> Result<Self> {
        let key = random_key(keys.entropy())?;
        let wrapped = keys
            .wrap(generation, &key, &wrapping_context(generation))
            .await?;
        if !tokens_step::wrapped_fits(wrapped.len(), MAX_WRAPPED_KEY_BYTES) {
            return Err(invalid_metadata());
        }
        Ok(Self {
            generation,
            wrapped,
        })
    }

    pub fn generation(&self) -> ServiceGeneration {
        self.generation
    }

    pub fn encode(&self) -> Vec<u8> {
        tokens_step::enveloped(KEY_FORMAT, &stored_generation(self.generation), &self.wrapped)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = tokens_step::behind(KEY_FORMAT, bytes).ok_or_else(invalid_metadata)?;
        let (stored::Generation { space, number }, wrapped) =
            stored::Generation::restore(bytes).map_err(|_| invalid_metadata())?;
        if !tokens_step::wrapped_fits(wrapped.len(), MAX_WRAPPED_KEY_BYTES) {
            return Err(invalid_metadata());
        }
        let generation = ServiceGeneration::token(SpaceId(space), number);
        Ok(Self {
            generation,
            wrapped: wrapped.to_vec(),
        })
    }
}

fn stored_generation(generation: ServiceGeneration) -> Vec<u8> {
    image(&stored::Generation { space: generation.space.0, number: generation.generation })
}

fn wrapping_context(generation: ServiceGeneration) -> Vec<u8> {
    tokens_step::joined(WRAPPING_CONTEXT, &stored_generation(generation))
}

/// Backing store of wrapped per-generation token key metadata.
#[async_trait::async_trait]
pub trait WrappedTokenKeys: Send + Sync {
    async fn current(&self) -> Result<TokenKey>;
    async fn get(&self, number: u64) -> Result<Option<TokenKey>>;
}

/// Passive `TokenKeyRing` implementation backed by a [`KeyService`] and wrapped [`TokenKey`] metadata.
#[derive(Clone)]
pub struct StoredTokenKeyRing {
    domain: SpaceId,
    service: Arc<dyn KeyService>,
    keys: Arc<dyn WrappedTokenKeys>,
}

impl StoredTokenKeyRing {
    /// Token keys are generations of `service` in `domain`; `keys` lists their wrapped metadata.
    pub fn new(
        service: Arc<dyn KeyService>,
        domain: SpaceId,
        keys: Arc<dyn WrappedTokenKeys>,
    ) -> Self {
        Self { domain, service, keys }
    }

    async fn unwrap_material(&self, key: &TokenKey) -> Result<TokenKeyMaterial> {
        if key.generation.space != self.domain {
            return Err(invalid_metadata());
        }
        let key_bytes = self
            .service
            .unwrap(
                key.generation,
                &key.wrapped,
                &wrapping_context(key.generation),
            )
            .await
            .map_err(record_key_failure)?;
        Ok(TokenKeyMaterial {
            generation: key.generation.generation,
            key: key_bytes,
        })
    }
}

#[async_trait::async_trait]
impl TokenKeyRing for StoredTokenKeyRing {
    async fn current(&self) -> Result<SealingTokenKey> {
        let key = self.keys.current().await?;
        self.unwrap_material(&key).await.map(SealingTokenKey::newest)
    }

    async fn get(&self, number: u64) -> Result<Option<TokenKeyMaterial>> {
        let Some(key) = self.keys.get(number).await? else {
            return Ok(None);
        };
        let generation = ServiceGeneration::token(self.domain, number);
        if key.generation != generation {
            return Err(invalid_metadata());
        }
        self.unwrap_material(&key).await.map(Some)
    }

    async fn check_readable(&self, generation: u64) -> Result<()> {
        let generation = ServiceGeneration::token(self.domain, generation);
        if self.service.state(generation).await? == rtdb_keys::GenerationState::Destroyed {
            return Err(Anomaly::from(rtdb_blob::error::Error::ErasedUnderView));
        }
        Ok(())
    }
}

pub struct TokenIssuer {
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
    key: SealingTokenKey,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExportTicket {
    pub pin: Uuid,
    pub basis: Basis,
    pub manifest_sha256: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeploymentErasureEvidence {
    pub catalog_basis: Basis,
    pub deployment: Uuid,
    pub name_sha256: [u8; 32],
    pub terminal: u64,
    pub generation: u64,
    pub unreadable_by: Timestamp,
}

const EXPORT_BYTES: usize = tokens_step::export_width(Basis::WIDTH);
const ERASURE_EVIDENCE_BYTES: usize = tokens_step::erasure_width(Basis::WIDTH);
const SCOPED_CLAIM_DOMAIN: &[u8; 8] = b"scoped\0\x01";

macro_rules! token_payload {
    ($payload:ty, $purpose:literal, $width:expr, $invalid:expr) => {
        impl TokenPayload for $payload {
            const PURPOSE: &'static str = $purpose;
            const MAX_BYTES: usize = $width;

            fn invalid() -> Anomaly {
                $invalid
            }
        }
    };
}

struct QueryPage;

/// What the bytes of a [`Claim`] are sealed as.
struct QueryClaim;

token_payload!(ExportTicket, "rtdb.read/export", EXPORT_BYTES,
    Anomaly::from_code(crate::errors::INVALID_EXPORT, "Invalid checkpoint export ticket"));
token_payload!(QueryClaim, "rtdb.read/claim", MAX_CLAIM_PAYLOAD_BYTES,
    Anomaly::from_code(crate::errors::INVALID_CLAIM, "Invalid query claim"));
token_payload!(QueryPage, "rtdb.read/page", tokens_step::page_width(Basis::WIDTH),
    Anomaly::from_code(crate::errors::CURSOR_EXPIRED, "Resume from a fresh query"));
token_payload!(DeploymentErasureEvidence, "rtdb.erasure/deployment", ERASURE_EVIDENCE_BYTES,
    Anomaly::from_code(crate::errors::INVALID_DEPLOYMENT_ERASURE, "Invalid deployment erasure evidence"));

pub async fn issuer(database_id: Uuid, keys: Arc<dyn TokenKeyRing>) -> Result<TokenIssuer> {
    let key = keys.current().await?;
    Ok(TokenIssuer { database_id, keys, key })
}

pub async fn seal_claim(database_id: Uuid, keys: Arc<dyn TokenKeyRing>, evidence: &ClaimEvidence) -> Result<Claim> {
    issuer(database_id, keys).await?.seal_claim(evidence).await
}

pub async fn open_claim(database_id: Uuid, keys: &dyn TokenKeyRing, claim: &Claim) -> Result<ClaimEvidence> {
    let (bytes, _) = open_token::<QueryClaim>(database_id, keys, claim.as_bytes()).await?;
    let evidence: ClaimEvidence =
        serde_json::from_slice(&bytes).map_err(|_| QueryClaim::invalid())?;
    if !of_reader(&evidence.basis.database_id(), database_id.as_bytes()) {
        return Err(QueryClaim::invalid());
    }
    Ok(evidence)
}

/// Opens the exact same derived evidence for read registration and an ordered guard.
pub async fn open_derived_witness<S, A>(database: Uuid, keys: &dyn TokenKeyRing, token: &[u8]) -> Result<WitnessEvidence<S, A>>
where
    S: Clone + serde::Serialize + serde::de::DeserializeOwned,
    A: Clone + serde::Serialize + serde::de::DeserializeOwned,
{
    let payload = open_read_token::<DerivedReadToken>(database, keys, GuardToken::open(token)?).await?;
    WitnessEvidence::decode(&payload)
}

pub async fn open_read_token<P: TokenPayload>(database: Uuid, keys: &dyn TokenKeyRing, token: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    let active = |error: Anomaly| {
        if matches!(error.kind, Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::Database | NotFoundKind::KeyExpired)) {
            P::invalid()
        } else {
            error
        }
    };
    let (payload, material) = open_token::<P>(database, keys, token).await.map_err(active)?;
    keys.check_readable(material.generation).await.map_err(active)?;
    Ok(payload)
}

pub async fn verify_claims_in<'a>(
    database_id: Uuid,
    keys: &dyn TokenKeyRing,
    claims: impl IntoIterator<Item = &'a Claim>,
    scope: Option<&ScopeGrant>,
) -> VerifiedClaims {
    let mut verified = Vec::new();
    for claim in claims {
        if !verified.iter().any(|(known, _)| known == claim) {
            let evidence = match scope {
                Some(scope) => open_scoped_claim(database_id, keys, claim, scope).await,
                None => open_claim(database_id, keys, claim).await,
            };
            verified.push((claim.clone(), evidence));
        }
    }
    VerifiedClaims(verified)
}

pub(crate) async fn open_scoped_claim(
    database_id: Uuid,
    keys: &dyn TokenKeyRing,
    claim: &Claim,
    scope: &ScopeGrant,
) -> Result<ClaimEvidence> {
    let (payload, _) = open_token::<QueryClaim>(database_id, keys, claim.as_bytes()).await?;
    let payload = tokens_step::behind(SCOPED_CLAIM_DOMAIN, &payload).ok_or_else(|| QueryClaim::invalid())?;
    let stored::ScopedClaim { basis, valid_at, namespace, nonce: _ } = read_image(payload).map_err(|_| QueryClaim::invalid())?;
    let basis = Basis::from_bytes(&basis).map_err(|_| QueryClaim::invalid())?;
    if !of_reader(&basis.database_id(), database_id.as_bytes())
        || !of_reader(&namespace, &scope.main_read_database_id(*database_id.as_bytes()))
    { return Err(QueryClaim::invalid()); }
    Ok(ClaimEvidence {
        basis, footprint: Default::default(), binding: ClaimBinding::Unbound, live_at: None,
        valid_at: Some(Timestamp(valid_at)),
    })
}

#[cfg(test)]
async fn seal_page(database_id: Uuid, keys: Arc<dyn TokenKeyRing>, page: &PageToken, expires_at: Timestamp) -> Result<Vec<u8>> {
    issuer(database_id, keys).await?.seal_page(page, expires_at).await
}

pub async fn open_page(database_id: Uuid, keys: Arc<dyn TokenKeyRing>, token: &[u8], now: Timestamp) -> Result<PageToken> {
    open_page_in(database_id, keys.as_ref(), token, None, now).await
}

/// The page that `token` names, and the issuer of the next one. The issuer seals under the newest generation, whichever one the
/// token was sealed under.
pub async fn resume_page_in(
    database_id: Uuid,
    keys: Arc<dyn TokenKeyRing>,
    token: &[u8],
    scope: Option<&ScopeGrant>,
    now: Timestamp,
) -> Result<(PageToken, TokenIssuer)> {
    let page = open_page_in(database_id, keys.as_ref(), token, scope, now).await?;
    Ok((page, issuer(database_id, keys).await?))
}

/// Refuses a token at or past its sealed expiry before any of its contents are compared.
async fn open_page_in(
    database_id: Uuid, keys: &dyn TokenKeyRing, token: &[u8], scope: Option<&ScopeGrant>, now: Timestamp,
) -> Result<PageToken> {
    let (bytes, _) = open_token::<QueryPage>(database_id, keys, token).await?;
    let invalid = || QueryPage::invalid();
    let stored::Page { basis, clock, offset, request, erasure, sent, expires_at } =
        read_image(&bytes).map_err(|_| invalid())?;
    if !lasts(now.0, expires_at) {
        return Err(page_token_expired());
    }
    let basis = Basis::from_bytes(&basis).map_err(|_| invalid())?;
    let db = *database_id.as_bytes();
    if !of_reader(&basis.database_id(), &scope.map_or(db, |scope| scope.main_read_database_id(db))) {
        return Err(invalid());
    }
    Ok(PageToken { basis, clock: Timestamp(clock), offset, request, erasure, sent })
}

fn seal_token<P: TokenPayload>(database_id: Uuid, key: &SealingTokenKey, plaintext: &[u8]) -> Result<Vec<u8>> {
    if !tokens_step::payload_fits(plaintext.len(), P::MAX_BYTES) {
        return Err(P::invalid());
    }
    let sealer = TokenSealer::new(*database_id.as_bytes());
    let material = key.material();
    Ok(sealer.seal::<P>(material.generation, &material.key, plaintext)?.into_bytes())
}

async fn open_token<P: TokenPayload>(
    database_id: Uuid,
    keys: &dyn TokenKeyRing,
    token: &[u8],
) -> Result<(Zeroizing<Vec<u8>>, TokenKeyMaterial)> {
    let sealer = TokenSealer::new(*database_id.as_bytes());
    let number = sealer.generation::<P>(token)?;
    // The token names its generation in the clear, so a forger can name any. A token of a generation that is gone therefore
    // gets the answer of a forged one: nothing can open it to show that it was genuine.
    let material = keys.get(number).await?.ok_or_else(P::invalid)?;
    if material.generation != number {
        return Err(invalid_metadata());
    }
    Ok((sealer.open::<P>(number, &material.key, token)?, material))
}

impl TokenIssuer {
    pub fn seal_derived_read(&self, evidence: &[u8]) -> Result<GuardToken> {
        self.seal_read_token::<DerivedReadToken>(evidence).map(GuardToken::sealed)
    }

    pub fn seal_read_token<P: TokenPayload>(&self, payload: &[u8]) -> Result<Vec<u8>> {
        seal_token::<P>(self.database_id, &self.key, payload)
    }

    pub async fn seal_claim(&self, evidence: &ClaimEvidence) -> Result<Claim> {
        if !of_reader(&evidence.basis.database_id(), self.database_id.as_bytes()) {
            return Err(QueryClaim::invalid());
        }
        let bytes =
            Zeroizing::new(serde_json::to_vec(evidence).map_err(|_| QueryClaim::invalid())?);
        Ok(Claim::from_bytes(seal_token::<QueryClaim>(self.database_id, &self.key, &bytes)?))
    }

    #[cfg(test)]
    pub(crate) async fn seal_page(&self, page: &PageToken, expires_at: Timestamp) -> Result<Vec<u8>> {
        self.seal_page_in(page, None, expires_at).await
    }

    /// The claim of a label-scoped query over all it could read at the raw `basis`, with `valid_at` as its current valid time.
    pub async fn seal_scoped_claim(&self, basis: Basis, valid_at: Timestamp, scope: &ScopeGrant, entropy: &dyn Entropy) -> Result<Claim> {
        let database_id = *self.database_id.as_bytes();
        if !of_reader(&basis.database_id(), &database_id) { return Err(QueryClaim::invalid()); }
        let mut nonce = [0; 16];
        entropy.fill_bytes(&mut nonce).map_err(|_| rtdb_value::errors::entropy_failed())?;
        let claim = Zeroizing::new(image(&stored::ScopedClaim {
            basis: basis.to_bytes(), valid_at: valid_at.0, namespace: scope.main_read_database_id(database_id), nonce,
        }));
        let bytes = Zeroizing::new(tokens_step::joined(SCOPED_CLAIM_DOMAIN, &claim));
        Ok(Claim::from_bytes(seal_token::<QueryClaim>(self.database_id, &self.key, &bytes)?))
    }

    pub async fn seal_page_in(&self, page: &PageToken, scope: Option<&ScopeGrant>, expires_at: Timestamp) -> Result<Vec<u8>> {
        let database_id = *self.database_id.as_bytes();
        let reader = tokens_step::reading_identity(database_id, scope.map(|scope| scope.main_read_database_id(database_id)));
        if !of_reader(&page.basis.database_id(), &reader) {
            return Err(QueryPage::invalid());
        }
        let bytes = image(&stored::Page {
            basis: page.basis.to_bytes(), clock: page.clock.0, offset: page.offset, request: page.request,
            erasure: page.erasure, sent: page.sent, expires_at: expires_at.0,
        });
        seal_token::<QueryPage>(self.database_id, &self.key, &bytes)
    }

    /// Fails with `erased_under_view` once the issuer's token key generation is destroyed.
    pub async fn check_readable(&self) -> Result<()> {
        self.keys.check_readable(self.key.material().generation).await
    }
}

#[derive(Default, serde::Serialize)]
pub struct VerifiedClaims(Vec<(Claim, Result<ClaimEvidence>)>);

impl VerifiedClaims {
    /// Combines verifications made under the same read scope, for a group resolved in one pass.
    pub fn union<'a>(sets: impl IntoIterator<Item = &'a VerifiedClaims>) -> Self {
        let mut verified: Vec<(Claim, Result<ClaimEvidence>)> = Vec::new();
        for (claim, result) in sets.into_iter().flat_map(|set| set.0.iter()) {
            if !verified.iter().any(|(known, _)| known == claim) {
                verified.push((claim.clone(), result.clone()));
            }
        }
        Self(verified)
    }
}

impl ClaimVerifier for VerifiedClaims {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence> {
        self.0
            .iter()
            .find(|(known, _)| known == claim)
            .map(|(_, result)| result.clone())
            .unwrap_or_else(|| Err(QueryClaim::invalid()))
    }
}

fn page_token_expired() -> Anomaly {
    Anomaly::from_code(crate::errors::PAGE_TOKEN_EXPIRED, "The page token has expired; restart the query")
        .with_remedy(rtdb_value::error::Remedy::PageTokenExpired)
}

fn invalid_metadata() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TOKEN_KEY,
        "Invalid token key generation metadata",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Keys(Vec<Vec<u8>>);

    #[test]
    fn a_wrapped_key_is_its_format_its_generation_and_the_wrapped_bytes() {
        let key = TokenKey { generation: ServiceGeneration::token(SpaceId([5; 32]), 3), wrapped: vec![8, 9] };
        let bytes = [&b"RTDBT\x02"[..], &[5; 32], &[0, 0, 0, 0, 0, 0, 0, 3], &[8, 9]].concat();
        assert_eq!(key.encode(), bytes);
        let read = TokenKey::decode(&bytes).unwrap();
        assert_eq!((read.generation, read.wrapped), (key.generation, key.wrapped));
        assert!(TokenKey::decode(&bytes[..bytes.len() - 2]).is_err());
    }

    #[test]
    fn a_page_token_seals_its_fields_at_fixed_widths() {
        let page = stored::Page {
            basis: [1; 24], clock: -2, offset: 3, request: [4; 32], erasure: [5; 32], sent: [6; 32], expires_at: 7,
        };
        let bytes = [
            &[1_u8; 24][..], &(-2_i64).to_be_bytes(), &3_u64.to_be_bytes(), &[4; 32], &[5; 32], &[6; 32], &7_i64.to_be_bytes(),
        ].concat();
        assert_eq!(image(&page), bytes);
        let claim = stored::ScopedClaim { basis: [1; 24], valid_at: 2, namespace: [3; 16], nonce: [4; 16] };
        assert_eq!(image(&claim), [&[1_u8; 24][..], &2_i64.to_be_bytes(), &[3; 16], &[4; 16]].concat());
    }

    #[test]
    fn query_claim_uses_the_shared_token_envelope_and_refuses_the_retired_format() {
        use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES};
        use rtdb_domain::claim::footprint::ClaimFootprint;

        let database = [1; 16];
        let key = [2; 32];
        let basis = Basis::new(database, 256);
        let evidence = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Unbound,
            live_at: None,
            valid_at: None,
        };
        let payload = serde_json::to_vec(&evidence).unwrap();
        let sealer = TokenSealer::new(database);
        let sealed = sealer.seal::<QueryClaim>(1, &key, &payload).unwrap().into_bytes();
        let read = sealer.open::<QueryClaim>(1, &key, &sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&read).unwrap(), evidence);
        assert!(TokenSealer::new([3; 16]).open::<QueryClaim>(1, &key, &sealed).is_err());
        assert!(sealer.open::<QueryClaim>(1, &[4; 32], &sealed).is_err());

        let bound = ClaimEvidence {
            basis,
            footprint: ClaimFootprint::default(),
            binding: ClaimBinding::Grant([7; 32]),
            live_at: Some(Timestamp(300)),
            valid_at: Some(Timestamp(400)),
        };
        let bound_sealed = sealer.seal::<QueryClaim>(1, &key, &serde_json::to_vec(&bound).unwrap()).unwrap().into_bytes();
        let bound_read = sealer.open::<QueryClaim>(1, &key, &bound_sealed).unwrap();
        assert_eq!(serde_json::from_slice::<ClaimEvidence>(&bound_read).unwrap(), bound);

        // Retired branch/layer ClaimScope payload is refused by ClaimEvidence decode.
        let retired_scope = serde_json::json!({
            "scope": { "branch": "main", "basis": basis, "layer": "Merged" },
            "footprint": null,
        });
        assert!(serde_json::from_slice::<ClaimEvidence>(&serde_json::to_vec(&retired_scope).unwrap()).is_err());

        let nonce = [0; GCM_NONCE_BYTES];
        let mut old_payload = basis.to_bytes().to_vec();
        old_payload.extend_from_slice(b"\0main");
        Aes256Gcm::new(&key).seal_in_place_append_tag(nonce, b"rtdb.v1/branch-claim/1", &mut old_payload).unwrap();
        let mut retired = nonce.to_vec();
        retired.extend_from_slice(&old_payload);
        assert!(sealer.open::<QueryClaim>(1, &key, &retired).is_err());
    }

    const DOMAIN: SpaceId = SpaceId([7; 32]);

    async fn service() -> Arc<dyn KeyService> {
        Arc::new(
            rtdb_keys::BucketKeyService::memory(rtdb_domain::storage_domain::StorageDomain::new("tokens").unwrap(), &rtdb_effects::system::effects())
                .await
                .unwrap(),
        )
    }

    fn generation(generation: u64) -> ServiceGeneration {
        ServiceGeneration::token(DOMAIN, generation)
    }

    #[async_trait::async_trait]
    impl WrappedTokenKeys for Keys {
        async fn current(&self) -> Result<TokenKey> {
            TokenKey::decode(self.0.last().ok_or_else(invalid_metadata)?)
        }

        async fn get(&self, number: u64) -> Result<Option<TokenKey>> {
            self.0
                .get(number as usize)
                .map(|encoded| TokenKey::decode(encoded))
                .transpose()
        }
    }

    #[tokio::test]
    async fn a_derived_read_token_refuses_tampering_and_a_foreign_database() {
        use rtdb_index::{section::{ContributorDigest, SectionKey, WideSummary}, total::Overflow};
        use rtdb_index_witness::witness::{DerivedFootprint, TotalWitness};
        use {rtdb_storage_encoding::{coord::TimedCut, index_key::{ordered_component, prefix_range}}, rtdb_value::id::TableRef, rtdb_domain::scope::ScopeFilter};

        let database = Uuid::from_u128(42);
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let basis = Basis::new(*database.as_bytes(), 13);
        let cut = TimedCut { basis, system_time: Timestamp(13) };
        let section = SectionKey { table: TableRef::new("app", "events"), identity: [1; 32], generation: 1 };
        let ranges = (0..440).map(|member| prefix_range(ordered_component(format!("member{member:04}").as_bytes()))).collect();
        let summary = TotalWitness::new(&WideSummary::zero(0), Overflow::Refuse, ContributorDigest::default());
        let witness = WitnessEvidence::new(cut, 0, &ScopeFilter::Unrestricted, (),
            DerivedFootprint::summary(section, ranges, summary), Timestamp(13));
        let proof = issuer(database, Arc::clone(&ring)).await.unwrap()
            .seal_derived_read(&witness.encode().unwrap().unwrap()).unwrap().encode();
        assert_eq!(open_derived_witness(database, ring.as_ref(), &proof).await.unwrap(), witness);
        assert_eq!(open_derived_witness::<(), TotalWitness>(Uuid::from_u128(43), ring.as_ref(), &proof).await.unwrap_err().kind,
            DerivedReadToken::invalid().kind);
        assert!(open_claim(database, ring.as_ref(), &Claim::from_bytes(proof.clone())).await.is_err());
        let mut tampered = proof;
        *tampered.last_mut().unwrap() ^= 1;
        assert_eq!(open_derived_witness::<(), TotalWitness>(database, ring.as_ref(), &tampered).await.unwrap_err().kind,
            DerivedReadToken::invalid().kind);
    }

    #[tokio::test]
    async fn query_reader_refuses_tokens_for_retired_purposes() {
        struct RetiredCustodyRead;
        token_payload!(RetiredCustodyRead, "rtdb.read/custody", 64,
            Anomaly::from_code(rtdb_value::error::Code::new("test/retired-custody-proof", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Retired custody proof"));
        struct RetiredPeerRequest;
        struct RetiredPeerReply;
        token_payload!(RetiredPeerRequest, "rtdb.peer/request", 64,
            Anomaly::from_code(rtdb_value::error::Code::new("test/retired-peer-request", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Retired peer request"));
        token_payload!(RetiredPeerReply, "rtdb.peer/reply", 64,
            Anomaly::from_code(rtdb_value::error::Code::new("test/retired-peer-reply", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Retired peer reply"));
        let database = Uuid::from_u128(42);
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let token_issuer = issuer(database, Arc::clone(&ring)).await.unwrap();
        let body = &[0; 64];
        let custody = seal_token::<RetiredCustodyRead>(database, &token_issuer.key, body).unwrap();
        let request = seal_token::<RetiredPeerRequest>(database, &token_issuer.key, body).unwrap();
        let reply = seal_token::<RetiredPeerReply>(database, &token_issuer.key, body).unwrap();
        for token in [custody, request, reply] {
            assert_eq!(open_page(database, Arc::clone(&ring), &token, Timestamp(0)).await.unwrap_err().code.name, "rtdb/cursor-expired");
        }
    }

    #[tokio::test]
    async fn scoped_tokens_bind_the_read_set_without_exposing_raw_cut_equality() {
        let database = Uuid::from_u128(42);
        let database_id = *database.as_bytes();
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let read = ScopeGrant { read: [vec![1]].into(), ..Default::default() };
        let other = ScopeGrant { read: [vec![2]].into(), ..Default::default() };
        let token_issuer = issuer(database, Arc::clone(&ring)).await.unwrap();
        let source = Basis::new(database_id, 129);
        let first = token_issuer.seal_scoped_claim(source, Timestamp(13), &read, rtdb_effects::system::entropy().as_ref()).await.unwrap();
        let second = token_issuer.seal_scoped_claim(source, Timestamp(13), &read, rtdb_effects::system::entropy().as_ref()).await.unwrap();
        assert_eq!(first.as_bytes().len(), second.as_bytes().len());
        assert_ne!(first, second);
        let opened = open_scoped_claim(database, ring.as_ref(), &first, &read).await.unwrap();
        assert_eq!((opened.basis, opened.live_at, opened.valid_at), (source, None, Some(Timestamp(13))));
        assert!(open_scoped_claim(database, ring.as_ref(), &first, &other).await.is_err());
        assert!(open_claim(database, ring.as_ref(), &first).await.is_err());

        let page = PageToken { basis: Basis::new(read.main_read_database_id(database_id), 1),
            clock: Timestamp(13), offset: 2, request: [4; 32], erasure: [5; 32], sent: [6; 32] };
        let token = token_issuer.seal_page_in(&page, Some(&read), Timestamp(100)).await.unwrap();
        assert_eq!(resume_page_in(database, Arc::clone(&ring), &token, Some(&read), Timestamp(99)).await.unwrap().0, page);
        assert!(resume_page_in(database, Arc::clone(&ring), &token, Some(&other), Timestamp(99)).await.is_err());
        assert!(open_page(database, Arc::clone(&ring), &token, Timestamp(99)).await.is_err());
    }

    #[tokio::test]
    async fn page_tokens_resume_until_their_sealed_expiry() {
        let database = Uuid::from_u128(42);
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let page = PageToken { basis: Basis::new(*database.as_bytes(), 3), clock: Timestamp(13), offset: 2, request: [4; 32], erasure: [5; 32], sent: [6; 32] };
        let token = seal_page(database, Arc::clone(&ring), &page, Timestamp(1_000)).await.unwrap();
        assert_eq!(open_page(database, Arc::clone(&ring), &token, Timestamp(999)).await.unwrap(), page);
        let expired = open_page(database, Arc::clone(&ring), &token, Timestamp(1_000)).await.unwrap_err();
        assert_eq!(expired.code.name, "rtdb/page-token-expired");
        assert_eq!(expired.remedy(), Some(rtdb_value::error::Remedy::PageTokenExpired));
        let mut tampered = token.clone();
        *tampered.last_mut().unwrap() ^= 1;
        let forged = open_page(database, Arc::clone(&ring), &tampered, Timestamp(0)).await.unwrap_err();
        assert_eq!((forged.code.name, forged.remedy()), ("rtdb/cursor-expired", None));
    }

    #[tokio::test]
    async fn the_next_page_is_sealed_under_the_newest_generation() {
        let database = Uuid::from_u128(42);
        let kms = service().await;
        let mut stored = Vec::new();
        for number in 0..2 {
            stored.push(TokenKey::create(kms.as_ref(), generation(number)).await.unwrap().encode());
        }
        let ring = |stored: &[Vec<u8>]| -> Arc<dyn TokenKeyRing> {
            Arc::new(StoredTokenKeyRing::new(Arc::clone(&kms), DOMAIN, Arc::new(Keys(stored.to_vec()))))
        };
        let page = PageToken { basis: Basis::new(*database.as_bytes(), 3), clock: Timestamp(13), offset: 2, request: [4; 32], erasure: [5; 32], sent: [6; 32] };
        let token = seal_page(database, ring(&stored[..1]), &page, Timestamp(1_000)).await.unwrap();
        let sealed_under = |token: &[u8]| TokenSealer::new(*database.as_bytes()).generation::<QueryPage>(token).unwrap();
        assert_eq!(sealed_under(&token), 0);
        let (opened, issuer) = resume_page_in(database, ring(&stored), &token, None, Timestamp(0)).await.unwrap();
        assert_eq!(opened, page);
        assert_eq!(sealed_under(&issuer.seal_page(&page, Timestamp(1_000)).await.unwrap()), 1);
    }

    #[tokio::test]
    async fn page_tokens_without_a_sealed_expiry_do_not_open() {
        let database = Uuid::from_u128(42);
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let token_issuer = issuer(database, Arc::clone(&ring)).await.unwrap();
        let mut legacy = Basis::new(*database.as_bytes(), 3).to_bytes().to_vec();
        legacy.extend_from_slice(&13_i64.to_be_bytes());
        legacy.extend_from_slice(&2_u64.to_be_bytes());
        legacy.extend_from_slice(&[4; 32]);
        legacy.extend_from_slice(&[5; 32]);
        let token = seal_token::<QueryPage>(database, &token_issuer.key, &legacy).unwrap();
        assert_eq!(open_page(database, Arc::clone(&ring), &token, Timestamp(0)).await.unwrap_err().code.name, "rtdb/cursor-expired");
    }

    #[tokio::test]
    async fn page_tokens_without_a_sealed_erasure_basis_or_sent_rows_do_not_open() {
        let database = Uuid::from_u128(42);
        let kms = service().await;
        let metadata = TokenKey::create(kms.as_ref(), generation(0)).await.unwrap().encode();
        let ring: Arc<dyn TokenKeyRing> = Arc::new(StoredTokenKeyRing::new(kms, DOMAIN, Arc::new(Keys(vec![metadata]))));
        let token_issuer = issuer(database, Arc::clone(&ring)).await.unwrap();
        let mut unbound = Basis::new(*database.as_bytes(), 3).to_bytes().to_vec();
        unbound.extend_from_slice(&13_i64.to_be_bytes());
        unbound.extend_from_slice(&2_u64.to_be_bytes());
        unbound.extend_from_slice(&[4; 32]);
        for more in [&[][..], &[5; 32]] {
            unbound.extend_from_slice(more);
            let sealed = [&unbound[..], &1_000_i64.to_be_bytes()].concat();
            let token = seal_token::<QueryPage>(database, &token_issuer.key, &sealed).unwrap();
            assert_eq!(open_page(database, Arc::clone(&ring), &token, Timestamp(0)).await.unwrap_err().code.name, "rtdb/cursor-expired");
        }
    }

}
