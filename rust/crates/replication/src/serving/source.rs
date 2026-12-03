use std::sync::Arc;

use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_crypt::{Context, SourceAdmissionKey, tokens::VerifiedClaims};
use rtdb_format::envelope::seal_header::{SealCoordinate, SealHeader};
use rtdb_storage::{Error, ObjectKey, ObjectStore};
use rtdb_tx::transact::{CUSTODY_RELEASE_NAMESPACE, CanonicalRequest, TrustedCustodyCommand, encoding};
use rtdb_types::{Anomaly, Result, rtdb_v1::{Claim, ClaimEvidence, ClaimVerifier}};
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{NativeCheckpointAuthority, NativeRequest, NativeServingScope};

pub(crate) struct SourceAuthority {
    store: Arc<dyn ObjectStore>,
    database_id: Uuid,
    key: OnceCell<SourceAdmissionKey>,
    generation: Option<SourceGeneration>,
}

struct SourceGeneration {
    authority: NativeCheckpointAuthority,
    stream: [u8; 32],
    memory: Arc<MemoryBudget>,
}

struct SealedAdmission {
    bytes: Vec<u8>,
    _memory: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for SealedAdmission {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

/// The version byte that leads a sealed admission's clear bytes.
const ADMISSION_VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
struct Admission<C> {
    request: Option<CanonicalRequest>,
    scope: Option<NativeServingScope>,
    claims: C,
    custody_request_digest: Option<[u8; 32]>,
    funded: Option<FundedAdmission>,
    release: Option<ReleaseAdmission>,
}

#[derive(Serialize, Deserialize)]
struct FundedAdmission {
    request: CanonicalRequest,
    input: rtdb_tx::transact::FundingInput,
}

#[derive(Serialize, Deserialize)]
struct ReleaseAdmission {
    namespace: [u8; 32],
    command: TrustedCustodyCommand,
}

pub(crate) type SourceRequest = NativeRequest<SourceClaims>;

#[derive(Default, Deserialize)]
#[serde(transparent)]
pub(crate) struct SourceClaims(Vec<(Claim, Result<ClaimEvidence>)>);

impl ClaimVerifier for SourceClaims {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence> {
        self.0.iter().find(|(known, _)| known == claim).map(|(_, result)| result.clone())
            .unwrap_or_else(|| Err(Anomaly::incorrect("rtdb/invalid-claim", "Invalid query claim")))
    }
}

impl SourceAuthority {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, database_id: [u8; 16]) -> Self {
        Self { store, database_id: Uuid::from_bytes(database_id), key: OnceCell::new(), generation: None }
    }

    pub(super) fn with_generation(mut self, authority: NativeCheckpointAuthority, memory: Arc<MemoryBudget>) -> Self {
        let mut binding = b"rtdb/source-admission/v2/".to_vec();
        binding.extend_from_slice(self.database_id.as_bytes());
        let stream = rtdb_crypt::stored_frame_digest(&binding);
        self.generation = Some(SourceGeneration { authority, stream, memory });
        self
    }

    async fn key(&self, create: bool) -> Result<&SourceAdmissionKey> {
        self.key.get_or_try_init(|| async {
            let key = ObjectKey::new(format!("~rtdb-v1/{}/source-admission-key", self.database_id))?;
            let stored = match self.store.get_fresh_exact(&key, 32).await {
                Err(Error::MissingObject(_)) if create => {
                    let generated = SourceAdmissionKey::generate()?;
                    match self.store.put(&key, Bytes::copy_from_slice(generated.as_bytes())).await {
                        Ok(()) | Err(Error::ConflictingObject(_)) => (),
                        Err(error) => return Err(error.into()),
                    }
                    self.store.get_fresh_exact(&key, 32).await?
                }
                result => result?,
            };
            SourceAdmissionKey::from_bytes(&stored)
        }).await
    }

    pub(super) async fn seal(&self, request: NativeRequest) -> Result<Bytes> {
        if request.transaction.contains_response_release()
            || request.scope.as_ref().is_some_and(|scope| scope.receipt_namespace == CUSTODY_RELEASE_NAMESPACE)
        {
            return Err(invalid_release());
        }
        self.seal_request(request, None).await
    }

    pub(super) async fn seal_release(&self, command: TrustedCustodyCommand) -> Result<Bytes> {
        let transaction = command.clone().into_request()?;
        let release = ReleaseAdmission { namespace: CUSTODY_RELEASE_NAMESPACE, command };
        self.seal_request(NativeRequest { transaction, scope: None, claims: VerifiedClaims::default(), funding: None }, Some(release)).await
    }

    async fn seal_request(&self, request: NativeRequest, release: Option<ReleaseAdmission>) -> Result<Bytes> {
        let canonical = request.transaction.canonical_request()?;
        let (canonical, funded) = match request.funding {
            Some(input) => (None, Some(FundedAdmission { request: canonical, input })),
            None => (Some(canonical), None),
        };
        let admission: Admission<VerifiedClaims> = Admission {
            request: canonical,
            scope: request.scope,
            claims: request.claims,
            custody_request_digest: request.transaction.custody_request_digest,
            funded,
            release,
        };
        let bytes = Zeroizing::new(encoding::encode_versioned(ADMISSION_VERSION, &admission).map_err(|_| admission_encoding())?);
        match &self.generation {
            Some(generation) => generation.seal(&bytes).await,
            None => Ok(self.key(true).await?.seal(self.database_id, &bytes)?.into()),
        }
    }

    pub(crate) async fn open(&self, bytes: &[u8]) -> Result<Result<SourceRequest>> {
        let _memory;
        let clear = match (&self.generation, SealHeader::recognizes(bytes)) {
            (Some(generation), true) => {
                _memory = generation.memory.reserve(bytes.len())?;
                match generation.open(bytes).await {
                    Ok(clear) => clear,
                    Err(error) if matches!(error.code.as_str(), "rtdb/source-admission" | "rtdb.crypt/invalid-envelope") => return Ok(Err(invalid_source())),
                    Err(error) => return Err(error),
                }
            }
            (Some(_), false) => return Ok(Err(invalid_source())),
            (None, true) => return Err(Anomaly::new(
                rtdb_types::AnomalyCategory::Unavailable, "rtdb/source-admission-key", "Source generation authority is unavailable",
            )),
            (None, false) => {
                if let Err(error) = SourceAdmissionKey::check_envelope(bytes) { return Ok(Err(error)); }
                let key = self.key(false).await?;
                match key.open(self.database_id, bytes) {
                    Ok(clear) => clear,
                    Err(error) => return Ok(Err(error)),
                }
            }
        };
        let request = (|| {
            let admission: Admission<SourceClaims> = match clear.split_first() {
                Some((&ADMISSION_VERSION, admission)) => encoding::decode(admission).map_err(|_| admission_encoding())?,
                _ => return Err(admission_encoding()),
            };
            let (request, funding) = match (admission.request, admission.funded) {
                (Some(request), None) => (request, None),
                (None, Some(funded)) if admission.release.is_none() && admission.custody_request_digest.is_none() =>
                    (funded.request, Some(funded.input)),
                _ => return Err(rtdb_tx::transact::funding_invalid()),
            };
            let mut transaction = match admission.release {
                Some(release) => {
                    if release.namespace != CUSTODY_RELEASE_NAMESPACE || admission.scope.is_some()
                        || admission.custody_request_digest.is_some() || !admission.claims.0.is_empty()
                    {
                        return Err(invalid_release());
                    }
                    let transaction = release.command.into_request()?;
                    if transaction.canonical_request()? != request { return Err(invalid_release()); }
                    transaction
                }
                None => {
                    if admission.scope.as_ref().is_some_and(|scope| scope.receipt_namespace == CUSTODY_RELEASE_NAMESPACE) {
                        return Err(invalid_release());
                    }
                    request.decode()?
                }
            };
            transaction.custody_request_digest = admission.custody_request_digest;
            Ok(NativeRequest { transaction, scope: admission.scope, claims: admission.claims, funding })
        })();
        Ok(request)
    }
}

impl SourceGeneration {
    async fn seal(&self, bytes: &[u8]) -> Result<Bytes> {
        let id = Uuid::new_v4().into_bytes();
        let header = SealHeader { stream: self.stream, coordinate: SealCoordinate::Source { admission: id } };
        let keys = self.authority.keys.as_ref();
        let clear_bound = SealHeader::MAX_ENCODED_LEN.checked_add(bytes.len()).ok_or_else(admission_encoding)?;
        let seal_bound = rtdb_crypt::sealed_record_size_bound(keys, clear_bound).ok_or_else(admission_encoding)?;
        let reservation = self.memory.reserve(SealHeader::MAX_ENCODED_LEN.saturating_add(seal_bound))?;
        let _scratch = self.memory.reserve(clear_bound.saturating_add(seal_bound.saturating_mul(2)))?;
        let mut clear = Zeroizing::new(Vec::with_capacity(clear_bound));
        header.encode(&mut *clear);
        let header_len = clear.len();
        clear.extend_from_slice(bytes);
        let sealed = rtdb_crypt::seal_with_service(keys, self.authority.generation, Context::SourceAdmission { id }, &clear).await?;
        let mut bytes = Vec::with_capacity(header_len + sealed.as_bytes().len());
        bytes.extend_from_slice(&clear[..header_len]);
        bytes.extend_from_slice(sealed.as_bytes());
        Ok(Bytes::from_owner(SealedAdmission { bytes, _memory: reservation }))
    }

    async fn open(&self, bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let (header, sealed) = SealHeader::decode(self.stream, bytes).map_err(|_| invalid_source())?;
        let SealCoordinate::Source { admission: id } = header.coordinate else { return Err(invalid_source()); };
        let keys = self.authority.keys.as_ref();
        let mut opened = rtdb_crypt::open(keys, self.authority.generation.domain, Context::SourceAdmission { id }, sealed).await?;
        let payload = header.authenticated_payload(&opened.bytes).map_err(|_| invalid_source())?;
        let prefix = opened.bytes.len() - payload.len();
        if keys.destroyed(opened.generation).await? {
            return Err(rtdb_crypt::erased_under_view());
        }
        opened.bytes.drain(..prefix);
        Ok(opened.bytes)
    }
}

fn invalid_source() -> Anomaly {
    Anomaly::incorrect("rtdb/source-admission", "The source record has no valid admission authority")
}

fn admission_encoding() -> Anomaly {
    Anomaly::incorrect("rtdb/transaction-encoding", "The source admission is not in its binary encoding")
}

fn invalid_release() -> Anomaly {
    Anomaly::incorrect("rtdb/source-release-admission", "Trusted release admission must preserve its exact canonical command and private namespace")
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use rtdb_crypt::{KeyService, LocalKeyService, ServiceGeneration, tokens::{TokenAuthority, TokenKey, TokenKeys}};
    use rtdb_storage::MemoryStore;
    use rtdb_tx::transact::{Guard, Op, Transact, Window};
    use rtdb_types::rtdb_v1::{Basis, ClaimScope, LabelScope, Layer};

    use super::*;

    struct Keys(TokenKey);

    #[async_trait]
    impl TokenKeys for Keys {
        async fn current(&self) -> Result<TokenKey> { Ok(self.0.clone()) }
        async fn get(&self, number: u64) -> Result<Option<TokenKey>> { Ok((number == 0).then(|| self.0.clone())) }
    }

    #[tokio::test]
    async fn truncated_source_admission_is_refused_before_key_publication() {
        let authority = SourceAuthority::new(Arc::new(MemoryStore::default()), [3; 16]);
        assert!(matches!(authority.open(b"truncated").await.unwrap(), Err(error) if error.code == "rtdb/source-admission"));
    }

    #[tokio::test]
    async fn source_admission_uses_the_installed_generation_without_storing_a_legacy_key() {
        let database = [7; 16];
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 20);
        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let generation = ServiceGeneration {
            domain: rtdb_storage::reclaim::names::legacy_database_id(Uuid::from_bytes(database)),
            generation: 3,
        };
        keys.create(generation).await.unwrap();
        let authority = NativeCheckpointAuthority { keys, generation };
        let submitter = SourceAuthority::new(Arc::clone(&store), database)
            .with_generation(authority.clone(), Arc::clone(&memory));
        let transaction = Transact {
            key: vec![4; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::DropBranch { branch: "child".into() }], otherwise: Vec::new(),
            requires: Vec::new(), custody_request_digest: None, request_memory: None,
        };
        let canonical = transaction.canonical_request().unwrap();
        let bytes = submitter.seal(NativeRequest { transaction, scope: None, claims: VerifiedClaims::default(), funding: None }).await.unwrap();
        assert!(SealHeader::recognizes(&bytes));
        let legacy = ObjectKey::new(format!("~rtdb-v1/{}/source-admission-key", Uuid::from_bytes(database))).unwrap();
        assert!(matches!(store.get(&legacy).await, Err(Error::MissingObject(_))));

        let writer = SourceAuthority::new(Arc::clone(&store), database)
            .with_generation(authority.clone(), Arc::clone(&memory));
        let replayed = writer.open(&bytes).await.unwrap().unwrap();
        assert_eq!(replayed.transaction.canonical_request().unwrap(), canonical);
        let other = SourceAuthority::new(Arc::clone(&store), [8; 16]).with_generation(authority, memory);
        assert!(matches!(other.open(&bytes).await.unwrap(), Err(error) if error.code == "rtdb/source-admission"));

        let mut changed = bytes.to_vec();
        let last = changed.len() - 1;
        changed[last] ^= 1;
        assert!(matches!(writer.open(&changed).await.unwrap(), Err(error) if error.code == "rtdb/source-admission"));

        let compatibility_writer = SourceAuthority::new(store, database);
        let bytes = compatibility_writer.seal(NativeRequest {
            transaction: canonical.decode().unwrap(),
            scope: None,
            claims: VerifiedClaims::default(),
            funding: None,
        }).await.unwrap();
        assert!(compatibility_writer.open(&bytes).await.unwrap().is_ok());
        assert!(matches!(writer.open(&bytes).await.unwrap(), Err(error) if error.code == "rtdb/source-admission"));
        assert!(writer.key.get().is_none());
    }

    #[tokio::test]
    async fn source_reopen_authenticates_the_canonical_request_scope_and_claim_verdict() {
        let database = Uuid::from_bytes([7; 16]);
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let domain = rtdb_storage::reclaim::names::legacy_database_id(database);
        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let key = TokenKey::create(keys.as_ref(), ServiceGeneration { domain, generation: 0 }).await.unwrap();
        let tokens = TokenAuthority::new(database, keys, domain, Arc::new(Keys(key)));
        let labels = LabelScope { read: [vec![1]].into_iter().collect(), write: [vec![2]].into_iter().collect() };
        let evidence = ClaimEvidence {
            scope: ClaimScope { branch: "main".into(), basis: Basis::new(*database.as_bytes(), 0), layer: Layer::Merged },
            footprint: Default::default(),
        };
        let claim = tokens.issuer().await.unwrap().seal_scoped_claim(evidence.scope.basis, &labels).await.unwrap();
        let transaction = Transact {
            key: vec![3; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::DropBranch { branch: "child".into() }], otherwise: Vec::new(),
            requires: vec![Guard::Unchanged(claim.clone())], custody_request_digest: None, request_memory: None,
        };
        let canonical = transaction.canonical_request().unwrap();
        let claims = tokens.verify_claims_in(transaction.claims(), Some(&labels)).await;
        let scope = NativeServingScope { labels: labels.clone(), receipt_namespace: [4; 32] };
        let submitter = SourceAuthority::new(Arc::clone(&store), *database.as_bytes());
        let bytes = submitter.seal(NativeRequest { transaction, scope: Some(scope), claims, funding: None }).await.unwrap();

        let writer = SourceAuthority::new(store, *database.as_bytes());
        let replay = writer.open(&bytes).await.unwrap().unwrap();
        assert_eq!(replay.transaction.canonical_request().unwrap().as_bytes(), canonical.as_bytes());
        let scope = replay.scope.unwrap();
        assert_eq!(scope.labels, labels);
        assert_eq!(scope.receipt_namespace, [4; 32]);
        assert_eq!(replay.claims.verify(&claim).unwrap(), evidence);

        let mut changed = bytes.to_vec();
        changed[32] ^= 1;
        assert!(matches!(writer.open(&changed).await.unwrap(), Err(error) if error.code == "rtdb/source-admission"));
        let key = writer.key(false).await.unwrap();
        assert!(matches!(key.open(Uuid::from_bytes([8; 16]), &bytes), Err(error) if error.code == "rtdb/source-admission"));
        let json_era = key.seal(database, br#"{"request":null,"scope":null,"claims":[],"custody_request_digest":null}"#).unwrap();
        assert!(matches!(writer.open(&json_era).await.unwrap(), Err(error) if error.code == "rtdb/transaction-encoding"));
    }
}

#[cfg(test)]
mod release_tests {
    use std::num::NonZeroU64;
    use rtdb_index::fold_meta::{CustodyCarrierAuthority, CustodyRelease, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponseAdmission, CustodyResponsePart};
    use rtdb_storage::MemoryStore;
    use rtdb_tx::transact::{CustodyWriterFence, Transact, TrustedCustodyAdmission, TrustedCustodyRelease};
    use rtdb_types::{EntityId, TableRef, Timestamp, rtdb_v1::Basis};

    use super::*;

    #[tokio::test]
    async fn trusted_source_release_reopens_only_with_its_canonical_request_and_private_namespace() {
        let database_id = [1; 16];
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let submitter = SourceAuthority::new(Arc::clone(&store), database_id);
        let writer = SourceAuthority::new(store, database_id);
        let command = TrustedCustodyRelease {
            release: CustodyRelease {
                registration: CustodyReleaseRegistration {
                    authority: CustodyCarrierAuthority {
                        database_id, source_history: [2; 32], installation: [3; 16], registry: [4; 32], original_writer: [5; 32],
                    },
                    group: [6; 16], original: [7; 32], occurrence: [8; 32], carrier_receipt_sha256: [15; 32], expires_at: Timestamp(100),
                    part: CustodyResponsePart {
                        transport_history: [9; 16], producer: [10; 16], consumer: [11; 16], response: [12; 16], ordinal: NonZeroU64::MIN,
                    },
                },
                phase: CustodyReleasePhase::Disposed { evidence_sha256: [13; 32] },
            },
            writer: CustodyWriterFence {
                table: TableRef::new("public", "installation"), id: EntityId::Integer(1), valid_at: Timestamp(10), written: Basis::new(database_id, 2),
            },
        };
        let request = command.clone().into_request();
        let canonical = request.canonical_request().unwrap();
        assert!(Transact::decode_canonical_request(canonical.as_bytes()).is_err());
        let bytes = submitter.seal_release(TrustedCustodyCommand::Phase(command.clone())).await.unwrap();
        let reopened = writer.open(&bytes).await.unwrap().unwrap();
        assert!(reopened.scope.is_none());
        assert_eq!(reopened.transaction.receipt_namespace(None), Some(CUSTODY_RELEASE_NAMESPACE));
        assert_eq!(reopened.transaction.canonical_request().unwrap().as_bytes(), canonical.as_bytes());

        let request = || NativeRequest { transaction: command.clone().into_request(), scope: None, claims: VerifiedClaims::default(), funding: None };
        assert!(submitter.seal(request()).await.is_err());
        let mismatched_namespace = submitter.seal_request(request(), Some(ReleaseAdmission {
            namespace: [0; 32], command: TrustedCustodyCommand::Phase(command.clone()),
        })).await.unwrap();
        assert!(writer.open(&mismatched_namespace).await.unwrap().is_err());
        let mut changed_request = request();
        changed_request.transaction.key = vec![14; 16];
        let changed = submitter.seal_request(changed_request, Some(ReleaseAdmission {
            namespace: CUSTODY_RELEASE_NAMESPACE, command: TrustedCustodyCommand::Phase(command.clone()),
        })).await.unwrap();
        assert!(writer.open(&changed).await.unwrap().is_err());

        let admit = TrustedCustodyCommand::Admit(TrustedCustodyAdmission {
            admission: CustodyResponseAdmission { registrations: vec![command.release.registration],
                frame_sha256: [16; 32], read_proofs_sha256: Some([17; 32]), selected_basis: Basis::new(database_id, 3), key_generation: Some(7) },
            writer: command.writer,
        });
        let transaction = admit.clone().into_request().unwrap();
        let canonical = transaction.canonical_request().unwrap();
        assert!(Transact::decode_canonical_request(canonical.as_bytes()).is_err());
        assert!(submitter.seal(NativeRequest { transaction, scope: None, claims: VerifiedClaims::default(), funding: None }).await.is_err());
        let sealed = submitter.seal_release(admit).await.unwrap();
        let reopened = writer.open(&sealed).await.unwrap().unwrap();
        assert_eq!(reopened.transaction.receipt_namespace(None), Some(CUSTODY_RELEASE_NAMESPACE));
        assert_eq!(reopened.transaction.canonical_request().unwrap().as_bytes(), canonical.as_bytes());
    }
}
