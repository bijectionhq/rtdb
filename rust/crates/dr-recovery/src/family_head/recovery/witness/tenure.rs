//! The serving seat registers its RTDB recovery key and the signed keeper positions for one log generation.
//! Recovery checks the binding, the writer epoch and the quorum under the source cell's trust anchors.

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::{EvidenceVerifier, Lsn};
use rtdb_keys::generation::{GenerationEvidence, GenerationKey, VerifiedGeneration};
use rtdb_crypto::{PublicKey, SignatureAlgorithm, Signer};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{RecoveryWitness, authority::WriterTenures, record_step};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::errors::KEY_HOME;
use crate::family_head::recovery::{Tenure, fault};
use rtdb_recovery_proof::Bucket;

/// The production [`WriterTenures`]: tenure evidence recorded in the recovery witness, verified under the source
/// Cell's trust anchors on every read.
pub struct KeeperTenures {
    witness: Arc<RecoveryWitness>,
    verifier: Arc<dyn EvidenceVerifier>,
}

impl KeeperTenures {
    /// `verifier` holds the source Cell's trust anchors and its replication policy.
    pub fn new(witness: Arc<RecoveryWitness>, verifier: Arc<dyn EvidenceVerifier>) -> Self {
        Self { witness, verifier }
    }

    /// Record `evidence` for cut `through` of writer epoch `epoch` of `database`, only once it proves a tenure of that
    /// database holding the cut. Evidence already recorded for the cut stands while it still proves one.
    /// Fresh evidence: the stamps answer the round that the open segment's writer just asked. It shows no living
    /// writer, and the caller checks that by itself. What is already recorded is kept evidence.
    pub async fn record(
        &self, domain: &StorageDomain, database: Uuid, epoch: NonZeroU64, through: u64, evidence: &GenerationEvidence,
    ) -> Result<()> {
        self.named(domain.as_str(), database, through, evidence.verify_now(epoch.get(), self.verifier.now()))?;
        let keeps = |held: &[u8]| {
            GenerationEvidence::decode(held).is_some_and(|held| held.same_generation(evidence) && self.kept(domain.as_str(), database, epoch, through, &held).is_ok())
        };
        self.witness.record_tenure(domain.as_str(), database, epoch, through, &evidence.bytes(), keeps).await
    }

    /// The tenure that recorded `evidence` proves. Kept evidence.
    fn kept(&self, domain: &str, database: Uuid, epoch: NonZeroU64, through: u64, evidence: &GenerationEvidence) -> Result<VerifiedGeneration> {
        self.named(domain, database, through, evidence.verify(epoch.get(), self.verifier.as_ref()))
    }

    /// The tenure `proven` under the trust anchors, only if it is one of `database` in `domain` holding `through`.
    fn named(
        &self, domain: &str, database: Uuid, through: u64, proven: Option<VerifiedGeneration>,
    ) -> Result<VerifiedGeneration> {
        let tenure = proven
            .ok_or_else(|| fault("Writer tenure evidence does not verify under the source Cell's trust anchors"))?;
        match record_step::check_tenure(
            tenure.log_ref.owner.scope.as_str() == domain, tenure.log_ref.log.0, database.as_u128(), tenure.holds(Lsn(through)),
        ) {
            record_step::TenureCheck::Foreign => Err(fault("Writer tenure evidence names another database")),
            record_step::TenureCheck::Outside => Err(fault("The certified cut lies outside the writer's keeper-authenticated tenure")),
            record_step::TenureCheck::Covered => Ok(tenure),
        }
    }
}

#[async_trait]
impl WriterTenures for KeeperTenures {
    async fn signer(&self, _: &Bucket, _: NonZeroU64, _: u64) -> Result<Arc<dyn Signer>> {
        Err(Anomaly::from_code(KEY_HOME, "A tenure reader holds no writer tenure to sign with"))
    }

    /// Kept evidence.
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure> {
        let bytes = self.witness.tenure_evidence(&bucket.domain, bucket.database, epoch, through).await?
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "No writer tenure is recorded for the certified cut"))?;
        let evidence = GenerationEvidence::decode(&bytes).ok_or_else(|| fault("Recorded writer tenure evidence does not decode"))?;
        let proven = self.kept(&bucket.domain, bucket.database, epoch, through, &evidence)?;
        let end = rtdb_value::counter::next_u64(proven.through.0, || fault("A writer tenure reaches no end"))?;
        Ok(Tenure {
            domain: StorageDomain::new(bucket.domain.as_str())?,
            database: bucket.database,
            epoch,
            segment: proven.segment,
            start: proven.base.0,
            end,
            signer: PublicKey::from_raw(SignatureAlgorithm::Ed25519, &proven.key)?,
        })
    }
}

/// A generation key can sign only RTDB recovery statements.
pub struct WriterTenureSigner {
    tenure: GenerationKey,
    public: PublicKey,
}

impl WriterTenureSigner {
    pub fn new(tenure: GenerationKey) -> Result<Self> {
        let public = tenure.public_key().clone();
        Ok(Self { tenure, public })
    }
}

impl Signer for WriterTenureSigner {
    fn sign(&self, _: &[u8]) -> Result<Vec<u8>> {
        Err(fault("A writer-tenure signer signs only COSE tenure statements"))
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        self.tenure.sign(message)
    }

    fn public_key(&self) -> &PublicKey {
        &self.public
    }
}
