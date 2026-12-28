//! The writer tenure that a recovery certificate is signed under, stated by the pool that held it.
//!
//! - The key is the pool signer's. The nodes of the source pool hold it, and they sign the certificate and the
//!   [`TenureStatement`] with it. No key of Logkeeper leaves the source Cell, and no reader needs its authorities.
//! - A node states a tenure only from a checkpoint that its own trust anchors verified ([`TenureStatement::verified`]).
//!   The statement names the generation of the hold and the positions from the first of its segment through the
//!   checkpoint, and claims nothing of a later one.
//! - Before it signs a certificate, the source records the statement in the recovery witness under the cut
//!   ([`PoolTenures::record`]). The witness is the MRSC table that both regions read strongly consistent, so the
//!   statement survives the loss of the serving region.
//! - A reader learns the keys from its installation ([`PoolSignerKeys`]), and never from the witness or a certificate.
//!   A forged or a stale record proves nothing.
//! - A pool that takes a new key keeps the public half of the former one in that list while a certificate signed with it
//!   can still be opened, which is until the last bucket of that time expired. Leaving the key out retires it: its
//!   statements and its certificates then open for nobody. A key that became known to others is left out at once, and the
//!   source ships its cuts again under the new one.
//! - [`PoolTenures`] holds no private key and so signs nothing: the serving Cell lends its pool signer for the seats that
//!   it holds.

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::{Checkpoint, CheckpointEvidence, EvidenceVerifier};
use logkeeper_proto::Generation;
use rtdb_crypto::{
    PublicKey, Signer,
    cbor::{Reader, Writer},
    signed::{Signable, Signed, SigningDomain},
};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{RecoveryWitness, authority::WriterTenures, record_step};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::errors::KEY_HOME;
use crate::family_head::recovery::{Tenure, fault};
use rtdb_recovery_proof::Bucket;

const STATEMENT_FIELDS: u64 = 7;

/// One writer's hold of a database's log, as far as the source saw it committed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenureStatement {
    domain: String,
    database: Uuid,
    epoch: NonZeroU64,
    /// `logkeeper_proto::Generation::bytes`, which nobody but Logkeeper reads.
    generation: [u8; 24],
    base: u64,
    through: u64,
    /// The chain of the log at `through`, which commits to every record of the hold up to it.
    commitment: [u8; 32],
}

impl TenureStatement {
    /// The tenure that `checkpoint` shows for `generation`. It is refused unless the checkpoint verifies under `verifier`,
    /// the trust anchors of this node's own Cell, as a committed one that the same hold wrote.
    ///
    /// `epoch` is the writer epoch at which the caller's seat holds `generation`. Nothing in the checkpoint tells it.
    pub fn verified(
        checkpoint: &Checkpoint, generation: &Generation, epoch: NonZeroU64, verifier: &dyn EvidenceVerifier,
    ) -> Result<Self> {
        checkpoint.verify_evidence(verifier)
            .map_err(|_| fault("The checkpoint of a writer tenure does not verify under this Cell's trust anchors"))?;
        let CheckpointEvidence::Committed { genesis, .. } = &checkpoint.evidence else {
            return Err(fault("A writer tenure is stated from a checkpoint that its own writer committed"));
        };
        if !generation.is_of(genesis.id()) {
            return Err(fault("The checkpoint of a writer tenure is of another hold"));
        }
        Ok(Self {
            domain: genesis.log_ref.owner.scope.as_str().to_owned(),
            database: Uuid::from_u128(genesis.log_ref.log.0),
            epoch,
            generation: generation.bytes(),
            base: genesis.base.0,
            through: checkpoint.through.0,
            commitment: checkpoint.chain,
        })
    }

    fn holds(&self, position: u64) -> bool { (self.base..=self.through).contains(&position) }

    /// Refuses a statement that is not about `through` of `epoch` of `database` in `domain`.
    fn check(&self, domain: &str, database: Uuid, epoch: NonZeroU64, through: u64) -> Result<()> {
        match record_step::check_tenure(
            self.domain == domain, self.database.as_u128(), database.as_u128(), self.epoch == epoch && self.holds(through),
        ) {
            record_step::TenureCheck::Foreign => Err(fault("The writer tenure names another database")),
            record_step::TenureCheck::Outside => Err(fault("The certified cut lies outside the stated writer tenure")),
            record_step::TenureCheck::Covered => Ok(()),
        }
    }
}

impl Signable for TenureStatement {
    const DOMAIN: SigningDomain = SigningDomain::WriterTenure;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        out.array(STATEMENT_FIELDS)
            .str(&self.domain)
            .bytes(self.database.as_bytes())
            .u64(self.epoch.get())
            .bytes(&self.generation)
            .u64(self.base)
            .u64(self.through)
            .bytes(&self.commitment);
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        if input.array()? != STATEMENT_FIELDS {
            return None;
        }
        let statement = Self {
            domain: input.str()?.to_owned(),
            database: Uuid::from_bytes(input.bytes()?.try_into().ok()?),
            epoch: NonZeroU64::new(input.u64()?)?,
            generation: input.bytes()?.try_into().ok()?,
            base: input.u64()?,
            through: input.u64()?,
            commitment: input.bytes()?.try_into().ok()?,
        };
        record_step::statement_step(input.finished(), statement.base, statement.through, statement)
    }
}

/// The public keys of one pool's signer that a reader accepts: the present one, and the former ones that it still needs.
#[derive(Clone, Debug)]
pub struct PoolSignerKeys(Vec<PublicKey>);

impl PoolSignerKeys {
    pub fn new(present: PublicKey, former: impl IntoIterator<Item = PublicKey>) -> Self {
        Self(std::iter::once(present).chain(former).collect())
    }

    /// What `signed` states and the accepted key that signed it.
    fn open(&self, signed: &[u8]) -> Option<(TenureStatement, &PublicKey)> {
        let signed = Signed::<TenureStatement>::from_bytes(signed).ok()?;
        self.0.iter().find_map(|key| Some((signed.verify(key).ok()?, key)))
    }
}

/// The production [`WriterTenures`]: tenure statements recorded in the recovery witness, verified under the source pool's
/// keys on every read.
pub struct PoolTenures {
    witness: Arc<RecoveryWitness>,
    keys: PoolSignerKeys,
}

impl PoolTenures {
    /// `keys` are the source pool's, from the installation of the reader.
    pub fn new(witness: Arc<RecoveryWitness>, keys: PoolSignerKeys) -> Self {
        Self { witness, keys }
    }

    /// Signs `statement` with the pool signer and records it for cut `through`, which it has to hold. A statement that the
    /// same key gave for the cut stands, and so does one of a former key that is still accepted: certificates of the same
    /// cut may be signed with either.
    pub async fn record(&self, statement: &TenureStatement, through: u64, signer: &dyn Signer) -> Result<()> {
        let TenureStatement { domain, database, epoch, .. } = statement;
        statement.check(domain, *database, *epoch, through)?;
        let signed = Signed::sign(statement, signer)?.into_bytes();
        if self.keys.open(&signed).is_none() {
            return Err(fault("The pool signer's key is not among those that the readers of its tenures accept"));
        }
        self.witness.record_tenure(domain, *database, *epoch, through, &signed, |held| {
            self.kept(domain, *database, *epoch, through, held).ok().map(|(_, key)| key.digest())
        }).await
    }

    /// What a recorded statement proves of the cut, and the accepted key that signed it.
    fn kept(
        &self, domain: &str, database: Uuid, epoch: NonZeroU64, through: u64, signed: &[u8],
    ) -> Result<(TenureStatement, &PublicKey)> {
        let (statement, key) = self.keys.open(signed)
            .ok_or_else(|| fault("The recorded writer tenure is not signed by an accepted key of the source pool"))?;
        statement.check(domain, database, epoch, through)?;
        Ok((statement, key))
    }
}

#[async_trait]
impl WriterTenures for PoolTenures {
    async fn signer(&self, _: &Bucket, _: NonZeroU64, _: u64) -> Result<Arc<dyn Signer>> {
        Err(Anomaly::from_code(KEY_HOME, "A tenure reader holds no pool signer"))
    }

    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure> {
        let recorded = self.witness.tenure_statements(&bucket.domain, bucket.database, epoch, through).await?;
        if recorded.is_empty() {
            return Err(Anomaly::from_code(KEY_HOME, "No writer tenure is recorded for the certified cut"));
        }
        let mut proven = None::<Tenure>;
        let mut refused = None;
        for signed in &recorded {
            // A statement of a retired key stays beside the others and proves nothing.
            let (statement, key) = match self.kept(&bucket.domain, bucket.database, epoch, through, signed) {
                Ok(kept) => kept,
                Err(error) => { refused = Some(error); continue; }
            };
            let end = rtdb_storage_encoding::counter::next_u64(statement.through, || fault("A writer tenure reaches no end"))?;
            match &mut proven {
                // Every statement here holds the cut, so what they agree on holds it too.
                Some(tenure) => {
                    tenure.start = tenure.start.max(statement.base);
                    tenure.end = tenure.end.min(end);
                    tenure.signers.push(key.clone());
                }
                None => proven = Some(Tenure {
                    domain: StorageDomain::new(bucket.domain.as_str())?,
                    database: bucket.database,
                    epoch,
                    start: statement.base,
                    end,
                    signers: vec![key.clone()],
                }),
            }
        }
        proven.ok_or_else(|| refused.unwrap_or_else(|| fault("No recorded writer tenure proves the certified cut")))
    }
}
