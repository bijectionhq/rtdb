//! Recovery authority belongs to RTDB.
//! The serving writer registers its own key under the exact generation in the recovery witness.
//! Keeper signatures establish the positions held on that generation.

use std::{collections::BTreeMap, sync::Arc};

use logkeeper_contract::{EvidenceVerifier, IdentityVerifier, LogRef, Lsn, SegmentGenesis, SegmentId, SegmentRef, Stamps};
use rtdb_crypto::{PublicKey, SignatureAlgorithm, Signer, SigningKey};
use zeroize::Zeroizing;

pub const CONTEXT: &[u8] = b"rtdb/recovery/certificate/v1\0";
const BINDING: &[u8] = b"rtdb/recovery/generation/v1\0";

#[derive(Clone)]
pub struct GenerationKey {
    segment: SegmentId,
    epoch: u64,
    key: Arc<SigningKey>,
}

impl GenerationKey {
    pub fn draw(segment: SegmentId, epoch: u64, entropy: &dyn logkeeper_effects::Entropy) -> Option<Self> {
        let mut seed = Zeroizing::new([0; 32]);
        entropy.fill_bytes(seed.as_mut()).ok()?;
        Self::from_seed(segment, epoch, &seed)
    }

    fn from_seed(segment: SegmentId, epoch: u64, seed: &[u8; 32]) -> Option<Self> {
        if epoch == 0 { return None; }
        Some(Self { segment, epoch, key: Arc::new(SigningKey::from_ed25519_seed(seed)) })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(segment: SegmentId, epoch: u64, seed: &[u8; 32]) -> Option<Self> {
        Self::from_seed(segment, epoch, seed)
    }

    pub fn names(&self, segment: SegmentId, epoch: u64) -> bool { self.segment == segment && self.epoch == epoch }

    pub fn public_key(&self) -> &PublicKey { self.key.public_key() }

    pub fn sign(&self, statement: &[u8]) -> rtdb_value::error::Result<[u8; 64]> {
        self.key.sign_cose(&[CONTEXT, statement].concat())
    }

    pub fn evidence(&self, segment: &SegmentRef, stamps: Stamps) -> Option<GenerationEvidence> {
        if !segment.consistent() || segment.id != self.segment || stamps.segment != self.segment { return None; }
        let mut proof = GenerationEvidence {
            genesis: segment.genesis.clone(), stamps, epoch: self.epoch,
            key: self.public_key().raw().try_into().ok()?, signature: [0; 64],
        };
        proof.signature = self.key.sign_cose(&proof.statement()).ok()?;
        Some(proof)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationEvidence {
    genesis: SegmentGenesis,
    stamps: Stamps,
    epoch: u64,
    key: [u8; 32],
    signature: [u8; 64],
}

pub struct VerifiedGeneration {
    pub segment: SegmentId,
    pub log_ref: LogRef,
    pub base: Lsn,
    pub through: Lsn,
    pub key: [u8; 32],
}

impl VerifiedGeneration {
    pub fn holds(&self, position: Lsn) -> bool { self.base <= position && position <= self.through }
}

impl GenerationEvidence {
    pub fn same_generation(&self, other: &Self) -> bool {
        self.key == other.key && self.epoch == other.epoch && self.genesis.id() == other.genesis.id()
    }

    pub fn verify(&self, epoch: u64, verifier: &dyn EvidenceVerifier) -> Option<VerifiedGeneration> {
        if !self.genesis.verify_kept_writer_binding(verifier)
            || !self.stamps.check_kept(&self.genesis.header(), None, verifier) { return None; }
        self.verified(epoch, verifier.now())
    }

    pub fn verify_now(&self, epoch: u64, verifier: &dyn IdentityVerifier) -> Option<VerifiedGeneration> {
        if !self.genesis.verify_writer_binding(verifier)
            || !self.stamps.check(&self.genesis.header(), None, verifier) { return None; }
        self.verified(epoch, verifier)
    }

    fn verified(&self, epoch: u64, verifier: &dyn IdentityVerifier) -> Option<VerifiedGeneration> {
        let policy = verifier.replication();
        let key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, &self.key).ok()?;
        if epoch == 0 || self.epoch != epoch || !self.genesis.well_formed_with_replication(policy)
            || !key.verify_der_signature(&self.statement(), &self.signature) { return None; }
        let mut held = BTreeMap::new();
        for stamp in &self.stamps.stamps {
            let at = held.entry(stamp.keeper.0).or_insert(stamp.accepted);
            *at = (*at).max(stamp.accepted);
        }
        let mut ends = held.into_values().collect::<Vec<_>>();
        ends.sort_unstable_by(|a, b| b.cmp(a));
        let through = *ends.get(policy.quorum().checked_sub(1)?)?;
        Some(VerifiedGeneration { segment: self.genesis.id(), log_ref: self.genesis.log_ref.clone(), base: self.genesis.base, through, key: self.key })
    }

    fn statement(&self) -> Vec<u8> {
        let genesis = self.genesis.bytes();
        let mut out = BINDING.to_vec();
        out.extend_from_slice(&self.epoch.to_be_bytes());
        out.extend_from_slice(&self.key);
        out.extend_from_slice(&(genesis.len() as u64).to_be_bytes());
        out.extend_from_slice(&genesis);
        self.stamps.put(&mut out);
        out
    }

    pub fn bytes(&self) -> Vec<u8> {
        let mut bytes = self.statement();
        bytes.extend_from_slice(&self.signature);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (body, signature) = bytes.strip_prefix(BINDING)?.split_last_chunk::<64>()?;
        let (epoch, body) = body.split_first_chunk::<8>()?;
        let (key, body) = body.split_first_chunk::<32>()?;
        let (size, body) = body.split_first_chunk::<8>()?;
        let (genesis, stamps) = body.split_at_checked(usize::try_from(u64::from_be_bytes(*size)).ok()?)?;
        Some(Self {
            genesis: SegmentGenesis::decode(genesis)?, stamps: Stamps::decode(stamps)?,
            epoch: u64::from_be_bytes(*epoch), key: *key, signature: *signature,
        })
    }
}
