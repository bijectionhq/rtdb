//! Passive key-home protocol for an immutable founder-scoped family head.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_value::{codec::{CanonicalCodec, image, read_image}, error::{Anomaly, Result}};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_domain::storage_domain::StorageDomain;
use rtdb_recovery_proof::{CertificateBody, HeadIdentity};
use rtdb_keys::errors::{KEY_HOME, KEY_HOME_FAULT};

pub mod erase_retirement;
pub mod erase_seal;
pub mod recovery;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retired_floor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

const HEADER_PURPOSE: &[u8] = b"rtdb.family-head/v1\0";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilyAddress {
    pub domain: StorageDomain,
    pub founder: Uuid,
}

/// Contents common to all family transitions. The state root commits the
/// transition-specific contents interpreted by the family owner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilyHeader {
    family: FamilyAddress,
    predecessor: Option<HeadIdentity>,
    identity: HeadIdentity,
    operation: [u8; 32],
    state_root: [u8; 32],
}

impl FamilyHeader {
    pub fn successor(
        family: FamilyAddress,
        predecessor: Option<HeadIdentity>,
        operation: [u8; 32],
        state_root: [u8; 32],
    ) -> Result<Self> {
        use recovery::witness::{HeaderRevision, header_revision};

        let revision = match header_revision(predecessor.map(|head| head.revision)) {
            HeaderRevision::Next(revision) => revision,
            HeaderRevision::ZeroPredecessor => return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family head predecessor has revision zero")),
            HeaderRevision::Exhausted => return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family head revision exhausted")),
        };
        let bytes = header_bytes(&family, revision, predecessor, operation, state_root);
        let identity = HeadIdentity { revision, digest: Sha256::digest(&bytes).into() };
        Ok(Self { family, predecessor, identity, operation, state_root })
    }

    /// The immutable bytes stored under this header's digest in both regions.
    pub fn encode(&self) -> Vec<u8> {
        header_bytes(&self.family, self.identity.revision, self.predecessor, self.operation, self.state_root)
    }

    /// Open an exact header named by the witness or durable preparation custody.
    pub fn open(family: &FamilyAddress, expected: HeadIdentity, bytes: &[u8]) -> Result<Self> {
        let (predecessor, operation, state_root) = Self::read_fields(family, expected.revision, bytes)?;
        let header = Self::successor(family.clone(), predecessor, operation, state_root)?;
        if header.identity() != expected {
            return Err(invalid_header());
        }
        Ok(header)
    }

    fn read_fields(
        family: &FamilyAddress, expected_revision: u64, bytes: &[u8],
    ) -> Result<(Option<HeadIdentity>, [u8; 32], [u8; 32])> {
        use recovery::witness::{HeaderLayout, header_layout};

        let prefix = header_prefix(family);
        let tail = bytes.strip_prefix(prefix.as_slice()).ok_or_else(invalid_header)?;
        let (revision, tail) = u64::restore(tail).map_err(|_| invalid_header())?;
        Ok(match header_layout(revision, expected_revision) {
            HeaderLayout::Invalid => return Err(invalid_header()),
            HeaderLayout::First => {
                let stored::First { operation, state_root } = read_image(tail).map_err(|_| invalid_header())?;
                (None, operation, state_root)
            }
            HeaderLayout::Later(previous) => {
                let stored::Later { predecessor, operation, state_root } = read_image(tail).map_err(|_| invalid_header())?;
                (Some(HeadIdentity { revision: previous, digest: predecessor }), operation, state_root)
            }
        })
    }

    pub fn family(&self) -> &FamilyAddress { &self.family }
    pub fn predecessor(&self) -> Option<HeadIdentity> { self.predecessor }
    pub fn identity(&self) -> HeadIdentity { self.identity }
    pub fn operation(&self) -> [u8; 32] { self.operation }
    pub fn state_root(&self) -> [u8; 32] { self.state_root }
}

fn header_prefix(family: &FamilyAddress) -> Vec<u8> {
    let domain = family.domain.as_str().as_bytes();
    let mut bytes = Vec::with_capacity(HEADER_PURPOSE.len() + domain.len() + 128);
    bytes.extend_from_slice(HEADER_PURPOSE);
    bytes.extend_from_slice(&(domain.len() as u64).to_be_bytes());
    bytes.extend_from_slice(domain);
    bytes.extend_from_slice(family.founder.as_bytes());
    bytes
}

fn header_bytes(
    family: &FamilyAddress, revision: u64, predecessor: Option<HeadIdentity>, operation: [u8; 32], state_root: [u8; 32],
) -> Vec<u8> {
    let mut bytes = header_prefix(family);
    bytes.extend_from_slice(&revision.to_be_bytes());
    bytes.extend(match predecessor {
        None => image(&stored::First { operation, state_root }),
        Some(previous) => image(&stored::Later { predecessor: previous.digest, operation, state_root }),
    });
    bytes
}

fn invalid_header() -> Anomaly {
    Anomaly::from_code(KEY_HOME_FAULT, "Regional material disagrees with the witnessed family header")
}

/// The quorum journal lives outside key-home media and escrow.
/// A fresh tip read confirms current leadership by quorum.
#[async_trait]
pub trait FamilyWitnessRead: Send + Sync {
    async fn read_index(&self, family: &FamilyAddress) -> Result<Option<HeadIdentity>>;

    /// Read the immutable committed entry at this revision from the witness.
    async fn committed_at(&self, family: &FamilyAddress, revision: u64) -> Result<HeadIdentity>;
}

#[async_trait]
pub trait FamilyWitness: FamilyWitnessRead {
    /// Conditionally append the exact successor. The caller recovers the
    /// authoritative outcome from the journal even if this reply is lost.
    async fn compare_and_advance(
        &self, family: &FamilyAddress, expected: Option<HeadIdentity>, successor: HeadIdentity,
    ) -> Result<()>;
}

/// Read-only access to one region's material. There is no store-local head.
#[async_trait]
pub trait FamilyMaterialRead: Send + Sync {
    fn region(&self) -> &str;

    /// Open the immutable registration from the same regional history as the family.
    async fn read_registration(&self, certificate: &str) -> Result<Vec<u8>>;

    /// Read the stored header bytes by exact digest and verify referenced state custody.
    /// The protocol opens the raw header against the requested family and witness digest.
    async fn read_header(&self, family: &FamilyAddress, head: HeadIdentity) -> Result<Vec<u8>>;
}

#[async_trait]
pub trait FamilyMaterial: FamilyMaterialRead {
    /// List immutable attempts, including those without a published certificate.
    async fn registered_shipments(&self) -> Result<Vec<(String, CertificateBody)>>;

    /// Create the canonical `FamilyHeader::encode` bytes by digest and verify
    /// the exact header and its complete referenced state,
    /// including reused material. Durably register custody before writing or
    /// acquiring material. The registration retains the exact header so the
    /// regional custody owner can request settlement after an interrupted caller.
    async fn prepare(&self, header: &FamilyHeader) -> Result<()>;

    /// Settle the exact preparation using its original witness outcome. This is
    /// idempotent and fences late prepares even if this region has no material yet.
    /// A digest becomes reclaimable only once the witness has closed its preparation
    /// epoch and the committed chain and all other protected custody exclude it.
    /// Guard the exact physical deletion against new admissions of that material.
    async fn settle(&self, preparation: &ResolvedPreparation<'_>) -> Result<()>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdvanceOutcome {
    Committed(HeadIdentity),
    Superseded { winner: HeadIdentity },
}

/// A preparation paired with the quorum-confirmed outcome at its exact revision.
pub struct ResolvedPreparation<'a> {
    header: &'a FamilyHeader,
    outcome: AdvanceOutcome,
}

impl ResolvedPreparation<'_> {
    pub fn header(&self) -> &FamilyHeader { self.header }
    pub fn outcome(&self) -> AdvanceOutcome { self.outcome }
}

pub struct FamilyHead {
    family: FamilyAddress,
    witness: Arc<dyn FamilyWitness>,
    serving: Arc<dyn FamilyMaterial>,
    recovery: Arc<dyn FamilyMaterial>,
}

impl FamilyHead {
    pub fn new(
        family: FamilyAddress,
        witness: Arc<dyn FamilyWitness>,
        serving: Arc<dyn FamilyMaterial>,
        recovery: Arc<dyn FamilyMaterial>,
    ) -> Result<Self> {
        if recovery::same_name(serving.region().as_bytes(), recovery.region().as_bytes()) {
            return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family head needs two regional placements"));
        }
        Ok(Self { family, witness, serving, recovery })
    }

    pub async fn read(&self) -> Result<FamilyHeader> {
        let head = self.witness.read_index(&self.family).await?
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Family witness has no committed head"))?;
        self.open_witnessed(head).await
    }

    async fn open_witnessed(&self, head: HeadIdentity) -> Result<FamilyHeader> {
        let serving = open_checked(self.serving.as_ref(), &self.family, head).await;
        match serving {
            Ok(header) => Ok(header),
            // Whatever the serving region answered, the recovery copy is opened against the digest that the witness selected,
            // so the fallback serves that header or nothing. A stale state has another digest.
            Err(_) => open_checked(self.recovery.as_ref(), &self.family, head).await,
        }
    }

    pub async fn commit(&self, header: &FamilyHeader) -> Result<AdvanceOutcome> {
        if let Some(outcome) = self.outcome(header).await? {
            return Ok(outcome);
        }
        futures::try_join!(self.serving.prepare(header), self.recovery.prepare(header))?;

        let response = self.witness.compare_and_advance(&self.family, header.predecessor(), header.identity()).await;
        recovery::witness::after_advance(response, self.outcome(header).await?).map_err(|error| {
            error.unwrap_or_else(|| Anomaly::from_code(KEY_HOME_FAULT, "Family witness did not record its acknowledged advance"))
        })
    }

    /// Resolve a durably registered preparation from the witness and settle
    /// regional custody. An open epoch stays pending. Regional failures can be
    /// retried independently of the already recorded commit outcome.
    pub async fn settle_preparation(&self, header: &FamilyHeader) -> Result<Option<AdvanceOutcome>> {
        let Some(outcome) = self.outcome(header).await? else {
            return Ok(None);
        };
        let preparation = ResolvedPreparation { header, outcome };
        let (serving, recovery) = futures::join!(
            self.serving.settle(&preparation),
            self.recovery.settle(&preparation),
        );
        serving?;
        recovery?;
        Ok(Some(outcome))
    }

    async fn outcome(&self, header: &FamilyHeader) -> Result<Option<AdvanceOutcome>> {
        use recovery::witness::{JournalRead, journal_read};

        self.check_family(header)?;
        let live = self.witness.read_index(&self.family).await?;
        let candidate = header.identity();
        let winner = match journal_read(live.map(|head| (head, head.revision)), candidate.revision, live == header.predecessor()) {
            JournalRead::Pending => return Ok(None),
            JournalRead::Missing => return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family witness does not contain the expected predecessor")),
            JournalRead::Current(head) => head,
            JournalRead::Earlier(at) => self.witness.committed_at(&self.family, at).await?,
        };
        Self::resolve_winner(winner, candidate).map(Some)
    }

    fn check_family(&self, header: &FamilyHeader) -> Result<()> {
        if header.family() != &self.family {
            return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family header belongs to another founder or domain"));
        }

        Ok(())
    }

    fn resolve_winner(winner: HeadIdentity, candidate: HeadIdentity) -> Result<AdvanceOutcome> {
        use recovery::witness::{Resolution, resolution};
        Ok(match resolution(winner.revision, candidate.revision, winner == candidate) {
            Resolution::WrongRevision => return Err(Anomaly::from_code(KEY_HOME_FAULT, "Family witness returned a different journal revision")),
            Resolution::Committed => AdvanceOutcome::Committed(winner),
            Resolution::Superseded => AdvanceOutcome::Superseded { winner },
        })
    }
}

async fn open_checked(region: &dyn FamilyMaterialRead, family: &FamilyAddress, head: HeadIdentity) -> Result<FamilyHeader> {
    let bytes = region.read_header(family, head).await?;
    FamilyHeader::open(family, head, &bytes)
}

#[cfg(test)]
mod tests;
