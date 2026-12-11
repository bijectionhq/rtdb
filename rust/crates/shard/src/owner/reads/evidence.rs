//! Cut certificates and per-owner evidence (SHARD-v2 R58, §3 V5', RECONCILED-52 item 9).
//!
//! A read across owners is one cut of one version line. Its certificate lets a client that sees only the reply check the cut:
//!
//! - home's **Mark** at or above the cut's version `v`, with the last grant it lists for each shard (V5'), and
//! - each touched owner's **seal**: the signed head of that owner's own log at the frontier its reader had scanned through
//!   ([`OwnerEvidence`]), with the database, the log position and the epoch it was taken under.
//!
//! The certificate verifies when the Mark reaches `v`, every touched owner has exactly one seal, each seal's frontier reaches what
//! the Mark says that owner owes at `v` (`min(last_grant, v)`: V5''s one clause), and each seal authenticates under its own
//! segment's genesis. The seal binds the log position it holds; that the frame at that position is the one at the claimed
//! frontier version is the frame's own header, which an exact read evidence (`SealedFrame`) already carries and a client may ask for.
//!
//! At one shard a read has no certificate: its one stream is home's, and the reply's existing seal evidence is the whole of it.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::{errors::CERTIFICATE_INVALID, multi::marks::MarkVector, owner::reads::pinned::PinnedCut, owner::reads::fresh::{ShardReads, not_running}};

/// A passive reader of the original Exact frame evidence, on any seat or from its archive.
#[async_trait::async_trait]
pub trait CertificateFrames: Send + Sync {
    async fn certificate_frame(
        &self, database: uuid::Uuid, shard: ShardId, from: Version, through: Version, judge: bool,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>>;
}

/// One owner's signed head: the writer's seal of the tip of its own log, with the genesis of its segment (`WriterSeal::bytes`), the
/// database it seals and the log position it holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedHead {
    pub database: [u8; 16],
    pub lsn: u64,
    pub seal: Vec<u8>,
}

/// What seals the tip of a shard's own log: the seam [`ShardReads`] takes its owners' signed heads through.
#[async_trait::async_trait]
pub trait OwnerSealer: Send + Sync {
    /// The signed head of `shard`'s log now, `None` where no writer of it runs here or its log holds no batch yet.
    async fn tip_seal(&self, shard: ShardId) -> Result<Option<SealedHead>>;
}

/// An owner's evidence at one reader: the epoch it holds, the version this reader has scanned its stream through, and its signed
/// head (the owner's head line), `None` where no seal can be taken here.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerEvidence {
    pub shard: ShardId,
    pub epoch: u64,
    /// The version through which this reader has folded the owner's stream: the owner is complete through `min(last_grant, v)` for
    /// every `v` at or below it that the Mark lists (V5').
    pub scanned_through: Version,
    pub head: Option<SealedHead>,
}

/// Home's Mark as a certificate carries it: its `w` and the last version granted to each shard it lists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkEvidence {
    pub w: Version,
    pub last_grant: BTreeMap<ShardId, Version>,
}

impl MarkEvidence {
    /// The newest durable Mark `placement` folded, which must reach `version`: any durable Mark at or above `v` is sound, a later one
    /// lists at least as much (SHARD-v2 §3). Refused Busy `rtdb.shard/incomplete` where none reaches it yet, which a retry finds.
    pub fn of(placement: &ShardPlacement, version: Version) -> Result<Self> {
        let incomplete = || Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "No durable Mark of home reaches the cut's version yet")
            .with_context("version", version.0.into());
        let mark = MarkVector::of_placement(placement).ok_or_else(incomplete)?;
        if mark.w < version {
            return Err(incomplete());
        }
        Ok(Self { w: mark.w, last_grant: mark.last_grant })
    }
}

/// One touched owner's seal in a certificate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerSeal {
    pub shard: ShardId,
    pub epoch: u64,
    /// The version the owner's reader had scanned its stream through when the head was sealed: the seal covers at least this.
    pub frontier: Version,
    pub head: SealedHead,
}

/// The certificate of a read's cut at `version`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CutCertificate {
    pub version: Version,
    pub mark: MarkEvidence,
    pub seals: Vec<OwnerSeal>,
}

fn invalid(message: &'static str) -> Anomaly { Anomaly::from_code(CERTIFICATE_INVALID, message) }

impl CutCertificate {
    /// Checks the cut against the `owners` the read touched, each seal authenticated under its own segment's genesis.
    pub fn verify(&self, owners: &BTreeSet<ShardId>) -> Result<()> {
        self.verify_with(owners, |seal| {
            rtdb_log::writer_seal::WriterSeal::authenticates_exact(&seal.head.seal, seal.head.database, seal.head.lsn)
        })
    }

    /// [`Self::verify`] with `authentic` deciding whether a seal authenticates: the structure of the certificate is checked here, the
    /// signatures by `authentic`.
    pub fn verify_with(&self, owners: &BTreeSet<ShardId>, authentic: impl Fn(&OwnerSeal) -> bool) -> Result<()> {
        if self.mark.w < self.version {
            return Err(invalid("The Mark does not reach the cut's version"));
        }
        let sealed: BTreeSet<ShardId> = self.seals.iter().map(|seal| seal.shard).collect();
        if sealed.len() != self.seals.len() || sealed != *owners {
            return Err(invalid("The certificate holds exactly one seal for each owner the read touched"));
        }
        for seal in &self.seals {
            let owed = self.mark.last_grant.get(&seal.shard).map_or(Version(0), |last| (*last).min(self.version));
            if seal.frontier < owed {
                return Err(invalid("An owner's seal does not reach what the Mark says it owes at the cut"));
            }
            if !authentic(seal) {
                return Err(invalid("An owner's seal does not authenticate"));
            }
        }
        Ok(())
    }
}

impl ShardReads {
    /// `shard`'s evidence at this reader: its epoch, the version scanned through (read before the head is sealed, so the seal covers
    /// at least it), and its signed head where this process can seal one.
    pub async fn owner_evidence(&self, shard: ShardId) -> Result<OwnerEvidence> {
        let reader = self.readers.get(&shard).ok_or_else(|| not_running(shard))?;
        let scanned_through = reader.applied();
        let epoch = reader.epoch();
        let head = match &self.sealer {
            Some(sealer) => sealer.tip_seal(shard).await?,
            None => None,
        };
        Ok(OwnerEvidence { shard, epoch, scanned_through, head })
    }

    /// The certificate of `cut`: home's Mark at or above its version and each owner it holds, sealed. `None` for the cut of one shard,
    /// whose one stream is home's. Refused Busy `rtdb.shard/incomplete` while no Mark reaches the version or an owner cannot seal here.
    pub async fn certificate(&self, cut: &PinnedCut) -> Result<Option<CutCertificate>> {
        if self.placement.is_absent() {
            return Ok(None);
        }
        let version = cut.version();
        let mark = MarkEvidence::of(&self.placement, version)?;
        let mut seals = Vec::new();
        for shard in cut.shards() {
            let evidence = self.owner_evidence(shard).await?;
            let head = evidence.head.ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "No signed head of an owner the cut holds can be sealed here")
                .with_context("shard", shard.0.into()))?;
            seals.push(OwnerSeal { shard, epoch: evidence.epoch, frontier: evidence.scanned_through, head });
        }
        Ok(Some(CutCertificate { version, mark, seals }))
    }
}

/// The owners' sealers of one database: home's log, and the port of each shard that writes a log of its own.
pub struct LogSealers {
    pub home: Arc<dyn crate::HomeLog>,
    pub owns: BTreeMap<ShardId, Arc<crate::OwnLogPort>>,
}

#[async_trait::async_trait]
impl OwnerSealer for LogSealers {
    async fn tip_seal(&self, shard: ShardId) -> Result<Option<SealedHead>> {
        if shard == ShardId::HOME {
            return self.home.tip_seal().await;
        }
        match self.owns.get(&shard) {
            Some(port) => port.tip_seal().await,
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head() -> SealedHead { SealedHead { database: [1; 16], lsn: 9, seal: vec![7] } }

    fn seal(shard: u32, frontier: u64) -> OwnerSeal { OwnerSeal { shard: ShardId(shard), epoch: 1, frontier: Version(frontier), head: head() } }

    fn certificate(w: u64, grants: &[(u32, u64)], seals: Vec<OwnerSeal>) -> CutCertificate {
        CutCertificate {
            version: Version(20),
            mark: MarkEvidence { w: Version(w), last_grant: grants.iter().map(|(shard, v)| (ShardId(*shard), Version(*v))).collect() },
            seals,
        }
    }

    fn owners(shards: &[u32]) -> BTreeSet<ShardId> { shards.iter().map(|shard| ShardId(*shard)).collect() }

    // Fixtures are guesses (unrun): the cut is at 20, home granted shard 1 its last version at 18 and shard 2 at 25.
    #[test]
    fn a_certificate_verifies_when_the_mark_reaches_the_cut_and_every_owner_s_seal_reaches_what_it_owes() {
        let good = certificate(24, &[(1, 18), (2, 25)], vec![seal(0, 20), seal(1, 18), seal(2, 20)]);
        good.verify_with(&owners(&[0, 1, 2]), |_| true).unwrap();
        // Shard 2's last grant is 25, above the cut: its frame must reach min(25, 20) = 20, and 19 does not.
        let behind = certificate(24, &[(1, 18), (2, 25)], vec![seal(0, 20), seal(1, 18), seal(2, 19)]);
        assert_eq!(behind.verify_with(&owners(&[0, 1, 2]), |_| true).unwrap_err().code.name, CERTIFICATE_INVALID.name);
    }

    #[test]
    fn a_certificate_without_a_mark_at_the_cut_a_seal_per_owner_or_an_authentic_seal_is_refused() {
        let touched = owners(&[0, 1]);
        let seals = || vec![seal(0, 20), seal(1, 18)];
        assert!(certificate(24, &[(1, 18)], seals()).verify_with(&touched, |_| true).is_ok());
        assert!(certificate(19, &[(1, 18)], seals()).verify_with(&touched, |_| true).is_err(), "a Mark below the cut proves nothing");
        assert!(certificate(24, &[(1, 18)], vec![seal(0, 20)]).verify_with(&touched, |_| true).is_err(), "an owner with no seal");
        assert!(certificate(24, &[(1, 18)], vec![seal(0, 20), seal(1, 18), seal(1, 18)]).verify_with(&touched, |_| true).is_err(), "a seal twice");
        assert!(certificate(24, &[(1, 18)], vec![seal(0, 20), seal(1, 18), seal(2, 20)]).verify_with(&touched, |_| true).is_err(), "a seal of an owner the read did not touch");
        assert!(certificate(24, &[(1, 18)], seals()).verify_with(&touched, |seal| seal.shard != ShardId(1)).is_err(), "a seal that does not authenticate");
    }

    #[test]
    fn a_seal_that_is_no_writer_seal_does_not_authenticate_under_any_genesis() {
        assert_eq!(certificate(24, &[], vec![seal(0, 20)]).verify(&owners(&[0])).unwrap_err().code.name, CERTIFICATE_INVALID.name);
    }
}
