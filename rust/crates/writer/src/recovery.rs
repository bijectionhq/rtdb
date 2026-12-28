//! Recover one database from its installed root and contiguous committed suffix.
//! Tentative state belongs to this task until the final authority check succeeds.

use bytes::Bytes;
use futures::TryStreamExt;
use rtdb_log::{
    Claim, DurableRoot, Frame, Generation, MutationError, RtdbLog, Settlement, State, StorageRefusal, Writer,
};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use rtdb_value::error::{Anomaly, Result};

/// Opening an image and applying a frame must be private to the returned projection.
/// The projection validates decision and control semantics, including version changes.
#[async_trait::async_trait]
pub trait Projection: Sized + Send {
    async fn load(root: &DurableRoot, store: &Self::Store) -> Result<Bytes>;
    type Store: Sync;
    fn open(database: DatabaseId, through: Lsn, image: Bytes) -> Result<Self>;
    fn cut(&self) -> Cut;
    async fn apply(&mut self, at: Lsn, frame: Frame) -> Result<()>;
}

pub struct Recovered<P> {
    pub writer: Writer,
    pub generation: Generation,
    pub root: DurableRoot,
    pub through: Lsn,
    pub projection: P,
    pub decisions: Vec<Decision>,
}

/// In input order. A lost or unresolved claim never produces a decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    Admitted,
    Excluded,
}

#[derive(Debug)]
pub enum RecoveryError {
    Read(StorageRefusal),
    Mutation(MutationError),
    Image(Anomaly),
    Pending,
    Lost { covered: bool },
}

impl From<StorageRefusal> for RecoveryError {
    fn from(error: StorageRefusal) -> Self { Self::Read(error) }
}

impl From<MutationError> for RecoveryError {
    fn from(error: MutationError) -> Self { Self::Mutation(error) }
}

fn decision(verdict: Settlement) -> std::result::Result<Decision, RecoveryError> {
    match verdict {
        Settlement::Admitted => Ok(Decision::Admitted),
        Settlement::Excluded => Ok(Decision::Excluded),
        Settlement::Undecided => Err(RecoveryError::Pending),
        Settlement::DeclaredLoss { covered } => Err(RecoveryError::Lost { covered }),
    }
}

async fn require_authority(
    log: &dyn RtdbLog, database: DatabaseId, root: &DurableRoot, generation: Generation,
) -> std::result::Result<(), StorageRefusal> {
    if log.durable_root(database).await?.as_ref() != Some(root) {
        return Err(StorageRefusal::Changed);
    }
    if log.state(database).await? != Some(State::Writing(generation)) {
        return Err(StorageRefusal::Fenced);
    }
    Ok(())
}

fn follows(previous: Cut, through: Lsn, at: Lsn, next: Cut) -> bool {
    through.next() == Some(at) && previous.database == next.database && previous.version <= next.version
}

/// The caller retains the original claims across every unsuccessful attempt.
/// The backend fences the previous writer and settles its packets before we sample the replay bound.
pub async fn recover<P: Projection>(
    log: &dyn RtdbLog, database: DatabaseId, store: &P::Store, pending: &[Claim],
) -> std::result::Result<Recovered<P>, RecoveryError> {
    let root = log.durable_root(database).await?.ok_or(StorageRefusal::NotFound)?;
    let mut through = root.cursor().through();
    if root.cursor().database() != database { return Err(StorageRefusal::IntegrityFault.into()); }
    let bytes = P::load(&root, store).await.map_err(RecoveryError::Image)?;
    if !root.matches(&bytes) { return Err(StorageRefusal::IntegrityFault.into()); }
    let mut projection = P::open(database, through, bytes).map_err(RecoveryError::Image)?;
    if projection.cut().database != database { return Err(StorageRefusal::IntegrityFault.into()); }

    let writer = log.open_writer(database).await?;
    if writer.database() != database { return Err(StorageRefusal::IntegrityFault.into()); }
    let mut decisions = Vec::with_capacity(pending.len());
    for claim in pending {
        decisions.push(decision(writer.settle(claim).await?)?);
    }
    let generation = writer.generation();
    require_authority(log, database, &root, generation).await?;
    let tip = log.tip(database).await?;
    if tip < through || pending.iter().zip(&decisions).any(|(claim, outcome)| {
        *outcome == Decision::Admitted && claim.through() > tip
    }) {
        return Err(StorageRefusal::IntegrityFault.into());
    }
    if through < tip {
        let first = through.next().ok_or(StorageRefusal::IntegrityFault)?;
        let mut frames = log.read(database, first, tip)?;
        while let Some((at, frame)) = frames.try_next().await? {
            let cut = frame.cut;
            if at > tip || !follows(projection.cut(), through, at, cut) {
                return Err(StorageRefusal::IntegrityFault.into());
            }
            projection.apply(at, frame).await.map_err(RecoveryError::Image)?;
            if projection.cut() != cut { return Err(StorageRefusal::IntegrityFault.into()); }
            through = at;
        }
        if through != tip { return Err(StorageRefusal::IntegrityFault.into()); }
    }
    require_authority(log, database, &root, generation).await?;
    Ok(Recovered { writer, generation, root, through, projection, decisions })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_counts_controls_and_refuses_gaps_cross_database_or_regressing_frames() {
        let cut = Cut::new([1; 16], 9);
        assert!(follows(cut, Lsn(20), Lsn(21), cut));
        assert!(!follows(cut, Lsn(20), Lsn(22), cut));
        assert!(!follows(cut, Lsn(20), Lsn(21), Cut::new([0; 16], 9)));
        assert!(!follows(cut, Lsn(20), Lsn(21), Cut::new([1; 16], 8)));
        assert!(!follows(cut, Lsn(u64::MAX), Lsn(0), cut));
    }

    #[test]
    fn a_loss_frontier_does_not_settle_the_original_packet() {
        for covered in [true, false] {
            assert!(matches!(decision(Settlement::DeclaredLoss { covered }),
                Err(RecoveryError::Lost { covered: reported }) if reported == covered));
        }
        assert!(matches!(decision(Settlement::Undecided), Err(RecoveryError::Pending)));
        assert_eq!(decision(Settlement::Admitted).unwrap(), Decision::Admitted);
        assert_eq!(decision(Settlement::Excluded).unwrap(), Decision::Excluded);
    }
}

/// The open erases that the certified `image` names, for which its replacement will answer. Refused where the closures that the
/// replacement is born under do not hold one of them: its own files would then hold the erased rows and serve them.
pub fn answered_erases(image: &rtdb_dr_recovery::family_head::recovery::image::CertifiedImage) -> Result<Vec<rtdb_erase_ledger::carried::CarriedErase>> {
    use rtdb_erase_ledger::carried::{ImageErases, Unmasked};

    ImageErases::decode(&image.base().open_erases)?.answered(image.database(), image.closures()).map_err(|Unmasked { issuer, position }| {
        Anomaly::from_code(rtdb_dr_recovery::family_head::recovery::image::RECOVERY_ERASE_UNSEALED, format!(
            "The image names an open erase of {issuer} at version {position} that its family head does not hold, so a replacement would show the erased rows",
        ))
    })
}
