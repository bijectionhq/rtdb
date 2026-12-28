//! Recover one database from its installed root and contiguous committed suffix.
//! Tentative state belongs to this task until the final authority check succeeds.

use bytes::Bytes;
use futures::TryStreamExt;
use rtdb_log::{
    Claim, DurableRoot, Frame, Generation, MutationError, RtdbLog, Settlement, State, StorageRefusal, Writer,
};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};
use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_step;
use replay_step::{extends, owed_tip};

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

/// A disagreement between the root, its image and the log is a fault of the store, and nothing of it is served.
fn intact(holds: bool) -> std::result::Result<(), StorageRefusal> {
    if holds { Ok(()) } else { Err(StorageRefusal::IntegrityFault) }
}

/// Opens the image that `root` names, once its bytes have the digest of the root.
async fn open_image<P: Projection>(
    root: &DurableRoot, database: DatabaseId, store: &P::Store,
) -> std::result::Result<P, RecoveryError> {
    intact(root.cursor().database() == database)?;
    let bytes = P::load(root, store).await.map_err(RecoveryError::Image)?;
    intact(root.matches(&bytes))?;
    let projection = P::open(database, root.cursor().through(), bytes).map_err(RecoveryError::Image)?;
    intact(projection.cut().database == database)?;
    Ok(projection)
}

/// The decision of each claim in input order, and the position that the log must hold for them and for `root`.
async fn settle_claims(
    writer: &Writer, pending: &[Claim], root: Lsn,
) -> std::result::Result<(Vec<Decision>, Lsn), RecoveryError> {
    let mut decisions = Vec::with_capacity(pending.len());
    let mut owed = root.0;
    for claim in pending {
        let settled = decision(writer.settle(claim).await?)?;
        owed = owed_tip(owed, settled == Decision::Admitted, claim.through().0);
        decisions.push(settled);
    }
    Ok((decisions, Lsn(owed)))
}

/// Applies every frame after `through` up to `tip`, which is at or past it.
async fn replay<P: Projection>(
    log: &dyn RtdbLog, database: DatabaseId, projection: &mut P, mut through: Lsn, tip: Lsn,
) -> std::result::Result<(), RecoveryError> {
    if through == tip { return Ok(()); }
    let first = through.next().ok_or(StorageRefusal::IntegrityFault)?;
    let mut frames = log.read(database, first, tip)?;
    while let Some((at, frame)) = frames.try_next().await? {
        let (held, cut) = (projection.cut(), frame.cut);
        intact(extends(held.database == cut.database, held.version.0, cut.version.0, through.0, at.0, tip.0))?;
        projection.apply(at, frame).await.map_err(RecoveryError::Image)?;
        intact(projection.cut() == cut)?;
        through = at;
    }
    intact(through == tip)?;
    Ok(())
}

/// The caller retains the original claims across every unsuccessful attempt.
/// The backend fences the previous writer and settles its packets before we sample the replay bound.
pub async fn recover<P: Projection>(
    log: &dyn RtdbLog, database: DatabaseId, store: &P::Store, pending: &[Claim],
) -> std::result::Result<Recovered<P>, RecoveryError> {
    let root = log.durable_root(database).await?.ok_or(StorageRefusal::NotFound)?;
    let mut projection = open_image::<P>(&root, database, store).await?;

    let writer = log.open_writer(database).await?;
    intact(writer.database() == database)?;
    let through = root.cursor().through();
    let (decisions, owed) = settle_claims(&writer, pending, through).await?;
    let generation = writer.generation();
    require_authority(log, database, &root, generation).await?;
    let tip = log.tip(database).await?;
    intact(owed <= tip)?;
    replay(log, database, &mut projection, through, tip).await?;
    require_authority(log, database, &root, generation).await?;
    Ok(Recovered { writer, generation, root, through: tip, projection, decisions })
}

#[cfg(test)]
mod tests {
    use super::*;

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
