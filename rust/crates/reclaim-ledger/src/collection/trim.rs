//! The one decision that lets log records, segments and their keys go below a durable root.

use logkeeper_contract::{Checkpoint, DbRef, Lsn, NamedCheckpoint, Refusal, RootFetch};
use rtdb_log::DatabaseLog;
use rtdb_value::error::Result;

use super::CollectionRecords;

/// How the root register protects the checkpoint a trim rests on.
#[derive(Clone, Copy)]
pub enum TrimEvidence<'a> {
    /// A root this log published. The register names its catalog, and its object too once one was sealed.
    Published { catalog: [u8; 32], checkpoint: &'a Checkpoint },
    /// A park's seal, which has no publication of its own. Only its exact sealed object counts.
    Parked(&'a Checkpoint),
}

impl<'a> TrimEvidence<'a> {
    pub fn checkpoint(self) -> &'a Checkpoint {
        match self {
            Self::Published { checkpoint, .. } | Self::Parked(checkpoint) => checkpoint,
        }
    }
}

/// The durable checkpoint that log records are let go below. Only [`CollectionRecords::trim_basis`] makes one, and every
/// puncture, segment drop and residual key sweep takes one, a resumed drop included, so none can outrun recovery.
/// It holds Logkeeper's own permission to reclaim, so one value carries both decisions.
#[derive(Clone)]
pub struct TrimBasis {
    named: NamedCheckpoint,
    through: Lsn,
}

impl TrimBasis {
    pub fn checkpoint(&self) -> &Checkpoint { self.named.checkpoint() }

    pub fn named(&self) -> &NamedCheckpoint { &self.named }

    /// Whether `db`'s records through `through` may go.
    pub fn covers(&self, db: &DbRef, through: Lsn) -> bool {
        self.checkpoint().db.same_database(db) && through <= self.through
    }
}

/// Why a checkpoint is no [`TrimBasis`] now. Every record stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrimRefusal {
    /// The root register does not select the checkpoint's root.
    Unregistered,
    /// A segment between the head and the checkpoint has no readable genesis, so the head cannot name the checkpoint again.
    /// Only a newer root can replace the records.
    Unnamed,
}

impl CollectionRecords<'_> {
    /// Decides whether the log records of `log`'s database may go below a checkpoint. A publication or a park's seal names a
    /// root, but only the register protects its files past the writer epoch that uploaded them, so the register must select
    /// it now. `opened` then opens its object as this database's root and answers the cut that root holds. Last, Logkeeper
    /// verifies the evidence and the root, and finds the checkpoint on the chain that the public head names.
    pub async fn trim_basis(
        &self, log: &DatabaseLog, evidence: TrimEvidence<'_>, roots: &dyn RootFetch,
        opened: impl Future<Output = Result<Lsn>> + Send,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        let register = self.read_root_register(log.database()).await?;
        let checkpoint = evidence.checkpoint();
        let registered = register.is_some_and(|register| match evidence {
            TrimEvidence::Published { catalog, checkpoint } =>
                register.published_image((checkpoint.through.0, catalog), &checkpoint.root).is_some(),
            TrimEvidence::Parked(sealed) => register.selects_seal(sealed),
        });
        if !registered { return Ok(Err(TrimRefusal::Unregistered)); }
        let through = opened.await?.min(checkpoint.through);
        match log.name_checkpoint(checkpoint, roots).await {
            Ok(named) => Ok(Ok(TrimBasis { named, through })),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => Ok(Err(TrimRefusal::Unnamed)),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }
}
