//! The one decision that lets log records, segments and their keys go below a durable root.

use logkeeper_contract::{Checkpoint, DbRef, Lsn};
use rtdb_value::error::Result;
use uuid::Uuid;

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
#[derive(Clone)]
pub struct TrimBasis {
    checkpoint: Checkpoint,
    through: Lsn,
}

impl TrimBasis {
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    /// Whether `db`'s records through `through` may go.
    pub fn covers(&self, db: &DbRef, through: Lsn) -> bool {
        self.checkpoint.db.same_database(db) && through <= self.through
    }
}

impl CollectionRecords<'_> {
    /// Decides whether `database`'s log records may go below a checkpoint. A publication or a park's seal names a root,
    /// but only the register protects its files past the writer epoch that uploaded them, so the register must select it
    /// now, and `None` keeps every record until it does. `opened` then opens its object as this database's root and answers
    /// the cut that root holds.
    pub async fn trim_basis(
        &self, database: Uuid, evidence: TrimEvidence<'_>, opened: impl Future<Output = Result<Lsn>> + Send,
    ) -> Result<Option<TrimBasis>> {
        let register = self.read_root_register(database).await?;
        let checkpoint = evidence.checkpoint();
        let registered = register.is_some_and(|register| match evidence {
            TrimEvidence::Published { catalog, checkpoint } =>
                register.published_image((checkpoint.through.0, catalog), &checkpoint.root).is_some(),
            TrimEvidence::Parked(sealed) => register.selects_seal(sealed),
        });
        if !registered { return Ok(None); }
        let through = opened.await?.min(checkpoint.through);
        Ok(Some(TrimBasis { checkpoint: checkpoint.clone(), through }))
    }
}
