//! Joins the two decisions that let log records, segments and their keys go below a durable root.
//! [`super::basis`] decides the register's. Logkeeper's names the checkpoint on the public chain.

use logkeeper_contract::{Checkpoint, DbRef, Lsn, NamedCheckpoint, Refusal, RootFetch};
use rtdb_log::DatabaseLog;
use rtdb_value::error::Result;

use super::{CollectionRecords, basis::{TrimCut, TrimEvidence}};

/// The durable checkpoint that log records are let go below. Only [`CollectionRecords::trim_basis`] makes one, and every
/// puncture, segment drop and residual key sweep takes one, a resumed drop included, so none can outrun recovery.
/// It holds Logkeeper's own permission to reclaim, so one value carries both decisions.
#[derive(Clone)]
pub struct TrimBasis {
    cut: TrimCut,
    named: NamedCheckpoint,
}

impl TrimBasis {
    pub fn checkpoint(&self) -> &Checkpoint { self.named.checkpoint() }

    pub fn named(&self) -> &NamedCheckpoint { &self.named }

    /// Whether `db`'s records through `through` may go.
    pub fn covers(&self, db: &DbRef, through: Lsn) -> bool { self.cut.covers(db, through) }

    /// The last position at or below `most` whose record may go.
    pub fn limit(&self, most: Lsn) -> Lsn { self.cut.limit(most) }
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
        &self, log: &DatabaseLog, evidence: TrimEvidence, roots: &dyn RootFetch,
        opened: impl Future<Output = Result<Lsn>> + Send,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        let register = self.read_root_register(log.database()).await?;
        let Some(selected) = register.and_then(|register| register.select(evidence)) else {
            return Ok(Err(TrimRefusal::Unregistered));
        };
        let cut = selected.basis(opened.await?);
        match log.name_checkpoint(cut.checkpoint(), roots).await {
            Ok(named) => Ok(Ok(TrimBasis { cut, named })),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => Ok(Err(TrimRefusal::Unnamed)),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }
}
