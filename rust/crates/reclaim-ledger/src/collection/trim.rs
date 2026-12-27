//! Joins the two decisions that let log records, segments and their keys go below a durable root.
//! [`super::basis`] decides the register's. Logkeeper's names the checkpoint on the public chain.

use logkeeper_contract::Refusal;
use rtdb_log::{DatabaseLog, ProvenRoot, TrimBasis, proven_root::RootReadBack};
use rtdb_value::error::{Anomaly, Result};

use super::{CollectionRecords, basis::TrimEvidence};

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
    /// it now. `roots` then reads its object back as this database's root, whose digest, position and chain must be the
    /// checkpoint's. Last, Logkeeper verifies the evidence and finds the checkpoint on the chain that the public head names.
    /// It never reads the root. Nothing else makes a [`TrimBasis`], and no log record goes without one while its log is open.
    pub async fn trim_basis(
        &self, log: &DatabaseLog, evidence: TrimEvidence, roots: &dyn RootReadBack,
        unheld: &dyn logkeeper_contract::UnheldSource,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        let register = self.read_root_register(log.database()).await?;
        let Some(selected) = register.and_then(|register| register.select(evidence)) else {
            return Ok(Err(TrimRefusal::Unregistered));
        };
        let root = ProvenRoot::of_checkpoint(roots, selected.checkpoint()).await.map_err(rtdb_log::log_error)?;
        let cut = selected.basis(root.cut().through).ok_or_else(|| Anomaly::from_code(
            crate::errors::ROOT_REGISTRY, "The object of the checkpoint that replaces these records holds another cut",
        ))?;
        match log.confirm_trim(cut, &root, unheld).await {
            Ok(basis) => Ok(Ok(basis)),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => Ok(Err(TrimRefusal::Unnamed)),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }
}
