//! The replacement Cell's production [`ReplacementRoot`] (RG-833).
//!
//! A replacement inherits its source's lineage, so the checked image is re-sealed under that lineage and this Cell's
//! units without a logical re-ingest: the writer projects the base closure and the committed suffix into files and a
//! catalog the replacement owns ([`rtdb_writer::DatabaseOpener::import_image`]).
//! Its birth root is the `Imported` kind on `RootBasis::Empty` at position zero, naming the image binding in place of a
//! source keeper checkpoint, which this Cell never holds.
//! The root object goes first, then the parked `Cold` head is created on it; its first writer appends the genesis
//! `SucceedsLoss { lost: source, start: At(point) }` at position one, on the stream aligned at the certified cut.
//! The committed birth digest is the digest of the birth root's bytes, which the head names.

use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::{Head, Refusal, RootBasis, WriteError};
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, birth_object, put_birth_root};
use rtdb_log::{PoolLog, log_error, write_error};
use rtdb_value::error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result};

use super::history::ReplacementRoot;
use super::installer::ReplacementBirth;
use crate::databases::WriterDatabases;

/// Passive Object over this Cell's writer storage domain and its pool's log.
pub struct ImportedRoots {
    databases: Arc<dyn WriterDatabases>,
    log: PoolLog,
}

impl ImportedRoots {
    /// `databases` is the storage domain the replacement's writers open in, and `log` the pool log its head is created in.
    pub fn new(databases: Arc<dyn WriterDatabases>, log: PoolLog) -> Self {
        Self { databases, log }
    }

    /// The replacement's published birth root, if any: the same import's on a retry, refused otherwise.
    async fn published(&self, birth: &ReplacementBirth<'_>) -> Result<Option<ColdImage>> {
        let storage = self.databases.opener();
        let Some(published) = birth_object(storage.store().as_ref(), birth.replacement).await? else { return Ok(None) };
        match published.decode()? {
            ColdRoot::Imported(imported)
                if imported.owner == birth.replacement && imported.lost.is_none() && imported.binding == birth.binding
                    && matches!(published.basis, RootBasis::Empty) => Ok(Some(published)),
            _ => Err(another_birth()),
        }
    }
}

#[async_trait]
impl ReplacementRoot for ImportedRoots {
    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        let ReplacementBirth { source, replacement, point, binding, image, .. } = birth;
        if image.database() != *source || *binding != image.binding(binding.certificate_digest)
            || point.cut != binding.cut || point.filter.is_some()
        {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(), "A replacement root disagrees with its checked image",
            ));
        }
        let storage = self.databases.opener();
        let cold = match self.published(birth).await? {
            Some(published) => published,
            None => {
                if storage.disposed(*replacement).await? {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{replacement} is disposed")));
                }
                let cold = storage.import_image(*replacement, image, binding).await?;
                match put_birth_root(storage.store().as_ref(), *replacement, &cold, None).await {
                    Ok(()) => cold,
                    // A concurrent attempt published first: its root is the birth.
                    Err(error) => self.published(birth).await?.ok_or(error)?,
                }
            }
        };
        let log = self.log.database(*replacement);
        match log.create(cold.root.clone()).await {
            Ok(_) => {}
            Err(WriteError::Definite(Refusal::Exists)) => {
                let observed = log.observe_head().await.map_err(log_error)?;
                if !matches!(&observed.head.value, Head::Cold(head) if head.root == cold.root) {
                    return Err(another_birth());
                }
            }
            Err(error) => return Err(write_error(error)),
        }
        Ok(logkeeper_contract::root_digest(&cold.root))
    }
}

fn another_birth() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The replacement database was born for another regional import")
}
