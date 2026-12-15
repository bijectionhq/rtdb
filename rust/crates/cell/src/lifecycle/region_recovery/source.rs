//! The source Cell's production [`ImageSource`]: one database's plaintext history at exactly its barrier cut.
//!
//! The writer's durable export supplies the catalog closure and the committed suffix (`rtdb_writer::image_export`),
//! refusing a cut whose record another writer tenure wrote than the barrier names, and
//! this Cell's Control birth record supplies the database's immutable birth facts, and this Cell's signed founder
//! entry for the family supplies the stale-work bound a partner Cell re-establishes for the inherited family.
//! The witness-backed [`CaptureBinding`] supplies the family revision, live bucket, writer tenure signer and the issuer
//! marks and retirement effects the base closure reflects.

use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_cell_records::records::{ControlRecords, DatabaseClass};
use rtdb_crypto::Signer;
use rtdb_database::serving::AttachmentAccess;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::{
    FamilyHead, HeadIdentity,
    recovery::{
        Bucket, IssuerMark,
        cell::BarrierDatabase,
        image::{FounderBound, ImageAccess, ImageBase, ImageBirth, ImageCapture, ImageClass},
    },
};
use rtdb_log::database_scope::PoolLog;
use rtdb_store::register::{Cell, Db};
use rtdb_tx::founder_authority::StaleWorkBound;
use rtdb_value::{coord::WriterEpoch, error::{Anomaly, Kind, NotFoundKind, Result}};
use rtdb_writer::image_export::{ExportCut, ExportedHistory};
use uuid::Uuid;

use super::shipping::{ImageSource, SourceCapture};
use crate::databases::WriterDatabases;

/// The witness-backed authority one database cut is certified under.
#[async_trait]
pub trait CaptureBinding: Send + Sync {
    /// The family revision, the live bucket generation covering the cut's recorded time, the signer of the writer
    /// tenure holding the cut, and the issuer marks and retirement effects the root at `base` reflects.
    async fn bind(&self, cell: &str, at: &BarrierDatabase, base: u64) -> Result<CaptureAuthority>;
}

pub struct CaptureAuthority {
    pub family: Arc<FamilyHead>,
    pub writer: Arc<dyn Signer>,
    pub bucket: Bucket,
    pub certified: HeadIdentity,
    /// Strictly ordered by issuer.
    pub issuer_marks: Vec<IssuerMark>,
    /// Strictly ordered.
    pub retired_effects: Vec<[u8; 32]>,
}

/// Passive Object: captures each barrier database from durable state, never from the serving writer's head.
pub struct WriterImageSource {
    cell: Cell,
    logs: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
    binding: Arc<dyn CaptureBinding>,
}

impl WriterImageSource {
    pub fn new(
        cell: Cell, logs: PoolLog, databases: Arc<dyn WriterDatabases>, records: ControlRecords,
        binding: Arc<dyn CaptureBinding>,
    ) -> Self {
        Self { cell, logs, databases, records, binding }
    }

    /// The source database's immutable birth facts, as this Cell's Control birth record holds them.
    async fn birth(&self, database: Uuid) -> Result<ImageBirth> {
        let binding = self.records.binding(&self.cell, Db(database)).await?
            .ok_or_else(|| fault("A barrier database has no birth record in its Cell"))?;
        let realm = CellName::try_from(self.cell.as_str().to_owned())?;
        let access = match binding.access {
            AttachmentAccess::Open => ImageAccess::Open,
            AttachmentAccess::Closed => ImageAccess::Closed,
            AttachmentAccess::Restricted { realm: named, identities, ceilings } => {
                if named != realm {
                    return Err(fault("A birth record names another Cell's realm"));
                }
                ImageAccess::Restricted { identities, ceilings }
            }
        };
        let class = match binding.birth.class {
            DatabaseClass::Data => ImageClass::Data,
            DatabaseClass::Ledger => ImageClass::Ledger,
        };
        Ok(ImageBirth { realm, class, access })
    }

    /// The family founder's stale-work bound under this Cell's verified founder entry, by the witness-certified founder.
    async fn founder(&self, founder: Uuid) -> Result<FounderBound> {
        match self.records.founder_authority(&self.cell, Db(founder)).await {
            Ok(authority) => Ok(match authority.stale_work_bound() {
                StaleWorkBound::Undeclared => FounderBound::Undeclared,
                StaleWorkBound::Declared(micros) => FounderBound::Declared(micros),
            }),
            Err(error) if error.is(&Kind::NotFound(NotFoundKind::FounderUndeclared)) => Ok(FounderBound::Unregistered),
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl ImageSource for WriterImageSource {
    async fn capture(&self, cell: &str, at: &BarrierDatabase) -> Result<SourceCapture> {
        if cell != self.cell.as_str() {
            return Err(fault("The image source captures only its own Cell's databases"));
        }
        let log = self.logs.database(at.database);
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        let cut = ExportCut {
            position: Lsn(at.position), recorded_time: at.recorded_time, writer_epoch: WriterEpoch(at.writer_epoch.get()),
        };
        let ExportedHistory { base, suffix } = self.databases.opener().export_image(log, head, cut).await?;
        let birth = self.birth(at.database).await?;
        let CaptureAuthority { family, writer, bucket, certified, issuer_marks, retired_effects } =
            self.binding.bind(cell, at, base.position).await?;
        let founder = self.founder(bucket.founder).await?;
        let base = ImageBase {
            database: at.database,
            position: base.position,
            cut: base.cut,
            issuer_marks,
            retired_effects,
            catalog_root: base.catalog_root,
            root_publish: base.root_publish,
            units: base.units,
            birth,
            founder,
        };
        let image = ImageCapture { bucket, writer_epoch: at.writer_epoch, certified, base, suffix };
        Ok(SourceCapture { family, writer, image })
    }
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}
