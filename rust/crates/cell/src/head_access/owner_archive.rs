//! Passive certified owner pages over a checked Home opening.

use std::sync::Arc;

use logkeeper_contract::{Head, PoolId};
use rtdb_database::{DatabaseHandle, ReadAdmission, read_capture::CapturedHead, read_files::DatabaseFiles};
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{
    certificate::{Invalid, ReadKind, SealedFrame, Selection, SingleLogTimeWitness, VerifiedOwnerPage},
    evidence::PlacedEvidence,
};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_value::{cell::CellRange, coord::Version, error::Result, timestamp::Timestamp};
use rtdb_writer::{
    DatabaseOpener, WriterHandle,
    cut_evidence::{CertifiedHomePage, HomeArchive, owner_certificate_required, single_log_scope_owner},
};
use uuid::Uuid;

use super::{IdleBeacon, Pool};

/// A certified archive page, or the boundary that must be delivered on its own.
pub enum ArchiveOwnerCut {
    Page { certificate: ArchiveOwnerCertificate, owner: VerifiedOwnerPage },
    Boundary(PlacedEvidence),
}

/// The retained cut used to open an owner head and resolve its cursor time.
pub struct ArchiveOwnerCertificate(Certificate);

enum Certificate {
    SingleLog { version: u64, frame: Box<SealedFrame>, witness: Option<SingleLogTimeWitness> },
    FromPlaced(rtdb_shard::ArchiveOwnerCertificate),
}

pub enum ArchiveOwnerProof<'a> {
    SingleLog { frame: &'a SealedFrame, witness: Option<&'a SingleLogTimeWitness> },
    /// The placed certificate and time witness, both carried opaque to the transport edge.
    Placed { certificate: PlacedEvidence, witness: Option<PlacedEvidence> },
}

impl ArchiveOwnerCertificate {
    pub fn version(&self) -> u64 {
        match &self.0 {
            Certificate::SingleLog { version, .. } => *version,
            Certificate::FromPlaced(certificate) => certificate.version(),
        }
    }

    pub fn owner_database(&self, owner: ShardId) -> Option<Uuid> {
        match &self.0 {
            Certificate::SingleLog { frame, .. } =>
                (owner == ShardId::HOME).then(|| Uuid::from_u128(frame.genesis.db.db.0)),
            Certificate::FromPlaced(certificate) => certificate.owner_database(owner),
        }
    }

    /// The page's proof, its placed certificate carried opaque to the transport edge.
    pub fn proof(&self) -> Result<ArchiveOwnerProof<'_>> {
        Ok(match &self.0 {
            Certificate::SingleLog { frame, witness, .. }
            | Certificate::FromPlaced(rtdb_shard::ArchiveOwnerCertificate::SingleLog { frame, witness, .. }) =>
                ArchiveOwnerProof::SingleLog { frame, witness: witness.as_ref() },
            Certificate::FromPlaced(rtdb_shard::ArchiveOwnerCertificate::Placed { certificate, witness }) =>
                ArchiveOwnerProof::Placed {
                    certificate: certificate.evidence().map_err(Invalid::anomaly)?,
                    witness: witness.as_ref().map(|witness| witness.evidence()).transpose().map_err(Invalid::anomaly)?,
                },
        })
    }
}

/// A passively opened Home and the retained sealed streams used for an owner archive.
pub struct OwnerArchive {
    pub(super) home: CapturedHead,
    pub(super) home_pool: Pool,
    pub(super) applied: Version,
    pub(super) stream: Arc<WriterHandle>,
    pub(super) handle: DatabaseHandle,
    pub(super) opener: DatabaseOpener,
    pub(super) streams: ArchiveStreams,
    pub(super) admission: ReadAdmission,
    pub(super) floor: RestorableFloor,
    pub(super) terminal: bool,
    pub(super) idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

pub(super) enum ArchiveStreams {
    SingleLog(HomeArchive),
    Placed(Arc<rtdb_shard::LogShardDatabases>),
}

impl ArchiveStreams {
    fn placed(&self, through: Version) -> Result<&rtdb_shard::LogShardDatabases> {
        match self {
            Self::Placed(databases) => Ok(databases),
            Self::SingleLog(_) => Err(owner_certificate_required(through)),
        }
    }
}

/// A scope's owner stream and the observed version of its installed head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveOwner {
    pub shard: ShardId,
    pub database: Uuid,
    pub pool: PoolId,
    pub installed_head: Option<u64>,
}

impl OwnerArchive {
    pub fn home(&self) -> &CapturedHead { &self.home }

    pub fn read_tokens(&self) -> rtdb_database::read_tokens::ReadTokens { self.handle.read_tokens() }

    pub async fn current_counter_owner(&self, owner: ShardId, database: Uuid) -> Result<CapturedHead> {
        let home = self.home.state();
        let head = match &self.streams {
            ArchiveStreams::SingleLog(archive) => {
                if owner != ShardId::HOME || database != archive.log().database() {
                    return Err(owner_certificate_required(home.cut().basis.version()));
                }
                home.clone()
            }
            ArchiveStreams::Placed(databases) => databases.fold_feed_owner(&self.opener, home, owner, database).await?,
        };
        Ok(self.admit_owner(head))
    }

    pub fn files(&self) -> DatabaseFiles { self.handle.files() }

    pub fn floor(&self) -> RestorableFloor { self.floor }

    pub fn terminal(&self) -> bool { self.terminal }

    pub async fn certify(
        &self, after: Version, through: Version, selection: &Selection, hint: Option<ShardId>, partial: bool,
    ) -> Result<ArchiveOwnerCut> {
        let home = self.home.state();
        let databases = match &self.streams {
            ArchiveStreams::SingleLog(archive) => {
                let CertifiedHomePage { version, frame, witness, owner } =
                    archive.certify(home, self.applied, after, through, selection, hint, partial).await?;
                let certificate = ArchiveOwnerCertificate(Certificate::SingleLog { version: version.0, frame: Box::new(frame), witness });
                return Ok(ArchiveOwnerCut::Page { certificate, owner });
            }
            ArchiveStreams::Placed(databases) => databases,
        };
        let cut = databases.certify_archive_owner_page(home, after, through, selection, hint, partial).await?;
        Ok(match cut {
            rtdb_shard::ArchiveOwnerCut::Page { certificate, owner } => {
                ArchiveOwnerCut::Page { certificate: ArchiveOwnerCertificate(Certificate::FromPlaced(certificate)), owner }
            }
            rtdb_shard::ArchiveOwnerCut::Boundary(certificate) =>
                ArchiveOwnerCut::Boundary(certificate.evidence().map_err(Invalid::anomaly)?),
        })
    }

    pub async fn certify_feed(&self, version: Version, selection: &Selection, kind: &ReadKind) -> Result<PlacedEvidence> {
        self.streams.placed(version)?.certify_archive_feed(self.home.state(), version, selection, kind)
            .await?.evidence().map_err(Invalid::anomaly)
    }

    pub async fn owner_head(&self, cut: &ArchiveOwnerCertificate, owner: ShardId) -> Result<CapturedHead> {
        let home = self.home.state();
        let head = match &cut.0 {
            Certificate::SingleLog { version, .. } => {
                if owner != ShardId::HOME { return Err(owner_certificate_required(Version(*version))); }
                home.clone()
            }
            Certificate::FromPlaced(placed) => self.streams.placed(Version(cut.version()))?
                .archive_owner_head(&self.opener, home, placed, owner).await?,
        };
        Ok(self.admit_owner(head))
    }

    /// The owner stream for this logical database and its installed physical location.
    pub async fn live_owner(&self, after: Version, cells: &CellRange) -> Result<LiveOwner> {
        let (shard, database, pool, installed_head) = match &self.streams {
            ArchiveStreams::SingleLog(archive) => {
                let owner = single_log_scope_owner(cells, None)?;
                let log = archive.log();
                let head = log.head().await.map_err(rtdb_log::log_anomaly)?;
                rtdb_log::checked_head(log, &head.value)?;
                let installed = matches!(head.value, Head::Hot { .. }).then_some(head.version.0);
                (owner, log.database(), head.pool, installed)
            }
            ArchiveStreams::Placed(databases) => {
                let (owner, database) = databases.live_owner_stream(self.home.state(), after, cells)?;
                let (pool, installed) = databases.owner_feed_location(database).await?;
                (owner, database, pool, installed)
            }
        };
        Ok(LiveOwner { shard, database, pool, installed_head })
    }

    pub async fn live_owner_head(&self, owner: &LiveOwner) -> Result<CapturedHead> {
        self.current_counter_owner(owner.shard, owner.database).await
    }

    pub async fn cursor_time(
        &self, cut: &ArchiveOwnerCertificate, owner: ShardId, through: Version,
    ) -> Result<Option<Timestamp>> {
        match &cut.0 {
            Certificate::SingleLog { .. }
            | Certificate::FromPlaced(rtdb_shard::ArchiveOwnerCertificate::SingleLog { .. }) =>
                rtdb_fold_persisted::persisted::recorded_time(self.home.state(), &self.opener.buffers(), through).await,
            Certificate::FromPlaced(rtdb_shard::ArchiveOwnerCertificate::Placed { certificate: cut, .. }) =>
                self.streams.placed(through)?.archive_owner_cursor_time(self.home.state(), cut, owner, through).await,
        }
    }

    fn admit_owner(&self, head: HeadState) -> CapturedHead {
        self.admission.admit_owner(&CapturedHead::from(head))
    }

    pub async fn check_family_closure(&self) -> Result<()> {
        self.handle.require_current_family(&rtdb_database::read_progress::InflightBasis::of(&self.home)).await
    }
}
