//! Passive certified owner pages over a checked Home opening.

use std::sync::Arc;

use crate::cut_views::CutView;
use crate::observed::{LogPlace, Observed};
use rtdb_cell_registers::{pool_logs::ScopedLog, records::ControlRecords};
use rtdb_database::delivery::cleared::Cleared;
use rtdb_adapter_feeds::{read_capture::{CapturedHead, UnopenedHead}, read_files::DatabaseFiles};
use rtdb_frame_evidence::certificate::{SealedFrame, Selection, SingleLogTimeWitness, VerifiedOwnerPage};
use rtdb_fold_persisted::restorable_floor::RestorableFloor;
use rtdb_store::register::{Cell, Db};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_domain::{cell::CellRange, placement::PoolId};
use rtdb_writer::{
    DatabaseOpener,
    cut_evidence::{CertifiedHomePage, HOME_OWNER, HomeArchive, owner_certificate_required, single_log_scope_owner},
};
use uuid::Uuid;

use super::{IdleBeacon, Pool, head_access_step};

pub struct ArchiveOwnerCut {
    pub certificate: ArchiveOwnerCertificate,
    pub owner: VerifiedOwnerPage,
}

/// The retained cut used to open the owner head and resolve its cursor time.
pub struct ArchiveOwnerCertificate {
    version: u64,
    database: Uuid,
    frame: Box<SealedFrame>,
    witness: Option<SingleLogTimeWitness>,
}

pub struct ArchiveOwnerProof<'a> {
    pub frame: &'a SealedFrame,
    pub witness: Option<&'a SingleLogTimeWitness>,
}

impl ArchiveOwnerCertificate {
    pub fn version(&self) -> u64 { self.version }

    pub fn owner_database(&self, owner: u32) -> Option<Uuid> {
        head_access_step::archive_owner(owner, HOME_OWNER).then_some(self.database)
    }

    pub fn proof(&self) -> ArchiveOwnerProof<'_> {
        ArchiveOwnerProof { frame: &self.frame, witness: self.witness.as_ref() }
    }
}

/// A passively opened Home and its retained packets, read through one cut view held for the archive's life.
pub struct OwnerArchive {
    pub(super) home: CapturedHead,
    pub(super) home_pool: Pool,
    pub(super) applied: Version,
    pub(super) view: CutView,
    pub(super) opener: DatabaseOpener,
    pub(super) archive: HomeArchive,
    pub(super) log: ScopedLog,
    pub(super) records: ControlRecords,
    pub(super) cell: Cell,
    pub(super) database: Uuid,
    pub(super) floor: RestorableFloor,
    pub(super) terminal: bool,
    pub(super) idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

/// The scope's owner, and the observed version of its standing while a writer has its log.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveOwner {
    pub ordinal: u32,
    pub database: Uuid,
    pub pool: PoolId,
    pub installed_head: Option<u64>,
}

impl OwnerArchive {
    pub fn home(&self) -> &CapturedHead { &self.home }

    pub fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens { self.view.handle().read_tokens() }

    pub async fn current_counter_owner(&self, owner: u32, database: Uuid) -> Result<CapturedHead> {
        if !head_access_step::counter_owner(owner, HOME_OWNER, database.as_u128(), self.database.as_u128()) {
            return Err(owner_certificate_required(self.home.cut().basis.version()));
        }
        Ok(self.view.admission().admit_owner(&UnopenedHead::from(&self.home)))
    }

    pub fn files(&self) -> DatabaseFiles { self.view.handle().files() }

    pub fn floor(&self) -> RestorableFloor { self.floor }

    pub fn terminal(&self) -> bool { self.terminal }

    pub async fn certify(
        &self, after: Version, through: Version, selection: &Selection, hint: Option<u32>, partial: bool,
    ) -> Result<ArchiveOwnerCut> {
        let CertifiedHomePage { version, frame, witness, owner } =
            self.archive.certify(self.home.state(), self.applied, after, through, selection, hint, partial).await?;
        let certificate = ArchiveOwnerCertificate { version: version.0, database: self.database, frame: Box::new(frame), witness };
        Ok(ArchiveOwnerCut { certificate, owner })
    }

    pub async fn owner_head(&self, cut: &ArchiveOwnerCertificate, owner: u32) -> Result<CapturedHead> {
        if !head_access_step::archive_owner(owner, HOME_OWNER) {
            return Err(owner_certificate_required(Version(cut.version)));
        }
        Ok(self.view.admission().admit_owner(&UnopenedHead::from(&self.home)))
    }

    pub async fn live_owner(&self, cells: &CellRange) -> Result<LiveOwner> {
        let ordinal = single_log_scope_owner(cells, None)?;
        let observed = Observed::read(&self.records, &self.cell, &self.log, Db(self.database)).await?.ok_or_else(rtdb_log::no_head)?;
        if observed.left() {
            return Err(self.records.departure(&self.cell, &self.home_pool, observed.db, observed.life()).await?.refusal());
        }
        let installed_head = head_access_step::installed_owner_head(matches!(observed.log, LogPlace::Writing(_)), observed.version());
        Ok(LiveOwner { ordinal, database: self.database, pool: self.log.scope.pool.clone(), installed_head })
    }

    pub async fn live_owner_head(&self, owner: &LiveOwner) -> Result<CapturedHead> {
        self.current_counter_owner(owner.ordinal, owner.database).await
    }

    pub async fn cursor_time(&self, through: Version) -> Result<Option<Timestamp>> {
        rtdb_fold_persisted::persisted::surviving_data_time(self.home.state(), &self.opener.buffers(), through).await
    }

    /// Clears a page read from this archive once the home's family is rechecked.
    pub async fn clear_family<T>(&self, page: T) -> Result<Cleared<T>> {
        self.view.handle().clear_family(&rtdb_database::read_progress::InflightBasis::of(&self.home), page).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_matching_home_ordinal_cannot_substitute_for_the_recorded_database() {
        let db = Uuid::from_u128((1u128 << 100) | 7);
        let other = Uuid::from_u128(7);
        assert!(head_access_step::counter_owner(HOME_OWNER, HOME_OWNER, db.as_u128(), db.as_u128()));
        assert!(!head_access_step::counter_owner(HOME_OWNER, HOME_OWNER, other.as_u128(), db.as_u128()));
        assert!(!head_access_step::counter_owner(1, HOME_OWNER, db.as_u128(), db.as_u128()));
        assert!(!head_access_step::archive_owner(1, HOME_OWNER));
        assert_eq!(head_access_step::installed_owner_head(false, 7), None);
        assert_eq!(head_access_step::installed_owner_head(true, 0), Some(0));
    }
}
