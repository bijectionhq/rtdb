//! Checked owner reads and settling for a retained family member.

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{head::HeadState, history::DbHead};
use rtdb_log::segment_log::SegmentLog;
use rtdb_unit_store::crypt::lineage::hold_fence::{self, FenceInstance};
use rtdb_value::{coord::Version, error::Result};

use super::{AuthenticatedOpening, DatabaseRuntimes};
use crate::erasure::FamilyCapture;

#[async_trait]
pub trait FamilyHold: Send + Sync {
    /// The owners of a placed family member, settled for a fence instance and read certified at the member's capture cut,
    /// with every owner of its retained window that left the placement (§2.10-H.3, H.13.2, H.14, H.19 U11). `home` is the
    /// member's head at its settled Home position `end`.
    async fn family_hold_owner_heads(
        &self, capture: &FamilyCapture, log: &SegmentLog, home: &HeadState, end: Lsn,
        instance: &FenceInstance,
    ) -> Result<Vec<HeadState>>;

    /// The owners of a family member's placed incarnation that its restore at `restore_at` undid, read certified at the cut below
    /// that restore; `before` is the member's root at `through`, the newest below the restore (§2.10-H.3, H.19 G10).
    async fn family_hold_undone_owner_heads(
        &self, capture: &FamilyCapture, log: &SegmentLog, before: &HeadState, through: Lsn,
        restore_at: Version,
    ) -> Result<Vec<HeadState>>;

    /// Settles every owner stream of a placed family member for a fence instance (§2.10-H.15.2, H.16).
    async fn family_hold_settle_owners(
        &self, capture: &FamilyCapture, log: &SegmentLog, home: &HeadState,
        instance: &FenceInstance,
    ) -> Result<()>;

    /// The placed issuer's owners of its retained window that left the placement by `home`'s cut, each read certified at the end
    /// of its tenure, or through the receiver of the merge that retired it (§2.10-H.2.4, H.14, H.15.0): the immutable givers a
    /// hold captures before its allocation. HT is checked first. Its live owners are read at the grant, under its X1 holds.
    async fn family_hold_giver_heads(
        &self, capture: &FamilyCapture, log: &SegmentLog, home: &HeadState,
    ) -> Result<Vec<HeadState>>;

}

impl DatabaseRuntimes {
    pub(crate) fn family_hold(&self, head: &DbHead) -> Result<&'static dyn FamilyHold> {
        self.select(&AuthenticatedOpening::from_head(head.head().basis.database_id(), head))
            .and_then(|factory| factory.family_hold())
            .ok_or_else(hold_fence::fenced)
    }
}
