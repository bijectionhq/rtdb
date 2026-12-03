//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same incarnation: its journal, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone; a fork of the head before it, which `keep_undone` takes, can be read afterwards.

use rtdb_format::journal::Record;
use rtdb_lineage::{Digest, Inc};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::MultiDatabase;

/// What [`MultiDatabase::restore_to`] did: the time the database now reads as of, the root announced through `at`
/// that the restore started from, whose top-page digest is `root`, and the fork child that keeps the head from before
/// the restore. A restore at the head's own time changes nothing and reports that time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: Digest,
    pub kept: Option<Uuid>,
}

impl MultiDatabase {
    /// Restores this database in place to system time `time` in its restorable range.
    ///
    /// The holder flushes and announces its head, pins that root for a fork child when `keep_undone`, and then appends
    /// `Restored`: from that record on, every batch after `time` reads as never written, at the head and in any as-of
    /// read between `time` and the restore, and writes go on above it.
    /// Erases are never undone, and descendants keep receiving this database's erasure notices.
    /// It fences itself: it appends under the holder's own tenure, so a holder whose tenure has moved on is refused
    /// before any effect, and it holds the database for the whole restore, so no write interleaves with it. It needs
    /// the writer, so the caller seals the tenure after it, not before.
    /// The kept child's id is derived from the database, the root and `time`, so a retry pins the same child.
    /// Refuses `rtdb/basis-retired` outside [`MultiDatabase::restorable_range`], and `rtdb/restore-unflushed` (Busy)
    /// when rows remain above the flushed head.
    pub async fn restore_to(&mut self, time: Timestamp, keep_undone: bool) -> Result<Restored> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            let point = self.fork_point(time).await?;
            let kept = match keep_undone {
                true => {
                    let child = kept_id(self.options.database, point.root, time);
                    self.fork(Inc(child), point.at).await?;
                    Some(child)
                }
                false => None,
            };
            let restored = Restored { cap: time, at: point.at, root: point.root, kept };
            let Some(cap) = point.cap else { return Ok(restored) };
            let head = self.state().transactions.head().clone();
            if head.cut().basis.position() > point.at || !head.live().is_empty() {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/restore-unflushed",
                    "Rows remain above the restore's flush; restore again"));
            }
            let position = crate::head::batch_at(&head, &self.options.buffers, cap).await?;
            self.append_control(tenure, Record::Restored { cap: cap.0, position, at: point.at, root: point.root, kept }).await?;
            // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
            if let Err(error) = self.announce_catalog(tenure).await {
                tracing::warn!(code = %error.code, "The announce after a restore did not finish; the next flush announces the caps");
            }
            Ok(restored)
        }).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Option<Restored> {
        self.state().transactions.head().meta.restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root, kept: restore.kept.map(Uuid::from_bytes),
        })
    }
}

fn kept_id(database: Uuid, root: Digest, time: Timestamp) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.restore-kept.v1");
    hash.update(database.as_bytes());
    hash.update(root);
    hash.update(time.0.to_be_bytes());
    let digest: [u8; 32] = hash.finalize().into();
    Uuid::from_bytes(digest[..16].try_into().expect("sixteen bytes"))
}
