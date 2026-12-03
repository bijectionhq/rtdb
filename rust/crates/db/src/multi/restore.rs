//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same incarnation: its journal, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone; a fork of the head before it, which `keep_undone` takes, can be read afterwards.

use rtdb_format::journal::{KeptFork, Record};
use rtdb_index::fold_meta::{FoldMetaEffect, PinnedRoot};
use rtdb_lineage::Digest;
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::MultiDatabase;

/// What [`MultiDatabase::restore_to`] did: the time the database now reads as of, the root announced through `at`
/// that the restore started from, whose top-page digest is `root`, and the fork that keeps the head from before the
/// restore, with the name the control plane binds it to. A restore at the head's own time changes nothing, keeps
/// nothing and reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: Digest,
    pub kept: Option<KeptFork>,
}

impl MultiDatabase {
    /// Restores this database in place to system time `time` in its restorable range.
    ///
    /// The holder flushes and announces its head and then appends `Restored`: from that record on, every batch after
    /// `time` reads as never written, at the head and in any as-of read between `time` and the restore, and writes go
    /// on above it. Erases are never undone, and descendants keep receiving this database's erasure notices.
    /// With `keep_undone`, the name for a fork that keeps the undone head, the same record pins that head's root for
    /// the fork, whose database is derived from this one and the name, so there is never a kept fork without its name
    /// and a retry keeps the same one. The control plane binds the name to it from the answer or from
    /// [`MultiDatabase::last_restored`], and creates its log from the root, as for any fork.
    /// It fences itself: it appends under the holder's own tenure, so a holder whose tenure has moved on is refused
    /// before any effect, and it holds the database for the whole restore, so no write interleaves with it. It needs
    /// the writer, so the caller seals the tenure after it, not before.
    /// Refuses `rtdb/basis-retired` outside [`MultiDatabase::restorable_range`], `rtdb/restore-unflushed` (Busy)
    /// when rows remain above the flushed head, and `rtdb/fold-meta-full` (Busy) when the fork-pin budget is full.
    pub async fn restore_to(&mut self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        Box::pin(async move {
            self.refresh().await?;
            let tenure = self.authority()?;
            let point = self.fork_point(time).await?;
            let Some(cap) = point.cap else { return Ok(Restored { cap: time, at: point.at, root: point.root, kept: None }) };
            let kept = keep_undone.map(|name| KeptFork { child: kept_id(self.options.database, &name), name });
            let head = self.state().transactions.head().clone();
            if head.cut().basis.position() > point.at || !head.live().is_empty() {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/restore-unflushed",
                    "Rows remain above the restore's flush; restore again"));
            }
            if let Some(kept) = &kept {
                head.meta.apply(FoldMetaEffect::ForkPinned { child: kept.child.into_bytes(), pin: PinnedRoot { at: point.at, root: point.root } })?;
            }
            let position = crate::head::batch_at(&head, &self.options.buffers, cap).await?;
            let record = Record::Restored { cap: cap.0, position, at: point.at, root: point.root, kept: kept.clone() };
            self.append_control(tenure, record).await?;
            self.register_roots(tenure, None).await?;
            // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
            if let Err(error) = self.announce_catalog(tenure).await {
                tracing::warn!(code = %error.code, "The announce after a restore did not finish; the next flush announces the caps");
            }
            Ok(Restored { cap, at: point.at, root: point.root, kept })
        }).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Option<Restored> {
        self.state().transactions.head().meta.restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root,
            kept: restore.kept.as_ref().map(|kept| KeptFork { child: Uuid::from_bytes(kept.child), name: kept.name.clone() }),
        })
    }
}

/// The database a restore of `database` keeps its undone head in under `name`.
fn kept_id(database: Uuid, name: &str) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.db.restore-kept.v2");
    hash.update(database.as_bytes());
    hash.update((name.len() as u64).to_be_bytes());
    hash.update(name.as_bytes());
    let digest: [u8; 32] = hash.finalize().into();
    Uuid::from_bytes(digest[..16].try_into().expect("sixteen bytes"))
}
