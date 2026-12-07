use rtdb_store::directory::Db;
use rtdb_store::directory::registers::suspension::WriterAdmission;
use logkeeper_contract::{Head, HeadVersion, KeyDigest, Versioned};
use rtdb_log::{log_error, write_error};
use rtdb_value::error::Result;

use crate::decide::{self, Outcome};

use super::CellLifecycle;

impl CellLifecycle {
    /// Planned move, the old writer's half: storage's `SeatLifecycle::fence_for_move` stops and drains, fences this
    /// writer's own segment (the writer may fence it at any time, S1) and withdraws; then the writer closes. The head
    /// stays `Hot{me}` over a fenced segment. A seal installs only the sealer's own key (`Next::Hot{writer}` must be
    /// the caller's), so `to` performs the CAS itself: the caller sends it the `Takeover` peer request, and `to` seals
    /// `Hot{itself}` ([`CellLifecycle::wake`] with `failover`; keepers let anyone fence a fenced segment, so it need
    /// not wait out `q`). If that never comes, the `awake` timer fails the database over to a ranked node.
    pub async fn move_writer(&self, db: Db, to: KeyDigest) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let Some(writer) = self.writer(db) else { return Ok(Outcome::Done) };
        let fenced = match writer.seat.fence_for_move().await {
            Ok(_) => Ok(()),
            // Storage withdrew already (an append failed): fence through the head, if it still names this node.
            Err(error) => match self.head(db).await? {
                Some(Versioned { value: head, .. }) if matches!(head, Head::Hot { writer, .. } if writer == self.options.me) => {
                    let segment = head.segment().expect("a Hot head names a segment");
                    // Fencing is idempotent: an unknown outcome is this move's refusal, and its retry fences again.
                    self.own.maintenance.fence(&segment).await.map(drop).map_err(|fenced| {
                        tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code, "fence_for_move failed; fenced through the head");
                        write_error(fenced)
                    })
                }
                // The head moved away already: nothing of this node's is left to fence.
                _ => Ok(()),
            },
        };
        self.drop_writer(db).await;
        fenced?;
        Ok(Outcome::Redirect { writer: to })
    }

    /// An adapter handoff, the successor's half (storage's `SeatLifecycle::adapter_handoff` is the old writer's): the
    /// old writer replied `last_writer` and epoch `handed + 1`, then withdrew; this node takes that epoch by sealing
    /// `Hot{me}` with `handed` as the expected version, so no other seal lands between the handoff and this one.
    ///
    /// The planned move's takeover, with the version pinned: the head is read and checked ([`checked`](super::checked),
    /// `rtdb_log::checked_head`) first, and the seal goes ahead only if it is still the handed-off `Hot{last_writer}` at
    /// `handed`. The same timers as a takeover cover it (`CellLifecycle::seal_me`). On winning, the writer opens on
    /// the `Won` this CAS returned (`CellLifecycle::install`, storage's `Won::failover` and `open_writer`, which reads
    /// the head again and appends nothing unless it names that segment at that version).
    ///
    /// A head that moved (another handoff seal, a failover, a park), and a seal that lost its CAS or that the keepers refused,
    /// are not retried as a handoff seal: the head is read again and the request follows it as an ordinary wake does
    /// (`Redirect` to its writer, a wake of a parked head, `Gone`, `Elsewhere`). If this node dies before its seal, the
    /// head still names the old writer, and the old writer's `awake` timer seals it onward.
    pub async fn seal_handoff(&self, db: Db, handed: HeadVersion, last_writer: KeyDigest) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        self.registers.control_records().require_clear_quarantine(&self.options.cell, db).await?;
        let Some(current) = self.head(db).await? else { return Ok(Outcome::Gone) };
        let admission = self.admission(db).await?;
        admission.require_unsuspended(&self.db_log(db).db)?;
        if self.held.lock().contains_key(&db) {
            return Ok(Outcome::Writing { db });
        }
        if !decide::handed_off(&current, handed, last_writer) {
            return self.wake_with_admission(db, false, WriterAdmission::require_unsuspended).await;
        }
        match self.seal_me(db, &current).await? {
            Ok(sealed) => self.install(db, sealed, current.value, admission).await,
            Err(error) if decide::handoff_follows(&error) => self.wake_with_admission(db, false, WriterAdmission::require_unsuspended).await,
            Err(error) => Err(log_error(error)),
        }
    }
}
