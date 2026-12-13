//! The owner coverage of a change-feed cursor pin (SHARD-v2 R62), secured before the writer orders the pin.
//!
//! The writer's own head and batch table know its stream and no more, so a cursor whose position only a remote owner holds cannot be
//! validated there. The runtime vouches for it instead ([`Sharded::cover_cursor`]):
//!
//! - **Remote-only cut validation.** The position is resolved against the retained certified global cut, the newest durable Mark's `w`
//!   (home certifies a newer one only for a position above it), and its time is the version line's time at the cut: home's ledger, or,
//!   where a resumed home lost it, the greatest time the owners' durable streams record there ([`PinnedCut::time`](crate::PinnedCut::time)).
//! - **Owner-lease coverage.** Every owner the cursor touches, home and every shard the placement gives cells, is pinned at the cut
//!   through [`ShardReads::pin_cut`](crate::ShardReads::pin_cut): an owner this process cannot pin in memory is held by home's read lease.
//!   An owner whose own folded floor already retired the cut refuses the enrollment `cut-retired`; none is ever left out of the cover.
//! - **Retired givers.** A shard a merge retired runs no owner to pin: its history lies in its receivers' adopted copies, which the cut
//!   holds, and the pin is refused where a giver of a later `Place` has none ([`ShardReads::require_history_through`]).
//! - **Held until installed.** The cover lives until the writer has ordered the pin and home holds it ([`Home::hold_cursor`](crate::Home::hold_cursor)),
//!   whose hold then clamps every owner on the keepers' fixed deadline, not on a lease's ttl. Moving a pin up covers the later cut before
//!   the earlier hold is released.

use rtdb_fold_persisted::persisted::history::basis_retired;
use rtdb_value::{coord::Version, error::Result};
use rtdb_writer::runtime::{CursorCover, CursorRetention};

use crate::{Home, ShardReads, owner::reads::index_read::SectionSource, multi::sharded::Sharded};

impl CursorRetention for crate::PinnedCut {}

impl Sharded {
    /// [`ShardReads::cover_cursor`] over this runtime's own readers and home.
    pub(crate) async fn cover_cursor(&self, source: &SectionSource, after: Version) -> Result<CursorCover> {
        self.reads().cover_cursor(self.home(), source, after).await
    }
}

impl ShardReads {
    /// Secures every owner a cursor pin at `after` touches and answers its cut (see the module): refused `basis-retired` for a position no
    /// certified cut covers, and `cut-retired` where any owner retired it already.
    pub(crate) async fn cover_cursor(&self, home: &Home, source: &SectionSource, after: Version) -> Result<CursorCover> {
        let mut certified = home.marked_through();
        if after > certified {
            certified = self.certify().await?;
        }
        if after > certified {
            return Err(basis_retired());
        }
        // A giver a merge retired is covered through the receivers this pin holds, or the pin is refused (`retired_history`).
        self.require_history_through(after)?;
        let cut = self.pin_cut(&self.every_shard(), after).await?;
        for part in cut.parts() {
            if let Some(reader) = part.reader() {
                reader.require_not_retired(after)?;
            }
        }
        let time = cut.time(source).await?;
        cut.require_held()?;
        Ok(CursorCover::across_owners(time, certified, cut))
    }
}
