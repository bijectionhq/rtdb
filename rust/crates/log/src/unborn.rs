//! The reservation of a database that was never born, and its end.
//!
//! A birth and a retirement race on the one head slot of the database, and each is a create-only write there, so one of them
//! wins for good. Logkeeper answers the loser of a birth with `Exists` and knows nothing more of it.

pub use rtdb_frame_evidence::unborn::ReservedFeedKey;
use logkeeper_contract::{Digest32, HeadRecord};
use rtdb_domain::placement::DbRef;

/// What stands in the head slot of a database that was retired unborn. Nothing replaces it.
pub use rtdb_frame_evidence::unborn::UnbornFenceReceipt;

/// A decision that `child`, reserved under `reservation`, is never born.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetireUnborn {
    pub child: DbRef,
    pub feed_key: ReservedFeedKey,
    pub reservation: Digest32,
    pub decision: Digest32,
}

impl RetireUnborn {
    pub fn receipt(self) -> UnbornFenceReceipt {
        let Self { child, feed_key, reservation, decision } = self;
        UnbornFenceReceipt { child, feed_key, reservation, decision }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RetireUnbornOutcome {
    RetiredUnborn(UnbornFenceReceipt),
    /// The database was born first.
    Occupied(HeadRecord),
}
