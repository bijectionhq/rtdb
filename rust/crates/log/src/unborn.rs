//! The reservation of a database that was never born, and its end.
//!
//! A birth and a retirement race on the one head slot of the database, and each is a create-only write there, so one of them
//! wins for good. The receipt of a retirement is RTDB's own record. Logkeeper's register reads it as [`retired_head`], a head
//! that ended before its first position, so a birth that lost to it and every later read find an end that nothing replaces.

use bytes::Bytes;
use {logkeeper_contract::{Digest32, HeadVersion, LogRef}, logkeeper_proto::{DurablePoint, EndCause, Head, HeadRecord, SealedCut}};
use rtdb_domain::placement::DbRef;

use rtdb_frame_evidence::unborn::UnbornFenceReceipt;

use rtdb_domain::birth::FeedKey;

/// The memo of the end that stands for a database which was never born. No End of a born database carries it.
pub(crate) const UNBORN_MEMO: &[u8] = b"rtdb/retired-unborn";

/// What the register shows for `log` once it was retired unborn. The same bytes answer every read.
pub(crate) fn retired_head(log: &LogRef) -> HeadRecord {
    HeadRecord {
        log_ref: log.clone(),
        version: HeadVersion(1),
        nonce: 0,
        annex: Bytes::new(),
        head: Head::Ended {
            cut: SealedCut::empty([0; 32]),
            cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo: Bytes::from_static(UNBORN_MEMO) },
        },
    }
}

/// A decision that `child`, reserved under `reservation`, is never born.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetireUnborn {
    pub child: DbRef,
    pub feed_key: FeedKey,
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
