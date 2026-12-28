//! Write and recover an own cut from the same Logkeeper batch seal.
//! Signature authentication and the writer's right to append are separate.

#![allow(unexpected_cfgs)]

use super::cut::{self, FrameSegment, OwnError, OwnTip};
use rtdb_log::physical::{BatchSeal, MAX_APPEND_RECORDS};
use rtdb_fold_persisted::sections::{BATCH_SEAL_BYTES, FlushCut};
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_storage_encoding::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

impl OwnTip {
    /// The caller supplies one seal. Its checked positions and its bytes
    /// cannot come from separate replies.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (
            seal.last.0 + 1 == self.sample().0.0 &&
            self.sample().2.0 <= seal.previous_last.0 + 1 &&
            seal.previous_last.0 < seal.last.0 <= seal.commit.0 &&
            seal.last.0 <= seal.previous_last.0 + MAX_APPEND_RECORDS
        ),
        out matches Some(section) ==> (section matches FlushCut::Own { through_tx, seal: bytes } &&
            through_tx == self.sample().1 && bytes@ == seal.encoded()),
    ))]
    pub fn with_seal(self, seal: &BatchSeal) -> Option<FlushCut> {
        self.section(
            Lsn(seal.previous_last.0), Lsn(seal.last.0), Lsn(seal.commit.0),
            MAX_APPEND_RECORDS, seal.bytes(),
        )
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl FrameSegment {
        pub(super) open spec fn restored(
            self, at: Lsn, latest: Option<TransactionKey>, through: Version, pending: bool, seal: BatchSeal,
        ) -> Result<(TransactionKey, BatchSeal), OwnError> {
            match cut::owned(latest, through, pending) {
                Err(why) => Err(why),
                Ok(hi) => match self.placement(
                    at, Lsn(seal.previous_last.0), Lsn(seal.last.0), Lsn(seal.commit.0), MAX_APPEND_RECORDS,
                ) {
                    Err(why) => Err(OwnError::Evidence(why)),
                    Ok(()) => Ok((hi, seal)),
                },
            }
        }
    }
}

impl FrameSegment {
    /// Pending replay checks the live head and any earlier cut before
    /// opening the bytes. A well-placed seal is returned in its entirety.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((hi, seal)) ==> latest == Some(hi) && seal.encoded() == bytes@,
        forall|candidate: BatchSeal| #[trigger] candidate.encoded() == bytes@ ==>
            out == self.restored(at, latest, through, pending, candidate),
    ))]
    pub(super) fn restore_own(
        self, at: Lsn, latest: Option<TransactionKey>, through: Version, pending: bool,
        bytes: &[u8; BATCH_SEAL_BYTES],
    ) -> Result<(TransactionKey, BatchSeal), OwnError> {
        let hi = cut::own(latest, through, pending)?;
        let seal = BatchSeal::from_bytes(bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|candidate: BatchSeal| #[trigger] candidate.encoded() == bytes@ implies candidate == seal by {
                candidate.same_encoding(&seal);
            }
        }
        match self.sealed(
            at, Lsn(seal.previous_last.0), Lsn(seal.last.0), Lsn(seal.commit.0), MAX_APPEND_RECORDS,
        ) {
            Err(why) => Err(OwnError::Evidence(why)),
            Ok(()) => Ok((hi, seal)),
        }
    }
}
