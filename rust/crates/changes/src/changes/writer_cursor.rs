//! Where a reader of a hosted feed stands in the writer's receipts. Verus area `feed_delivery`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Version;

/// A hosted feed's exclusive cursor in the writer's signed receipt order.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct WriterChangeCursor {
    version: Version,
    end: WriterCommitEnd,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
enum WriterCommitEnd {
    Receipt([u8; 32]),
    Complete,
}

#[cfg(verus_keep_ghost)]
verus! {
impl WriterChangeCursor {
    pub closed spec fn stands_in(self) -> Version { self.version }

    /// The last receipt that was taken of its commit, or none once the commit was taken whole.
    pub closed spec fn taken(self) -> Option<[u8; 32]> {
        match self.end {
            WriterCommitEnd::Receipt(receipt) => Some(receipt),
            WriterCommitEnd::Complete => None,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriterChangeCursor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_in() == version, out.taken() is None))]
    pub fn commit(version: Version) -> Self { Self { version, end: WriterCommitEnd::Complete } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_in() == version, out.taken() == Some(receipt)))]
    pub fn event(version: Version, receipt: [u8; 32]) -> Self {
        Self { version, end: WriterCommitEnd::Receipt(receipt) }
    }

    /// After `receipt` of the commit at `version`, or after the whole commit where none is named.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands_in() == version, out.taken() == receipt))]
    pub fn after(version: Version, receipt: Option<[u8; 32]>) -> Self {
        match receipt {
            Some(receipt) => Self::event(version, receipt),
            None => Self::commit(version),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.stands_in()))]
    pub fn version(self) -> Version { self.version }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.taken()))]
    pub fn receipt(self) -> Option<[u8; 32]> {
        match self.end {
            WriterCommitEnd::Receipt(receipt) => Some(receipt),
            WriterCommitEnd::Complete => None,
        }
    }

    /// The first version that a range after this cursor can hold a change of.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
        out.0 == if self.taken() is Some || self.stands_in().0 == u64::MAX { self.stands_in().0 as int } else { self.stands_in().0 + 1 },
    ))]
    pub fn first_version(self) -> Version {
        match self.end {
            WriterCommitEnd::Complete if self.version.0 < u64::MAX => Version(self.version.0 + 1),
            _ => self.version,
        }
    }

    /// The last receipt that the cursor covers. No receipt of a commit follows the one of all ones.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 
        self.taken() matches Some(receipt) ==> out == receipt,
        self.taken() is None ==> out@ == Seq::new(32, |_i: int| u8::MAX),
    ))]
    pub(super) fn last_receipt(self) -> [u8; 32] {
        match self.end {
            WriterCommitEnd::Receipt(receipt) => receipt,
            WriterCommitEnd::Complete => {
                let last = [u8::MAX; 32];
                #[cfg(verus_keep_ghost)]
                proof! { assert(last@ =~= Seq::new(32, |_i: int| u8::MAX)); }
                last
            }
        }
    }
}
