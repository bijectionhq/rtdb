//! Verified accessors for [`LogCursor`] and [`DurableRoot`].

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A capability obtained only from a verified commit, terminal loss, or installed root.
/// Its numeric position alone cannot authorize a trim.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct LogCursor(pub(crate) logkeeper::LogCursor);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogCursor {
    #[cfg(verus_keep_ghost)]
    verus! {
        pub closed spec fn spec_database(&self) -> DatabaseId {
            let n = self.0.identity().0;
            DatabaseId([
                (n >> 120u128) as u8, (n >> 112u128) as u8, (n >> 104u128) as u8, (n >> 96u128) as u8,
                (n >> 88u128) as u8, (n >> 80u128) as u8, (n >> 72u128) as u8, (n >> 64u128) as u8,
                (n >> 56u128) as u8, (n >> 48u128) as u8, (n >> 40u128) as u8, (n >> 32u128) as u8,
                (n >> 24u128) as u8, (n >> 16u128) as u8, (n >> 8u128) as u8, n as u8,
            ])
        }

        pub closed spec fn spec_through(&self) -> Lsn { Lsn(self.0.position().0) }
    }

    #[cfg_attr(verus_keep_ghost, verifier::when_used_as_spec(spec_database))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.spec_database()))]
    pub fn database(&self) -> DatabaseId {
        let id = self.0.log_id().0;
        let out = DatabaseId::from_log_number(id);
        #[cfg(verus_keep_ghost)]
        proof! {
            DatabaseId::log_number_round_trip(id);
            DatabaseId::log_number_injective(out, self.spec_database());
        }
        out
    }

    #[cfg_attr(verus_keep_ghost, verifier::when_used_as_spec(spec_through))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.spec_through()))]
    pub fn through(&self) -> Lsn { Lsn(self.0.through().0) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.spec_through().0 < u64::MAX {
            Some(Lsn((self.spec_through().0 + 1) as u64))
        } else { None },
    ))]
    pub fn next(&self) -> Option<Lsn> { self.through().next() }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct DurableRoot {
    pub(super) cursor: LogCursor,
    pub(super) digest: [u8; 32],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DurableRoot {
    #[cfg(verus_keep_ghost)]
    verus! {
        pub closed spec fn spec_cursor(&self) -> &LogCursor { &self.cursor }
        pub closed spec fn spec_digest(&self) -> [u8; 32] { self.digest }
    }

    #[cfg_attr(verus_keep_ghost, verifier::when_used_as_spec(spec_cursor))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.spec_cursor()))]
    pub fn cursor(&self) -> &LogCursor { &self.cursor }

    #[cfg_attr(verus_keep_ghost, verifier::when_used_as_spec(spec_digest))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.spec_digest()))]
    pub fn digest(&self) -> [u8; 32] { self.digest }
}
