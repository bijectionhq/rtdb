//! The event position on the wire and the version and rank read from an event header.

#![allow(unexpected_cfgs)]

use super::{EventOp, EventPosition, event_order, origin_bytes, position_bytes, row_rank, time_step};
use rtdb_value::time::Interval;
use crate::{coord::Version, id::Iid};
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventPosition {
    pub const WIDTH: i32 = 16;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == position_bytes::position_spec(self.transaction.0, self.ordinal),
    ))]
    pub fn to_bytes(self) -> [u8; Self::WIDTH as usize] {
        position_bytes::encode(self.transaction.0, self.ordinal)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        position_bytes::position_spec(out.transaction.0, out.ordinal) == bytes@,
    ))]
    pub fn from_bytes(bytes: [u8; Self::WIDTH as usize]) -> Self {
        let (transaction, ordinal) = position_bytes::decode(bytes);
        Self { transaction: crate::position::TxId(transaction), ordinal }
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct EventHeader {
    pub position: Option<EventPosition>,
    pub iid: Iid,
    pub system_from: Timestamp,
    pub commit_position: u32,
    pub valid_time: Interval,
    pub op: EventOp,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventHeader {
    /// Partition-local order. Reserve bucket zero for unpositioned commits.
    /// All 2^64 signed transaction IDs and all 2^64 ordinals remain distinct.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == self.system_from,
        self.position is None ==> out.1.0 == 0 && out.1.1 == self.commit_position,
        self.position matches Some(at) ==> out.1.0 == 1 + (at.transaction.0 as int - i64::MIN) && out.1.1 == at.ordinal,
    ))]
    pub fn precedence(self) -> (Timestamp, (u128, u64)) {
        self.version().precedence()
    }

    /// Its order among the events of its system time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out == self.commit_position,
        self.position matches Some(at) ==> out == at.ordinal,
    ))]
    pub fn ordinal(self) -> u64 { self.version().ordinal() }

    /// Where it stands in a read of several pages, given the rank of its source, its row there and its page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == time_step::iid_value(self.iid.0), out.1 == self.system_from.0,
        self.position is None ==> out.2.0 == 0 && out.2.1 == self.commit_position,
        self.position matches Some(at) ==> out.2.0 == 1 + (at.transaction.0 as int - i64::MIN) && out.2.1 == at.ordinal,
        (out.3, out.4, out.5) == location,
    ))]
    pub fn rank(self, location: (usize, usize, usize)) -> row_rank::RowRank {
        let (source, row, page) = location;
        let (system_from, order) = self.precedence();
        time_step::row_rank(self.iid.0, system_from.0, order, source, row, page)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.iid == self.iid, out.system_from == self.system_from,
        out.position == self.position, out.commit_position == self.commit_position,
    ))]
    pub fn version(self) -> RowVersion {
        RowVersion { iid: self.iid, system_from: self.system_from, position: self.position, commit_position: self.commit_position }
    }

    /// Whether `key`'s transaction wrote this event: its position names that
    /// transaction, and its system time is that transaction's. Tied
    /// transactions share a system time, so only the position tells one from
    /// its twin (T7). The transaction buffer positions every staged event.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.position matches Some(at) && at.transaction.0 == key.tx_id.0 && self.system_from.0 == key.system_time.0),
    ))]
    pub fn written_in(self, key: crate::position::TransactionKey) -> bool {
        EventPosition::written_in(self.position, self.system_from, key)
    }
}

/// A version's logical identity within a table and transaction history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowVersion {
    pub iid: Iid,
    pub system_from: Timestamp,
    pub position: Option<EventPosition>,
    pub commit_position: u32,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowVersion {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == self.system_from,
        self.position is None ==> out.1.0 == 0 && out.1.1 == self.commit_position,
        self.position matches Some(at) ==> out.1.0 == 1 + (at.transaction.0 as int - i64::MIN) && out.1.1 == at.ordinal,
    ))]
    fn precedence(self) -> (Timestamp, (u128, u64)) {
        let position = EventPosition::coordinates(self.position);
        event_order::precedence(self.system_from, position, self.commit_position)
    }

    /// The transaction version, or zero when the source has no recorded transaction.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out.0 == 0,
        self.position matches Some(at) ==> out.0 == if at.transaction.0 > 0 { at.transaction.0 as int } else { 0 },
    ))]
    pub fn transaction_version(self) -> Version {
        #[allow(clippy::manual_map, reason = "The contract follows both position variants.")]
        let transaction = match self.position { Some(at) => Some(at.transaction.0), None => None };
        Version(event_order::transaction_version(transaction))
    }

    /// Its order among the events of its system time: the position's ordinal, or the commit position of an event
    /// written with none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.position is None ==> out == self.commit_position,
        self.position matches Some(at) ==> out == at.ordinal,
    ))]
    pub fn ordinal(self) -> u64 {
        let (_, (_, ordinal)) = self.precedence();
        ordinal
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EventOrigin(pub [u8; 32]);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventOrigin {
    pub const WIDTH: i32 = 32;

    /// The event `ordinal` of the commit `commit`, whose rows the L0 trie of the tail ending at `source` holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0@ == origin_bytes::origin_spec(commit@, ordinal, source.0),
    ))]
    pub fn at(commit: [u8; 16], ordinal: u64, source: Version) -> Self {
        Self(origin_bytes::encode(commit, ordinal, source.0))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rtdb_value::big_endian::value(self.0@.skip(16))))]
    pub fn ordinal(self) -> u64 {
        origin_bytes::ordinal(self.0)
    }

    /// The tail position of the L0 trie the event was first flushed into.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == rtdb_value::big_endian::value(self.0@.skip(24))))]
    pub fn source(self) -> Version {
        Version(origin_bytes::source(self.0))
    }
}
