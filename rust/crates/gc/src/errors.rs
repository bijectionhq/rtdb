//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::public;
use rtdb_value::error::{BusyKind, Code, Kind};

pub const DISPOSAL_AWAIT: Code = Code::new("rtdb.reclaim/disposal-await", Kind::Busy(BusyKind::Busy));
/// A database that would read a file of the erase is being born. Its edge is settled within its bound, and the timer runs the pass again.
pub const ERASE_BIRTH_UNDER_WAY: Code = Code::new("rtdb.multi/erase-birth-under-way", Kind::Busy(BusyKind::Busy));
pub const SUCCESSOR_UNROOTED: Code = Code::new("rtdb.reclaim/successor-unrooted", Kind::Busy(BusyKind::Busy));
pub const UNCERTIFIED_COVERAGE: Code = public::UNCERTIFIED_COVERAGE.named("rtdb.reclaim/uncertified-coverage");
