//! Control-plane grant handed to a writer at seat open and its single sealed narrowing mutator
//! (Pass C §1.4, §3.4, T39, T39a, T41, and binding Amendment 8).
//!
//! The writer reads and writes no control register for admission or format ceiling:
//! - [`SeatGrant`] is built by the acting cell from `Standing` in the sealed head and the pool
//!   membership snapshot's format minimum, read once per seat.
//! - [`Narrowing`] is the only seated mutator (`restrict(&mut self, Narrowing) -> Drained`),
//!   draining wider-grant commits before `Suspending` is recorded.

pub(super) use rtdb_tx_contract::writer_admission::scope_step;
pub use rtdb_tx_contract::writer_admission::{Narrowing, SeatGrant, WriterAdmission, retired_suspension};

/// Witness returned by `SeatLifecycle::restrict` once all commits admitted under the wider grant
/// have drained (Pass C §1.4, §3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Drained {
    pub through: u64,
}
