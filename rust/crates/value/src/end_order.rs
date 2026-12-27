//! The order that ended a dropped database, as its End and a signed statement of the End name it.
//!
//! The head of the database shows an [`EndOrder`] beside its End, in the same write, and a pool states the same one. It is a
//! digest that tells nothing by itself. In particular it does not say whether retention holds stood, because whoever may hear of an
//! end may not hear of a hold. Whoever has the signed release that a drop stood on computes the digest of it, and learns
//! whether this End was made on that release.

#[path = "end_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod end_order_step;

use sha2::{Digest, Sha256};

use crate::format_tag;

const RELEASE: &[u8] = format_tag::named(b"rtdb/end-order-release/v1\0");
const RECORD: &[u8] = format_tag::named(b"rtdb/end-order-record/v1\0");

/// Names the order that made the End of a dropped database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EndOrder([u8; 32]);

/// Whether somebody ordered a drop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DropOrdered {
    /// RTDB ended a database that no name served.
    ByNobody,
    By(EndOrder),
}

impl EndOrder {
    /// An order that stood on the signed `release` of the retention holds, by the digest of that statement. `restore` is the restore
    /// that hid the head and over which the holds were released, and `quarantine` the quarantine that the order named. Nobody
    /// guesses a signed statement, so the digest tells of the release only to those who have it.
    pub fn on_release(release: &[u8; 32], restore: Option<&[u8; 32]>, quarantine: Option<&[u8; 32]>) -> Self {
        let mut digest = Sha256::new();
        digest.update(RELEASE);
        digest.update(release);
        for value in [restore, quarantine] {
            digest.update([end_order_step::mark(value)]);
            digest.update(end_order_step::payload(value));
        }
        Self(digest.finalize().into())
    }

    /// Any other order, by all that its record keeps of it. The record has the caller's retry identity, which nobody else knows.
    pub fn recorded(kept: &[u8]) -> Self {
        let mut digest = Sha256::new();
        digest.update(RECORD);
        digest.update(kept);
        Self(digest.finalize().into())
    }

    /// The digest that a head or a statement holds.
    pub fn named(digest: [u8; 32]) -> Self { Self(digest) }

    pub fn bytes(&self) -> &[u8; 32] { &self.0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_release_names_only_the_drop_over_its_own_restore_or_quarantine() {
        let (release, one, two) = ([1; 32], [2; 32], [3; 32]);
        let orders = [
            EndOrder::on_release(&release, None, None), EndOrder::on_release(&two, None, None),
            EndOrder::on_release(&release, Some(&one), None), EndOrder::on_release(&release, Some(&two), None),
            EndOrder::on_release(&release, None, Some(&one)), EndOrder::on_release(&release, Some(&one), Some(&two)),
            EndOrder::recorded(&release), EndOrder::recorded(b"another"),
        ];
        for (at, order) in orders.iter().enumerate() {
            assert!(orders.iter().skip(at + 1).all(|other| other != order), "{at}");
        }
        assert_eq!(EndOrder::named(*orders[2].bytes()), EndOrder::on_release(&release, Some(&one), None));
    }
}
