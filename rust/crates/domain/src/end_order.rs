//! The order that ended a dropped database, as its End and a signed statement of the End name it.
//!
//! The head of the database shows an [`EndOrder`] beside its End, in the same write, and a pool states the same one. It is a
//! digest that tells nothing by itself, because whoever may hear of an end may not hear of its reason. Whoever has the digest of the
//! owner's statement that a drop stood on computes this digest from it, and learns whether this End was made on that statement.

#[path = "end_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod end_order_step;

use sha2::{Digest, Sha256};

use rtdb_value::format_tag;

const STATEMENT: &[u8] = format_tag::named(b"rtdb/end-order-release/v1\0");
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
    /// An order that stood on the owner's `statement`, by the digest of it that the order carried. `restore` is the restore that hid
    /// the head and over which the owner decided, and `quarantine` the quarantine that the order named. The owner takes a digest
    /// that nobody guesses, so this one tells of the statement only to those who have it.
    pub fn on_statement(statement: &[u8; 32], restore: Option<&[u8; 32]>, quarantine: Option<&[u8; 32]>) -> Self {
        let mut digest = Sha256::new();
        digest.update(STATEMENT);
        digest.update(statement);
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
    fn a_statement_names_only_the_drop_over_its_own_restore_or_quarantine() {
        let (statement, one, two) = ([1; 32], [2; 32], [3; 32]);
        let orders = [
            EndOrder::on_statement(&statement, None, None), EndOrder::on_statement(&two, None, None),
            EndOrder::on_statement(&statement, Some(&one), None), EndOrder::on_statement(&statement, Some(&two), None),
            EndOrder::on_statement(&statement, None, Some(&one)), EndOrder::on_statement(&statement, Some(&one), Some(&two)),
            EndOrder::recorded(&statement), EndOrder::recorded(b"another"),
        ];
        for (at, order) in orders.iter().enumerate() {
            assert!(orders.iter().skip(at + 1).all(|other| other != order), "{at}");
        }
        assert_eq!(EndOrder::named(*orders[2].bytes()), EndOrder::on_statement(&statement, Some(&one), None));
    }
}

/// Evidence supplied by the log owner after it has checked a drop or a declared loss.
/// A live issuer must never implement this port.
pub trait EndedIssuer: Copy {
    fn ended_database(self) -> uuid::Uuid;
}
