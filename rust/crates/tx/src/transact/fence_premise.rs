//! What a fence write needs before the ordered decision may fold it.
//!
//! A database that enrolled a ledger holds back the writes under its fences, so the enrollment is made only under an issuer
//! that the cell's fence register confirms. The Verus area is `fence_premise`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one fence write needs.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FencePremise {
    /// The database's own state admits the write.
    Held,
    /// The write enrolls its ledger, and it names no issuer.
    MissingIssuer,
    /// The cell's fence register confirms the issuer.
    Register {
        /// The write enrolls its ledger, or enrolls it again under another store edition.
        enrolling: bool,
    },
}

/// The premise of a write by the store epoch of its issuer, where it names one, and the one its ledger is enrolled under.
/// `sealed` says that the write raises a fence that is sealed already, which changes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Register <==> issued is Some,
        out is Held <==> issued is None && (enrolled is Some || sealed),
        out matches FencePremise::Register { enrolling } ==> enrolling == (enrolled != issued),
))]
pub fn fence_premise(issued: Option<u64>, enrolled: Option<u64>, sealed: bool) -> FencePremise {
    match issued {
        Some(epoch) => FencePremise::Register {
            enrolling: match enrolled { Some(held) => epoch != held, None => true },
        },
        None => match enrolled {
            Some(_) => FencePremise::Held,
            None => if sealed { FencePremise::Held } else { FencePremise::MissingIssuer },
        },
    }
}

/// Whether the writer enrolls a ledger in the cell's register before the decision reads it. `issued` is the store epoch of the
/// write's issuer, `confirmed` the one of the tag that this open of the database confirmed, and `open` says that this open
/// confirmed its tags at all. A decision that enrolls a ledger which the writer left out refuses the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!open || confirmed != Some(issued))))]
pub fn must_enroll(issued: u64, confirmed: Option<u64>, open: bool) -> bool {
    match confirmed {
        Some(held) => !open || held != issued,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_that_enrolls_its_ledger_needs_an_issuer_and_the_register() {
        for sealed in [false, true] {
            assert_eq!(fence_premise(Some(2), None, sealed), FencePremise::Register { enrolling: true });
            assert_eq!(fence_premise(Some(2), Some(1), sealed), FencePremise::Register { enrolling: true });
            assert_eq!(fence_premise(Some(2), Some(2), sealed), FencePremise::Register { enrolling: false });
            assert_eq!(fence_premise(None, Some(1), sealed), FencePremise::Held);
        }
        assert_eq!(fence_premise(None, None, true), FencePremise::Held);
        assert_eq!(fence_premise(None, None, false), FencePremise::MissingIssuer);
    }

    #[test]
    fn a_ledger_is_enrolled_again_unless_this_open_confirmed_it_under_the_same_store_epoch() {
        assert!(!must_enroll(2, Some(2), true));
        assert!(must_enroll(2, Some(2), false));
        assert!(must_enroll(2, Some(1), true));
        assert!(must_enroll(2, None, true));
    }
}
