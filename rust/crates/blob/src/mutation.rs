//! Evidence from an immutable publication or a conditional register write.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_step;

pub(crate) use mutation_step::failed_send;
pub use mutation_step::{Attempt, ImmutableSettlement, Sent, TaggedSettlement, settle_immutable, settle_tagged_mutation};

#[derive(Default, Debug, PartialEq, Eq)]
pub struct MutationSends {
    in_doubt: bool,
}

pub struct PendingSend<'a> {
    owner: &'a mut MutationSends,
    prior: bool,
}

impl MutationSends {
    /// Mark the send before yielding. Cancellation leaves its result unknown.
    pub fn begin(&mut self) -> PendingSend<'_> {
        let prior = std::mem::replace(&mut self.in_doubt, true);
        PendingSend { owner: self, prior }
    }

    pub const fn in_doubt(&self) -> bool { self.in_doubt }
}

impl PendingSend<'_> {
    pub fn finish(self, result: Sent) -> Attempt {
        let (in_doubt, attempt) = mutation_step::after_send(self.prior, result);
        self.owner.in_doubt = in_doubt;
        attempt
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_only_decides_a_write_with_no_outstanding_send() {
        let mut sends = MutationSends::default();
        assert_eq!(sends.begin().finish(Sent::Refused), Attempt::Refused);
        let _ = sends.begin();
        assert_eq!(sends.begin().finish(Sent::Refused), Attempt::Settle);
        assert!(sends.in_doubt());
        assert_eq!(sends.begin().finish(Sent::Committed), Attempt::Committed);
    }
}
