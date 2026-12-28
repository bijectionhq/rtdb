//! Evidence from an immutable publication or a conditional register write.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImmutableSettlement { Won, Conflict, Unsettled }

pub fn settle_immutable(present: bool, matches: bool) -> ImmutableSettlement {
    match (present, matches) {
        (false, _) => ImmutableSettlement::Unsettled,
        (true, false) => ImmutableSettlement::Conflict,
        (true, true) => ImmutableSettlement::Won,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TaggedSettlement { Landed, Lost, Resend, Superseded }

pub fn settle_tagged_mutation(
    create: bool, replaceable: bool, deletable: bool, present: bool, own: bool, predecessor: bool,
) -> TaggedSettlement {
    if present && own { return TaggedSettlement::Landed; }
    match (create, present) {
        (true, true) if !replaceable && !deletable => TaggedSettlement::Lost,
        (true, false) if !deletable => TaggedSettlement::Resend,
        (false, true) if predecessor => TaggedSettlement::Resend,
        _ => TaggedSettlement::Superseded,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sent { Committed, Refused, Unknown }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Attempt { Committed, Refused, Settle }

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
        self.owner.in_doubt = self.prior || result == Sent::Unknown;
        match result {
            Sent::Committed => Attempt::Committed,
            Sent::Refused if !self.prior => Attempt::Refused,
            Sent::Refused | Sent::Unknown => Attempt::Settle,
        }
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
