//! Which kinds of index and view the engine in memory serves.
//!
//! A program names what it needs when it is admitted, and a kind that is not there refuses it then. Nothing answers from a
//! scan in place of an index that is missing.
use std::fmt;

mod capability_step;
pub use capability_step::{Capability, Support, Unsupported, require, support};

impl Capability {
    pub const ALL: [Self; 7] =
        [Self::Ordered, Self::Total, Self::Spatial, Self::Text, Self::Vector, Self::MaintainedView, Self::Restore];
}

impl fmt::Display for Unsupported {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the embedded engine does not serve {:?}: {:?}", self.capability, self.support)
    }
}

impl std::error::Error for Unsupported {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_present_kind_is_admitted() {
        let refused: Vec<_> = Capability::ALL.into_iter().filter(|capability| require(*capability).is_err()).collect();
        assert_eq!(refused, [Capability::MaintainedView, Capability::Restore]);
        for (capability, expected) in [(Capability::MaintainedView, Support::Missing), (Capability::Restore, Support::OutOfScope)] {
            assert_eq!(support(capability), expected);
            assert_eq!(require(capability), Err(Unsupported { capability, support: expected }));
        }
    }
}
