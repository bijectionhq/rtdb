use std::time::Duration;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// A declared lineage bound. Registry absence represents an undeclared lineage.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StaleWorkBound(Duration);

impl StaleWorkBound {
    /// The parent value must be taken at the child's birth registration.
    pub fn at_birth(parent: Option<Self>, declared: Option<Duration>) -> Option<Self> {
        parent.max(declared.map(Self))
    }

    pub fn duration(self) -> Duration { self.0 }

    /// Decides a raise against the value observed by the lineage registry CAS.
    pub fn raised(self, requested: Duration) -> Result<Self> {
        if requested < self.0 {
            return Err(Anomaly::from_code(crate::errors::STALE_WORK_BOUND_LOWERED, "The lineage stale-work bound can only be raised"));
        }
        Ok(Self(requested))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_work_bound_inherits_the_maximum_and_only_raises() {
        let short = Duration::from_secs(5);
        let long = Duration::from_secs(8);
        assert_eq!(StaleWorkBound::at_birth(None, None), None);
        let parent = StaleWorkBound::at_birth(None, Some(short)).unwrap();
        assert_eq!(parent.duration(), short);
        assert_eq!(StaleWorkBound::at_birth(Some(parent), None), Some(parent));
        assert_eq!(StaleWorkBound::at_birth(Some(parent), Some(Duration::ZERO)), Some(parent));

        assert_eq!(parent.raised(short).unwrap(), parent);
        let raised = parent.raised(long).unwrap();
        assert_eq!(StaleWorkBound::at_birth(Some(parent), Some(long)), Some(raised));
        assert_eq!(raised.raised(short).unwrap_err().code, crate::errors::STALE_WORK_BOUND_LOWERED);
    }
}
