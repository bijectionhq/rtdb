use serde::Deserialize;

use super::{Anomaly, cure::Remedy};

#[path = "remedy_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod remedy_step;

const REMEDY: &str = "remedy";

impl Anomaly {
    pub fn with_remedy(self, remedy: Remedy) -> Self {
        match remedy_step::context_entry(REMEDY, serde_json::to_value(remedy)) {
            Some((key, remedy)) => self.with_context(key, remedy),
            None => self,
        }
    }

    pub fn remedy(&self) -> Option<Remedy> {
        remedy_step::held_remedy(self.context.get(REMEDY).map(Remedy::deserialize))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{error::{IncorrectKind, Kind}, timestamp::Timestamp};

    #[test]
    fn an_anomaly_keeps_each_remedy_and_has_none_of_its_own() {
        let refusal = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused");
        assert_eq!(refusal().remedy(), None);
        for remedy in [
            Remedy::PinEndTooEarly { earliest: Timestamp(-7) }, Remedy::PinSettled, Remedy::PageTokenExpired,
            Remedy::CutPastHead { greatest: None }, Remedy::CutPastHead { greatest: Some(u64::MAX) },
            Remedy::RestorePastHead { greatest: 0 }, Remedy::CutBeforeFloor { floor: 9 }, Remedy::HoldDecisionOutdated,
            Remedy::KeyFromFuture, Remedy::CursorUnusable, Remedy::RetentionTooLong { greatest_seconds: 9 }, Remedy::PredecessorMoved,
            Remedy::BoundLowered, Remedy::HoldsOverRestore { restore: None }, Remedy::HoldsOverRestore { restore: Some([7; 32]) },
        ] {
            assert_eq!(refusal().with_remedy(remedy).remedy(), Some(remedy));
        }
    }
}
