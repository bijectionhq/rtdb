use serde::{Deserialize, Serialize};

use super::Anomaly;
use crate::timestamp::Timestamp;

const REMEDY: &str = "remedy";

/// How the caller can cure a refusal that its kind alone tells like a malformed request.
/// A refusal without one is not cured by a repeat, or this node does not know how.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Remedy {
    /// The pin would end before it is held. No end before `earliest` is admitted any more.
    PinEndTooEarly { earliest: Timestamp },
    /// The settling of a hold came before its repeat. The next repeat finds no hold and places a new one.
    PinSettled,
    /// The token of a paged read is genuine, and its time is over.
    PageTokenExpired,
    /// The position is above the head, which can still reach it. `greatest` is the head, where the caller may know it.
    CutPastHead { greatest: Option<u64> },
    /// A restore only goes back. `greatest` is the last position that this order could name.
    RestorePastHead { greatest: u64 },
    /// The read asks for a cut before `floor`, which its own session must see.
    CutBeforeFloor { floor: u64 },
    /// The database committed after the owner of its legal holds looked at them.
    HoldDecisionOutdated,
}

/// What of a refused request the caller changes before it asks again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repeat {
    AsItIs,
    WithOtherValues,
}

impl Remedy {
    pub fn repeat(self) -> Repeat {
        match self {
            Self::PinSettled | Self::CutPastHead { .. } => Repeat::AsItIs,
            Self::PinEndTooEarly { .. } | Self::PageTokenExpired | Self::RestorePastHead { .. } | Self::CutBeforeFloor { .. }
            | Self::HoldDecisionOutdated => {
                Repeat::WithOtherValues
            }
        }
    }
}

impl Anomaly {
    pub fn with_remedy(self, remedy: Remedy) -> Self {
        match serde_json::to_value(remedy) {
            Ok(remedy) => self.with_context(REMEDY, remedy),
            Err(_) => self,
        }
    }

    pub fn remedy(&self) -> Option<Remedy> {
        Remedy::deserialize(self.context.get(REMEDY)?).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{IncorrectKind, Kind};

    #[test]
    fn an_anomaly_keeps_each_remedy_and_has_none_of_its_own() {
        let refusal = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "refused");
        assert_eq!(refusal().remedy(), None);
        for remedy in [
            Remedy::PinEndTooEarly { earliest: Timestamp(-7) }, Remedy::PinSettled, Remedy::PageTokenExpired,
            Remedy::CutPastHead { greatest: None }, Remedy::CutPastHead { greatest: Some(u64::MAX) },
            Remedy::RestorePastHead { greatest: 0 }, Remedy::CutBeforeFloor { floor: 9 }, Remedy::HoldDecisionOutdated,
        ] {
            assert_eq!(refusal().with_remedy(remedy).remedy(), Some(remedy));
        }
    }
}
