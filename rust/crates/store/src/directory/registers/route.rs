//! A name's service tier, carried on its route and on the records that name it.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};

const DAY: Duration = Duration::from_secs(86_400);

/// A name's service tier (owner decision O7), carried on its route. It bounds the history window: `Free` keeps at most
/// one day of superseded versions, `Standard` at most 35 days (storage's `MAX_HISTORY_WINDOW`). Only the control
/// process writes it; the node that applies a window re-reads it from the route.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Free,
    #[default]
    Standard,
}

impl Tier {
    /// The widest history window the tier allows: 1 day for `Free`, 35 days for `Standard`.
    pub const fn max_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(35 * 86_400),
        }
    }

    /// The window a new database of the tier keeps unless asked otherwise: 1 day for `Free`, 7 days for `Standard`.
    pub const fn default_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(7 * 86_400),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Free => "free",
            Self::Standard => "standard",
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) }
}
