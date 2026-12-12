use rtdb_fold_persisted::{history::DbHead, sections::HistoryPin};
use rtdb_value::coord::Version;

/// The full set of named holds copied from Home to each owner's stream (R76).
/// Home distributes this summary until R90 moves hold admission to the owners.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamedFloors {
    /// The version of home's line through which `floors` is the whole set: an owner that took it acknowledges this version.
    pub through: Version,
    /// Each live named hold, cursor pins excluded (R62 holds those at home), as a `HistoryPin` naming its original position.
    pub floors: Vec<HistoryPin>,
}

impl NamedFloors {
    /// No named hold: what a database holds before its first, and what a test hands an adoption that inherits none.
    pub fn none() -> Self { Self { through: Version(0), floors: Vec::new() } }

    /// The named holds `meta`, home's head through `through`, still holds: every live pin with no cursor start, each with the position
    /// of the record that first set it. A pin that names no position was never logged and is held by no owner.
    pub(crate) fn of(meta: &DbHead, through: Version) -> Self {
        let floors = meta.live_pins(None)
            .filter(|(_, pin)| pin.cursor_started.is_none())
            .filter_map(|(name, pin)| Some(HistoryPin {
                name: name.clone(), time: pin.time.0, expires: pin.expires.0, after: pin.after.map(Version),
                original_at: Some(Version(pin.at?)), cursor_started: None,
            }))
            .collect();
        Self { through, floors }
    }
}
