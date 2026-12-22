//! The one fact of a Standing control that the log acts on: its quarantine mark. `cell-records` owns the rest of the
//! encoding and writes it under this tag.

use serde::{Deserialize, de::IgnoredAny};

/// The tag of an encoded Standing. An empty control is the default Standing. Version 2 names the move that a quarantined head
/// refused. A binary that knows only version 1 would drop that name when it edits the head, so it must not read one.
pub const STANDING_TAG: &[u8] = b"rtdb/standing/v2\0";

#[derive(Deserialize)]
enum Mark {
    Live { quarantine: Option<IgnoredAny> },
    Ended(IgnoredAny),
}

/// Whether `control` marks its database quarantined; `None` when it is no Standing this build reads.
pub fn quarantined(control: &[u8]) -> Option<bool> {
    if control.is_empty() {
        return Some(false);
    }
    match serde_json::from_slice(control.strip_prefix(STANDING_TAG)?).ok()? {
        Mark::Live { quarantine } => Some(quarantine.is_some()),
        Mark::Ended(IgnoredAny) => Some(false),
    }
}
