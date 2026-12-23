//! The two facts of a Standing control that are read below `cell-records`: its quarantine mark, and the fence of the
//! suspension that stands. `cell-records` owns the rest of the encoding and writes it under this tag.

use rtdb_value::coord::TerminalCut;
use serde::{Deserialize, de::IgnoredAny};

/// The tag of an encoded Standing. An empty control is the default Standing. Version 2 names the move that a quarantined head
/// refused. A binary that knows only version 1 would drop that name when it edits the head, so it must not read one.
pub const STANDING_TAG: &[u8] = b"rtdb/standing/v2\0";

#[derive(Deserialize)]
enum Mark {
    Live { quarantine: Option<IgnoredAny> },
    Ended(IgnoredAny),
}

#[derive(Deserialize)]
enum Suspension {
    Live { service: Held },
    Ended(IgnoredAny),
}

/// `rtdb_cell_records::standing::Service`, as far as it names a fence.
#[derive(Deserialize)]
enum Held {
    Serving(IgnoredAny),
    Suspending { cut: Fence },
    Suspended { fence: Fence },
    Resuming { selected: Selected },
}

#[derive(Deserialize)]
struct Selected { fence: Fence }

#[derive(Deserialize)]
struct Fence { head_position: u64, time_micros: Option<i64> }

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

/// The fence of the suspension that stands under `control`, also while a Resume is selected and not complete. The outer
/// `None` says that it is no Standing this build reads.
pub fn suspension_fence(control: &[u8]) -> Option<Option<TerminalCut>> {
    if control.is_empty() {
        return Some(None);
    }
    let fence = match serde_json::from_slice(control.strip_prefix(STANDING_TAG)?).ok()? {
        Suspension::Live { service: Held::Suspending { cut: fence } | Held::Suspended { fence } }
        | Suspension::Live { service: Held::Resuming { selected: Selected { fence } } } => fence,
        Suspension::Live { service: Held::Serving(IgnoredAny) } | Suspension::Ended(IgnoredAny) => return Some(None),
    };
    Some(Some(TerminalCut { position: fence.head_position, time_micros: fence.time_micros }))
}
