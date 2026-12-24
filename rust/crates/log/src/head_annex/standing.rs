//! The two facts of a Standing control that are read below `cell-records`: its quarantine mark, and the fence of the
//! suspension that stands. `cell-records` owns the rest of the encoding and writes it under this tag.

use rtdb_value::coord::{Lsn, SuspensionFence, Version};
use serde::{Deserialize, de::IgnoredAny};

/// The tag of an encoded Standing. An empty control is the default Standing. Version 3 states the version of each cut beside
/// its log position and keeps the frame of a sealed cut. An earlier one states only the log position, so nobody could compare
/// it with what a caller names, and it is refused.
pub const STANDING_TAG: &[u8] = b"rtdb/standing/v3\0";

#[derive(Deserialize)]
enum Mark {
    /// A record that leaves the mark out does not say that there is none.
    Live { #[serde(deserialize_with = "Deserialize::deserialize")] quarantine: Option<IgnoredAny> },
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
struct Fence { head_position: u64, cut_version: Version, time_micros: Option<i64> }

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
pub fn suspension_fence(control: &[u8]) -> Option<Option<SuspensionFence>> {
    if control.is_empty() {
        return Some(None);
    }
    let fence = match serde_json::from_slice(control.strip_prefix(STANDING_TAG)?).ok()? {
        Suspension::Live { service: Held::Suspending { cut: fence } | Held::Suspended { fence } }
        | Suspension::Live { service: Held::Resuming { selected: Selected { fence } } } => fence,
        Suspension::Live { service: Held::Serving(IgnoredAny) } | Suspension::Ended(IgnoredAny) => return Some(None),
    };
    Some(Some(SuspensionFence { at: Lsn(fence.head_position), version: fence.cut_version, time_micros: fence.time_micros }))
}
