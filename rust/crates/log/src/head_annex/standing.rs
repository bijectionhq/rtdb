//! The two facts of a Standing control that are read below `cell-records`: its quarantine mark, and the fence of the
//! suspension that stands. `cell-records` owns the rest of the encoding and writes it under this tag.

use super::step::standing_payload;
use rtdb_storage_encoding::coord::{Lsn, SuspensionFence, Version};
use serde::{Deserialize, de::IgnoredAny};

/// The tag of an encoded Standing. An empty control is the default Standing. Version 3 states the version of each cut beside
/// its log position and keeps the frame of a sealed cut. Version 4 says whether the birth of the database was published.
/// Version 5 writes each byte field as one Base64 text. An earlier one is refused.
pub const STANDING_TAG: &[u8] = b"rtdb/standing/v5\0";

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

/// `rtdb_cell_registers::standing::Service`, as far as it names a fence.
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
    let Some(body) = standing_payload(control, STANDING_TAG)? else { return Some(false); };
    match serde_json::from_slice(body).ok()? {
        Mark::Live { quarantine } => Some(quarantine.is_some()),
        Mark::Ended(IgnoredAny) => Some(false),
    }
}

/// The fence of the suspension that stands under `control`, also while a Resume is selected and not complete. The outer
/// `None` says that it is no Standing this build reads.
pub fn suspension_fence(control: &[u8]) -> Option<Option<SuspensionFence>> {
    let Some(body) = standing_payload(control, STANDING_TAG)? else { return Some(None); };
    let fence = match serde_json::from_slice(body).ok()? {
        Suspension::Live { service: Held::Suspending { cut: fence } | Held::Suspended { fence } }
        | Suspension::Live { service: Held::Resuming { selected: Selected { fence } } } => fence,
        Suspension::Live { service: Held::Serving(IgnoredAny) } | Suspension::Ended(IgnoredAny) => return Some(None),
    };
    Some(Some(SuspensionFence { at: Lsn(fence.head_position), version: fence.cut_version, time_micros: fence.time_micros }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_truly_empty_control_defaults_and_a_missing_mark_is_unknown() {
        assert_eq!(quarantined(&[]), Some(false));
        assert_eq!(suspension_fence(&[]), Some(None));
        for n in 1..=STANDING_TAG.len() {
            assert_eq!(quarantined(&STANDING_TAG[..n]), None);
            assert_eq!(suspension_fence(&STANDING_TAG[..n]), None);
        }
        let missing = [STANDING_TAG, br#"{"Live":{"service":{"Serving":{}}}}"#].concat();
        assert_eq!(quarantined(&missing), None);
        assert_eq!(suspension_fence(&missing), Some(None));
        let other = br#"rtdb/standing/v4{"Ended":{}}"#;
        assert_eq!(quarantined(other), None);
        assert_eq!(suspension_fence(other), None);
    }

    #[test]
    fn resuming_keeps_the_selected_fence_at_the_original_position_and_cut_version() {
        let cut = json!({"head_position":7, "head_version":19, "cut_version":13, "time_micros":-5});
        for service in [
            json!({"Suspending":{"cut":cut}}),
            json!({"Suspended":{"fence":cut}}),
            json!({"Resuming":{"selected":{"fence":cut}}}),
        ] {
            let body = json!({"Live":{"service":service, "quarantine":{}}}).to_string();
            let bytes = [STANDING_TAG, body.as_bytes()].concat();
            assert_eq!(quarantined(&bytes), Some(true));
            assert_eq!(suspension_fence(&bytes), Some(Some(SuspensionFence {
                at: Lsn(7), version: Version(13), time_micros: Some(-5),
            })));
        }
        let ended = [STANDING_TAG, br#"{"Ended":{}}"#].concat();
        assert_eq!(quarantined(&ended), Some(false));
        assert_eq!(suspension_fence(&ended), Some(None));
    }
}
