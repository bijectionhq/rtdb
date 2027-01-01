//! `rtdb store-admission`: which RTDB builds may write in the cell, kept by Control.
//!
//! `set` records the next generation. Repeating it moves the floor: no process acknowledges a write
//! under a generation below it any more, not even one that paused before it could observe the edit. A write that such a process
//! had checked before can still become durable, unacknowledged, until an admitted node takes its database over. So the floor
//! alone permits no deletion and no change of a format.

use rtdb_deploy::operator::{Reply, Request, RevisionSet, StoreAdmissionRecord};
use rtdb_value::error::{Anomaly, Result};

use crate::arguments::{Arguments, usage};

/// The actions of `rtdb store-admission`.
pub(crate) const ACTIONS: [&str; 2] = ["show", "set"];

const SCHEMA: &str = "rtdb/cell-admission/v1";

pub(crate) async fn store_admission(action: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let dialer = crate::operator_dialer(arguments, effects).await?;
    let request = admission_request(action, arguments)?;
    match dialer.execute_operator(arguments.required("control")?, request).await? {
        Reply::StoreAdmission { cell, admission } => crate::print(&Published::new(cell, admission, effects.wall().now().as_millis())),
        Reply::StoreAdmissionMoved { admission, .. } => Err(Anomaly::from_code(crate::errors::STORE_ADMISSION_MOVED, format!(
            "The cell's store admission is at generation {}; nothing was recorded", admission.map_or(0, |record| record.generation),
        ))),
        _ => Err(Anomaly::from_code(rtdb_deploy::errors::OPERATOR, "Control did not answer about its store admission")),
    }
}

fn admission_request(action: &str, arguments: &Arguments) -> Result<Request> {
    use rtdb_cli::cli_step::{AdmissionAction, admission_action};
    Ok(match admission_action(action) {
        Some(AdmissionAction::Show) => Request::ReadStoreAdmission {},
        Some(AdmissionAction::Set) => Request::SetStoreAdmission {
            expected_generation: arguments.required_number("expected-generation")?,
            revisions: RevisionSet::new(arguments.required("revisions")?.split(',').map(str::to_owned))
                .ok_or_else(|| usage("--revisions takes one to eight full lowercase commits".into()))?,
        },
        None => return Err(usage(format!("Unknown store-admission action {action}"))),
    })
}

/// The cell's admission as release tooling reads it.
#[derive(Debug, PartialEq, serde::Serialize)]
struct Published {
    schema: &'static str,
    cell: String,
    read_at_millis: i64,
    generation: u64,
    builds: Vec<String>,
    floor: u64,
}

impl Published {
    /// Generation 0 is a cell without a record. It names no build and admits every one.
    fn new(cell: String, admission: Option<StoreAdmissionRecord>, read_at_millis: i64) -> Self {
        let (generation, builds, floor) = admission.map_or_else(Default::default, |record| {
            (record.generation, record.revisions.iter().map(str::to_owned).collect(), record.floor)
        });
        Self { schema: SCHEMA, cell, read_at_millis, generation, builds, floor }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_published_admission_states_its_generation_builds_and_floor() {
        let admission = StoreAdmissionRecord {
            generation: 8, revisions: RevisionSet::new(["b".repeat(40)]).unwrap(), floor: 7, closes_after_micros: Some(9),
        };
        assert_eq!(serde_json::to_value(Published::new("one".into(), Some(admission), 5)).unwrap(), serde_json::json!({
            "schema": "rtdb/cell-admission/v1", "cell": "one", "read_at_millis": 5,
            "generation": 8, "builds": ["b".repeat(40)], "floor": 7,
        }));
        assert_eq!(serde_json::to_value(Published::new("one".into(), None, 5)).unwrap(), serde_json::json!({
            "schema": "rtdb/cell-admission/v1", "cell": "one", "read_at_millis": 5, "generation": 0, "builds": [], "floor": 0,
        }));
    }
}
