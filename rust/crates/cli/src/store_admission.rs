//! `rtdb store-admission`: which RTDB builds may write in the cell, kept by Control.
//!
//! `set` records the next generation. Repeating it moves the floor: the generation every new append is held to by the
//! keepers, even from a process that paused before it could observe the edit.

use rtdb_adapter_api::operator::v1 as proto;
use rtdb_value::error::{Anomaly, Result};

use crate::arguments::{Arguments, usage};

/// The actions of `rtdb store-admission`.
pub(crate) const ACTIONS: [&str; 2] = ["show", "set"];

const SCHEMA: &str = "rtdb/cell-admission/v1";

pub(crate) async fn store_admission(action: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let dialer = crate::operator_dialer(arguments, effects).await?;
    let control = arguments.required("control")?;
    let admission = match action {
        "show" => dialer.read_store_admission(control).await?,
        "set" => {
            let revisions = arguments.required("revisions")?.split(',').map(str::to_owned).collect();
            let reply = dialer.set_store_admission(control, arguments.required_number("expected-generation")?, revisions).await?;
            let current = reply.admission.unwrap_or_default();
            match rtdb_cli::cli_step::store_admission_outcome(reply.recorded) {
                rtdb_cli::cli_step::StoreAdmissionOutcome::Recorded => current,
                rtdb_cli::cli_step::StoreAdmissionOutcome::Moved => {
                    return Err(Anomaly::from_code(crate::errors::STORE_ADMISSION_MOVED,
                        format!("The cell's store admission is at generation {}; nothing was recorded", current.generation)));
                }
            }
        }
        _ => return Err(usage(format!("Unknown store-admission action {action}"))),
    };
    crate::print(&Published::new(admission, effects.wall().now().as_millis()))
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
    fn new(admission: proto::StoreAdmission, read_at_millis: i64) -> Self {
        let proto::StoreAdmission { cell, generation, revisions, floor } = admission;
        Self { schema: SCHEMA, cell, read_at_millis, generation, builds: revisions, floor }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_published_admission_states_its_generation_builds_and_floor() {
        let admission = proto::StoreAdmission { cell: "one".into(), generation: 8, revisions: vec!["b".repeat(40)], floor: 7 };
        assert_eq!(serde_json::to_value(Published::new(admission, 5)).unwrap(), serde_json::json!({
            "schema": "rtdb/cell-admission/v1", "cell": "one", "read_at_millis": 5,
            "generation": 8, "builds": ["b".repeat(40)], "floor": 7,
        }));
    }
}
