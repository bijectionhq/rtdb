//! How long the keepers may fall silent for a declared loss to answer in time.

use std::time::Duration;

use rtdb_value::error::{Anomaly, Result};

use crate::lifecycle::succession::loss_budget_fits;

/// The keepers' quiet window as a declared loss meets it. Logkeeper alone waits it out, inside the seal of the loss
/// (`TenureWait`), so nothing here sleeps.
pub enum QuietWindow {}

impl QuietWindow {
    /// Refuses the keepers' `quiet` if a declared loss could not wait it out and still answer within `ACT_TIMEOUT`
    /// (`loss_budget_fits`). It is judged when a deployment is read, not in the outage that needs the loss. Logkeeper waits at
    /// the largest rate any policy admits, so the wait counts at it.
    pub fn admit(quiet: Duration) -> Result<()> {
        let wait = rtdb_domain::lapse::rate_inflated(quiet, logkeeper_contract::MAX_CLOCK_RATE_PPM);
        let call = rtdb_cell_registers::timing::ACT_TIMEOUT;
        if loss_budget_fits(wait.as_micros(), call.as_micros()) {
            return Ok(());
        }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::QUIET_WINDOW, format!(
            "A keeper quiet window of {} ms is too long: the wait of a declared loss may take half of its {} s call",
            quiet.as_millis(), call.as_secs(),
        )))
    }
}
