//! How long a declared loss waits for the keepers to fall silent.

use std::time::Duration;

use rtdb_value::error::{Anomaly, Result};

use crate::lifecycle::succession::loss_waits_fit;

/// Non-zero declared-loss wait derived from required keeper limits (Pass C §3.2, I05-06), on this host's own clock:
/// the keepers' quiet window inflated by the rate this host's clock is admitted at. The head lease reserves the rate
/// the keepers signed, which does not bound the clock that times this wait.
///
/// Never constructible as 0 ms: missing or zero keeper quiet limits are refused, and nothing outside this file makes one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuietWindow(Duration);

impl QuietWindow {
    pub fn from_limits(limits: rtdb_log::CellLimits, host_rate_ppm: u32) -> Result<Self> {
        if limits.quiet_micros == 0 {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::QUIET_WINDOW, "Keeper quiet_micros must be non-zero for a declared loss"));
        }
        Ok(Self(rtdb_value::lapse::rate_inflated(Duration::from_micros(limits.quiet_micros), host_rate_ppm)))
    }

    pub const fn duration(self) -> Duration { self.0 }

    /// Refuses the keepers' `quiet` if a declared loss could not wait it out twice and still answer within `ACT_TIMEOUT`
    /// ([`loss_waits_fit`]). It is judged when a deployment is read, not in the outage that needs the loss. Logkeeper waits at
    /// the largest rate any policy admits, so both waits count at it.
    pub fn admit(quiet: Duration) -> Result<()> {
        let wait = rtdb_value::lapse::rate_inflated(quiet, logkeeper_contract::MAX_CLOCK_RATE_PPM);
        let micros = |duration: Duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let call = rtdb_cell_records::timing::ACT_TIMEOUT;
        if loss_waits_fit(micros(wait), micros(call)) {
            return Ok(());
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::QUIET_WINDOW, format!(
            "A keeper quiet window of {} ms is too long: a declared loss waits it out twice and must answer within {} s",
            quiet.as_millis(), call.as_secs(),
        )))
    }
}
