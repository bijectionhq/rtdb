use std::time::Duration;

use rand_core::RngCore;
use rtdb_budget::runtime::{ExpressionEffects, RuntimePause};
use rtdb_value::error::{Anomaly, Result};

struct Runtime;

impl ExpressionEffects for Runtime {
    fn draw_random(&self) -> Result<u64> {
        let mut bytes = [0; 8];
        rand_core::OsRng.try_fill_bytes(&mut bytes)
            .map_err(|error| Anomaly::fault("rtdb.expr/random-source", error.to_string()))?;
        Ok(u64::from_ne_bytes(bytes))
    }

    fn sleep(&self, duration: Duration) -> RuntimePause<'_> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn yield_now(&self) -> RuntimePause<'_> {
        Box::pin(tokio::task::yield_now())
    }

    fn consume_budget(&self) -> RuntimePause<'_> {
        Box::pin(tokio::task::consume_budget())
    }
}

pub fn install_expression_effects() {
    rtdb_budget::runtime::install_expression_effects(&Runtime);
}


/// Installs the host locale and clock used by Java-compatible SQL expressions.
pub fn install_host_expression_environment(clock: &'static dyn rtdb_budget::runtime::HostClock) {
    use crate::host_date::{HostDateClock, HostDatePlatform, process_language};
    use std::sync::Arc;

    rtdb_expr::install_date_platform(Arc::new(HostDatePlatform), Arc::new(HostDateClock(clock)), process_language());
}
