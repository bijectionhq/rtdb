use std::{sync::Arc, time::Duration};

use rtdb_value::error::Result;

/// Passive port reporting current-thread CPU time.
/// Not a clock kind; absent on hosts without thread CPU accounting and in deterministic effects.
pub trait CpuMeter: Send + Sync {
    fn thread_cpu(&self) -> Result<Duration>;
}

impl<C: CpuMeter + ?Sized> CpuMeter for &C {
    fn thread_cpu(&self) -> Result<Duration> {
        (**self).thread_cpu()
    }
}

impl<C: CpuMeter + ?Sized> CpuMeter for Arc<C> {
    fn thread_cpu(&self) -> Result<Duration> {
        (**self).thread_cpu()
    }
}
