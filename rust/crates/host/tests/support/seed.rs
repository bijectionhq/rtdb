//! Scope each sweep trial independently, including boot, restarts and shutdown.
//! A shrink trial uses the same settings as its original seed on the same thread.

use rtdb_crypto::SimFastCryptoGuard;
use rtdb_format::parquet::simulation::{ColdRun, with_cold_writes};

pub fn sweep<T>(seed: u64, pinned: bool, corruption_control: bool, scenario: impl FnOnce() -> T) -> T {
    let _crypto = SimFastCryptoGuard::for_sweep_seed(seed, pinned || corruption_control);
    let cold = if pinned {
        ColdRun::Regression
    } else if corruption_control {
        ColdRun::CorruptionControl
    } else {
        ColdRun::BulkChaos(seed)
    };
    with_cold_writes(cold, scenario)
}
