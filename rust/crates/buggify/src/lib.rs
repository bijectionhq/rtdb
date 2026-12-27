//! The fault sites of RTDB: rare paths that a simulated run takes on purpose, such as a small page or an early flush.
//!
//! [`buggify!`] marks a place in the code. Without the feature `buggify`, which no build that ships selects, it is the
//! literal `false`, and the branch behind it is compiled away. With the feature, the place is a site of the crate
//! `fault-sites`, which Logkeeper and Bijection share: a run decides when it fires, and a report counts every site
//! that is linked into the program, reached or not.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[doc(hidden)]
pub use fault_sites;
pub use fault_sites::{Config as BuggifyConfig, Guard as BuggifyGuard, PPM as BUGGIFY_PPM_SCALE, Stats as BuggifyReport};
use std::sync::{Mutex, PoisonError};

/// What the sites of many runs did. Several threads add to it.
#[derive(Debug, Default)]
pub struct BuggifySweepStats(Mutex<BuggifyReport>);

impl BuggifySweepStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn merge(&self, run: &BuggifyReport) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).merge(run);
    }

    /// The counts so far, with a zero for each site of the program that no run reached.
    pub fn stats(&self) -> BuggifyReport {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).clone().with_known(&fault_sites::Catalogue::linked())
    }
}

/// Whether this build has fault sites.
pub const fn is_compiled() -> bool {
    cfg!(feature = "buggify")
}

/// Let the sites of the current run fire, or pause them.
pub fn set_enabled(enabled: bool) {
    if let Some(faults) = fault_sites::current() {
        faults.pause(!enabled);
    }
}

/// Whether the named site fires, at a rate out of a million.
#[cfg(feature = "buggify")]
#[macro_export]
macro_rules! buggify {
    ($site:expr) => {
        $crate::fault_sites::site!($site)
    };
    ($site:expr, $prob_ppm:expr) => {
        $crate::fault_sites::site!($site, $prob_ppm)
    };
}

/// One of `options`, of which zero is the calm one: a site that says how it fires, at a rate out of a million.
#[cfg(feature = "buggify")]
#[macro_export]
macro_rules! buggify_pick {
    ($site:expr, $options:expr, $prob_ppm:expr) => {
        $crate::fault_sites::pick!($site, $options, $prob_ppm)
    };
}

/// One of `options`, of which zero is the calm one: always that one, in this build.
#[cfg(not(feature = "buggify"))]
#[macro_export]
macro_rules! buggify_pick {
    ($site:expr, $options:expr, $prob_ppm:expr) => {
        0u32
    };
}

/// Whether this run switched on the named mistake, which shows that a law of a simulation can fail.
#[cfg(feature = "buggify")]
#[macro_export]
macro_rules! planted {
    ($mistake:expr) => {
        $crate::fault_sites::planted!($mistake)
    };
}

/// Whether this run switched on the named mistake: never, in this build.
#[cfg(not(feature = "buggify"))]
#[macro_export]
macro_rules! planted {
    ($mistake:expr) => {
        false
    };
}

/// Whether the named site fires, at a rate out of a million: never, in this build.
#[cfg(not(feature = "buggify"))]
#[macro_export]
macro_rules! buggify {
    ($site:expr) => {
        false
    };
    ($site:expr, $prob_ppm:expr) => {
        false
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_site_fires_and_is_known_only_in_a_build_with_sites() {
        let guard = BuggifyGuard::enter(42, BuggifyConfig::always_active(250_000));
        let fired = (0..32).filter(|_| crate::buggify!("test.site") || crate::buggify!("test.rated", 500_000)).count();
        let report = guard.finish();
        assert_eq!((fired > 0, report.total_fires() > 0), (is_compiled(), is_compiled()));
        assert_eq!(fault_sites::known().contains_key("test.site"), is_compiled());
    }
}

pub mod determinism;
