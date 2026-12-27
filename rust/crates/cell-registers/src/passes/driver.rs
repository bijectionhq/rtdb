//! Adapts the cadence to the exclusive actor driver.

use rtdb_effects::actor::exclusive::{ExclusiveCore, Posture};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::actor::exclusive::ExclusiveLaw;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::cadence::{Cadence, CadenceAct, CadenceNews, CadenceSource};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl ExclusiveLaw for Cadence {
        /// Every state is one that a job can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExclusiveCore for Cadence {
    type Source = CadenceSource;
    type Message = CadenceNews;
    type Act = CadenceAct;

    fn step(self, message: CadenceNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<CadenceAct> {
        match self {
            Self::Resting => Posture::Resting,
            Self::Working => Posture::Acting(CadenceAct::Pass),
            Self::Ended => Posture::Ended,
        }
    }

    fn rank(&self, source: CadenceSource) -> Option<u8> {
        (*self).priority(source)
    }
}
