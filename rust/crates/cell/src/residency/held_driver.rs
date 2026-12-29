//! A held-seat request hears only the results of its own actions.

use rtdb_effects::actor::exclusive::{ExclusiveCore, ExclusiveLaw, Posture};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::held_step::{Asking, AskingAct, AskingNews};

#[cfg(verus_keep_ghost)]
verus! {
    impl ExclusiveLaw for Asking {
        /// Every state is one that a request can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg(not(verus_keep_ghost))]
impl ExclusiveLaw for Asking {}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExclusiveCore for Asking {
    type Source = ();
    type Message = AskingNews;
    type Act = AskingAct;

    fn step(self, message: AskingNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<AskingAct> {
        match (*self).next_act() {
            Some(act) => Posture::Acting(act),
            None => Posture::Ended,
        }
    }

    fn rank(&self, _: ()) -> Option<u8> { None }
}
