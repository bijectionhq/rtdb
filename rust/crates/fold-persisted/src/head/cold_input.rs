//! Which file an offload may take into the cold archive. The Verus area `cold_skip` mounts this file: its laws rest on no cap
//! holding a file that enters.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The version by which the caps of a head judge an input: where the file ends if it was inherited, and where it was admitted
/// if this database wrote it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    inherited ==> out == through,
    !inherited ==> out == admitted,
))]
pub(super) fn judged_at(inherited: bool, through: u64, admitted: u64) -> u64 { if inherited { through } else { admitted } }

/// Whether an input may enter. No cap may hold it, and a fork takes no file whose admission nothing records, since that file can
/// be one of its parent's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!capped && (forked ==> admitted > 0))))]
pub(super) fn enters(capped: bool, forked: bool, admitted: u64) -> bool { !capped && !(forked && admitted == 0) }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_capped_file_and_an_unrecorded_one_of_a_fork_stay_out() {
        assert_eq!((judged_at(true, 7, 9), judged_at(false, 7, 9)), (7, 9));
        assert!(enters(false, true, 1) && enters(false, false, 0) && !enters(true, false, 1) && !enters(false, true, 0));
    }
}
