//! How many tasks seal a group of frames.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn tasks_of(frames: int, available: int) -> int {
    if frames < 8 || available == 1 { 1 }
    else if frames >= 4 * available { available }
    else { frames / 4 }
}
}

/// Each task seals at least four frames, unless there is one task only.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires available >= 1,
    ensures
        out == tasks_of(frames as int, available as int),
        1 <= out <= available,
))]
pub(crate) fn seal_tasks(frames: usize, available: usize) -> usize {
    let wanted = frames / 4;
    if wanted < 1 { 1 } else if wanted > available { available } else { wanted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match reported { None => 1, Some(n) => if n <= 8 { n } else { 8 } }),
))]
pub(super) fn seal_capacity(reported: Option<usize>) -> usize {
    match reported {
        None => 1,
        Some(n) => if n > 8 { 8 } else { n },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_task_seals_at_least_four_frames_when_there_are_several() {
        assert_eq!(seal_tasks(0, 8), 1);
        assert_eq!(seal_tasks(7, 8), 1);
        assert_eq!(seal_tasks(8, 8), 2);
        assert_eq!(seal_tasks(8, 1), 1);
        assert_eq!(seal_tasks(usize::MAX, 8), 8);
    }
}
