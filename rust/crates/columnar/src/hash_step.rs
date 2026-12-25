//! How the hash of a value with members takes in the next one. `verification/verus/vector_hash` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The JVM's hash of a sequence, one member further: 31 times what it was and the member's hash, in 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (31 * current + next) % 0x1_0000_0000))]
pub fn combine(current: u32, next: u32) -> u32 { ((31 * current as u64 + next as u64) % 0x1_0000_0000) as u32 }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::combine;

    #[test]
    fn it_wraps_as_the_jvm_does() {
        for (current, next) in [(0i32, 0i32), (1, 2), (-1, -1), (i32::MIN, i32::MAX), (i32::MAX, i32::MIN), (174, -19)] {
            assert_eq!(combine(current as u32, next as u32) as i32, current.wrapping_mul(31).wrapping_add(next));
        }
    }
}
