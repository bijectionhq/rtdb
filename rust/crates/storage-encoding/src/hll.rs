//! HyperLogLog registers and estimation over pre-hashed values.

use rtdb_value::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hll_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod register_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod registers;

use hll_step::Estimator;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const DEFAULT_REGISTER_COUNT: usize = 1024;

/// How many hashes there are.
const HASHES: f64 = 4_294_967_296.0;

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Hll { bytes: Vec<u8> }

pub fn invalid(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::INVALID_HLL, message.to_string())
}

impl Hll {
    pub fn new(register_count: usize) -> Result<Self> {
        let length = hll_step::sketch_length(register_count, register_step::index_bits(register_count))
            .ok_or_else(|| Anomaly::from_code(rtdb_value::errors::INVALID_HLL, "HLL register count must be a power of two between 2 and 1048576"))?;
        Ok(Self { bytes: vec![0; length] })
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self> {
        registers::check(&bytes).map_err(|why| Anomaly::from_code(rtdb_value::errors::CORRUPT_HLL, why.reason()))?;
        Ok(Self { bytes })
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Hll {
        pub closed spec fn register_bytes(&self) -> Seq<u8> { self.bytes@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Hll {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.register_bytes()))]
    pub fn as_bytes(&self) -> &[u8] { &self.bytes }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.register_bytes()))]
    pub fn into_bytes(self) -> Vec<u8> { self.bytes }
}

impl Hll {
    pub fn insert_hash(&mut self, hash: i32) {
        let count = hll_step::register_count(self.bytes.len());
        let bits = count.trailing_zeros();
        let (index, rank) = register_step::place(hash as u32, bits);
        // The index is below `2^bits`, which is the number of registers.
        if let Some(register) = self.bytes.as_chunks_mut::<4>().0.get_mut(index as usize) {
            *register = register_step::raise(i32::from_be_bytes(*register), rank).to_be_bytes();
        }
    }

    /// About how many distinct values the sketch saw: a finite number, zero for none.
    pub fn estimate(&self) -> f64 {
        let count = hll_step::register_count(self.bytes.len()) as f64;
        let mut accumulator = 0.0;
        let mut zeros = 0usize;
        for bytes in self.bytes.as_chunks::<4>().0 {
            let register = i32::from_be_bytes(*bytes);
            accumulator += 2.0f64.powi(-register);
            zeros = hll_step::unseen_after(zeros, register);
        }
        let alpha = 0.7213 / (1.0 + 1.079 / count);
        let estimate = alpha * count.powi(2) / accumulator;
        match hll_step::estimator(estimate <= 2.5 * count, zeros, estimate <= HASHES / 30.0) {
            Estimator::Unseen => count * libm::log(count / zeros as f64),
            Estimator::Mean => estimate,
            Estimator::Crowded => {
                // Among so many values some share a hash. One hash counts as unseen, so that a full sketch stays finite.
                let seen = (estimate / HASHES).min(1.0 - 1.0 / HASHES);
                -HASHES * libm::log(1.0 - seen)
            }
        }
    }

    pub fn combined(&self, other: &Self) -> Result<Self> { Self::from_bytes(combine_hll_registers(&self.bytes, &other.bytes)?) }
}

impl Default for Hll {
    fn default() -> Self { Self { bytes: vec![0; DEFAULT_REGISTER_COUNT * 4] } }
}

/// Merges stored sketches by the maximum of each big-endian register.
pub fn combine_hll_registers(left: &[u8], right: &[u8]) -> Result<Vec<u8>> {
    crate::hll::registers::union_of(left, right).map_err(|why| Anomaly::from_code(rtdb_value::errors::CORRUPT_HLL, why.reason()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_and_saturated_corrections_have_stable_bits() -> Result<()> {
        let sparse = Hll::from_bytes([1_i32, 1, 0, 0].into_iter().flat_map(i32::to_be_bytes).collect())?;
        let saturated = Hll::from_bytes(31_i32.to_be_bytes().repeat(4))?;
        assert_eq!(sparse.estimate().to_bits(), 0x4006_2e42_fefa_39ef);
        assert_eq!(saturated.estimate().to_bits(), 0x4236_2e42_fefa_39ef);
        Ok(())
    }
}
