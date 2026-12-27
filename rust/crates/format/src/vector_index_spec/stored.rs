//! The stored form of a vector declaration.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::{CanonicalCodec, ImageError, image, read_image};
#[cfg(verus_keep_ghost)]
use {rtdb_value::codec::{Image, image_spec}, vstd::prelude::*};

/// How an approximate index selects candidates.
/// IVF is the only SQL vector declaration method.
#[derive(Clone, Copy, CanonicalCodec)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Method {
    #[codec(tag = 1)]
    Ivf,
}

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct Declaration {
    pub method: Method,
    pub dimensions: u32,
    pub recall_bits: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn admissible(value: &Declaration) -> bool {
        value.dimensions > 0 && 0 < value.recall_bits <= 0x3ff0_0000_0000_0000u64
    }
}

/// Positive binary64 values sort by their unsigned bits.
/// The interval from the smallest subnormal through one excludes both zeros, infinities and every NaN.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admissible(value)))]
fn valid(value: &Declaration) -> bool {
    value.dimensions != 0 && value.recall_bits != 0 && value.recall_bits <= 0x3ff0_0000_0000_0000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> admissible(value),
    out matches Some(bytes) ==> value.fits() && bytes@ == image_spec(value),
))]
pub fn write_checked(value: &Declaration) -> Option<Vec<u8>> {
    if valid(value) { Some(image(value)) } else { None }
}

/// A malformed record and a well-formed record with inadmissible fields have distinct diagnostics.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(Some(value)) => admissible(&value) && value.fits() && bytes@ == image_spec(&value),
        Ok(None) => exists|value: Declaration| !admissible(&value) && value.fits() && bytes@ == #[trigger] image_spec(&value),
        Err(_) => forall|value: Declaration| value.fits() ==> #[trigger] image_spec(&value) != bytes@,
    },
))]
pub fn read_checked(bytes: &[u8]) -> Result<Option<Declaration>, ImageError> {
    let value = match read_image::<Declaration>(bytes) {
        Ok(value) => value,
        Err(error) => return Err(error),
    };
    if valid(&value) { Ok(Some(value)) } else { Ok(None) }
}
