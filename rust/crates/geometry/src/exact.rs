//! Accounted exact arithmetic shared by topology and numerical constructions.
pub(crate) use num_rational::BigRational as Rational;

#[path = "exact_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exact_step;
use exact_step as step;

use crate::{
    GeometryRefusal,
    GeometryWork,
};

pub(crate) fn bytes(value: &Rational) -> usize {
    step::retained(step::combined_bits(value.numer().bits(), value.denom().bits()) as usize)
}

/// Reserve integer arithmetic before it allocates. Scratch and result bounds
/// scale with operand precision; work exhaustion never changes topology.
pub(crate) fn arithmetic<T>(
    work: &mut GeometryWork,
    values: &[&Rational],
    calculate: impl FnOnce() -> T,
) -> Result<T, GeometryRefusal> {
    let bits = values
        .iter()
        .map(|value| step::precision(value.numer().bits(), value.denom().bits()))
        .max()
        .unwrap_or(1) as usize;
    let words = step::words(bits);
    work.scoped(|work| {
        work.charge(step::work_units(words))?;
        work.allocate(step::scratch(words))?;
        Ok(calculate())
    })
}

fn binary_bytes(value: &f64) -> usize {
    let bits = value.to_bits();
    let field = ((bits >> 52) & 2047) as u16;
    let mantissa = step::mantissa(field, bits & ((1_u64 << 52) - 1));
    if mantissa == 0 { return step::retained(0); }
    let trailing = mantissa.trailing_zeros() as u8;
    let shift = step::shift(field, trailing);
    let numerator = step::numerator_bits((64 - mantissa.leading_zeros()) as u8, trailing, shift);
    step::retained((numerator + step::denominator_bits(shift)) as usize)
}

pub(crate) fn binary64<const N: usize>(
    raw: [f64; N],
    work: &mut GeometryWork,
) -> Result<[Rational; N], GeometryRefusal> {
    work.charge(N)?;
    let retained = raw.iter().map(binary_bytes).sum::<usize>();
    work.allocate(retained)?;
    raw.iter()
        .map(|value| Rational::from_float(*value))
        .collect::<Option<Vec<_>>>()
        .and_then(|values| values.try_into().ok())
        .ok_or_else(|| crate::invalid("A coordinate must be finite"))
}

#[cfg(test)]
#[test]
fn binary_reservations_follow_reduced_numerators_and_denominators() {
    for value in [f64::from_bits(1), f64::MIN_POSITIVE, -0.5, 1.0, 128.0, f64::MAX] {
        assert_eq!(binary_bytes(&value), bytes(&Rational::from_float(value).unwrap()));
    }
    assert_eq!(binary_bytes(&-0.0), 128);
    assert_eq!(step::work_units(usize::MAX), usize::MAX);
    assert_eq!(step::scratch(usize::MAX), usize::MAX);
}
