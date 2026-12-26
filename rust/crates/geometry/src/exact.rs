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
        .fold(1, step::precision) as usize;
    let words = step::words(bits);
    work.scoped(|work| {
        work.charge(step::work_units(words))?;
        work.allocate(step::scratch(words))?;
        Ok(calculate())
    })
}

pub(crate) fn binary64<const N: usize>(
    raw: [f64; N],
    work: &mut GeometryWork,
) -> Result<[Rational; N], GeometryRefusal> {
    work.charge(N)?;
    work.allocate(step::vector_bytes(&raw.map(f64::to_bits)))?;
    raw.iter()
        .map(|value| Rational::from_float(*value))
        .collect::<Option<Vec<_>>>()
        .and_then(|values| values.try_into().ok())
        .ok_or_else(|| crate::invalid("A coordinate must be finite"))
}

#[cfg(test)]
#[test]
fn binary_reservations_follow_reduced_numerators_and_denominators() {
    for value in [f64::from_bits(1), f64::from_bits(0x000f_ffff_ffff_ffff), f64::MIN_POSITIVE, -0.5, 1.0, 128.0, f64::MAX] {
        let expected = bytes(&Rational::from_float(value).unwrap());
        assert_eq!(step::binary_bytes(value.to_bits()), expected);
        assert_eq!(step::binary_bytes((-value).to_bits()), expected);
    }
    assert_eq!(step::binary_bytes((-0.0f64).to_bits()), 128);
    assert_eq!(step::work_units(usize::MAX), usize::MAX);
    assert_eq!(step::scratch(usize::MAX), usize::MAX);
}

#[cfg(test)]
#[test]
fn an_exact_vector_pays_for_every_coordinate_before_conversion() -> anyhow::Result<()> {
    let raw = [f64::from_bits(1), -0.0, f64::MAX, 1.0];
    let required = 128 + [raw[0], raw[2], raw[3]]
        .iter().map(|value| bytes(&Rational::from_float(*value).unwrap())).sum::<usize>();
    let mut work = GeometryWork::with_limits(4, required);
    let converted = binary64(raw, &mut work)?;
    assert_eq!(converted, raw.map(|value| Rational::from_float(value).unwrap()));
    assert_eq!(work.usage().peak_allocated_bytes, required);
    assert!(binary64(raw, &mut GeometryWork::with_limits(4, required - 1)).is_err());
    assert!(binary64(raw, &mut GeometryWork::with_limits(3, required)).is_err());
    assert!(binary64([f64::NAN], &mut GeometryWork::default()).is_err());
    assert_eq!(step::vector_bytes(&[]), 0);
    Ok(())
}
