use rtdb_value::ordered::StructFields;
use std::cmp::Ordering;
use rtdb_expr::compare;
use rtdb_value::{
    decimal_text::DecimalValue,
    logical::{IntervalUnit, LogicalType as T, ScalarType as S},
    order::{Direction, compare_values},
    value::Value as V,
    zone::ZoneId,
};

fn decimal(value: i128) -> V { V::Decimal(DecimalValue::new(value.to_be_bytes().to_vec(), 20, 0, 128).unwrap()) }

fn order_utc(left: &V, right: &V, nulls_first: bool) -> rtdb_value::error::Result<Ordering> {
    compare_values(left, right, Direction::new(false, nulls_first), ZoneId::utc())
}

#[test]
fn order_key_compares_decimals_and_integers_exactly() {
    let left = decimal(9_007_199_254_740_993);
    let right = decimal(9_007_199_254_740_992);
    assert_eq!(order_utc(&left, &right, false).unwrap(), Ordering::Greater);
    assert_eq!(compare(&left, &right, false).unwrap(), Ordering::Greater);
    assert_eq!(order_utc(&V::I64(9_007_199_254_740_993), &V::I64(9_007_199_254_740_992), false).unwrap(), Ordering::Greater);
}

#[test]
fn order_key_canonicalizes_nan_and_equates_signed_zeros() {
    assert_eq!(order_utc(&V::F64(-0.0), &V::F64(0.0), false).unwrap(), Ordering::Equal);
    assert_eq!(order_utc(&V::F64(f64::from_bits(0xfff8_0000_0000_0001)), &V::F64(f64::from_bits(0x7ff8_0000_0000_0010)), false).unwrap(), Ordering::Equal);
    assert_eq!(order_utc(&V::F64(f64::NAN), &V::F64(f64::INFINITY), false).unwrap(), Ordering::Greater);
    assert_eq!(order_utc(&V::Null, &V::F64(f64::NAN), true).unwrap(), Ordering::Less);
    assert_eq!(order_utc(&V::Null, &V::F64(f64::NAN), false).unwrap(), Ordering::Greater);
}

#[test]
fn unsigned_integers_compare_as_positive_i128_values() {
    for value in [V::U8(u8::MAX), V::U16(u16::MAX), V::U32(u32::MAX), V::U64(u64::MAX)] {
        assert_eq!(order_utc(&value, &V::I64(0), false).unwrap(), Ordering::Greater);
        assert_eq!(order_utc(&value, &V::F64(-1.0), false).unwrap(), Ordering::Greater);
        assert_eq!(order_utc(&value, &decimal(-1), false).unwrap(), Ordering::Greater);
    }
    assert_eq!(order_utc(&V::U64(u64::MAX), &V::I64(i64::MAX), false).unwrap(), Ordering::Greater);
    assert_eq!(order_utc(&V::U64(9_007_199_254_740_993), &V::U64(9_007_199_254_740_992), false).unwrap(), Ordering::Greater);
}

#[test]
fn comparator_type_factory_checks_every_union_pair_and_rejects_nested_values() {
    for ty in [T::list(T::Null), T::Struct(StructFields::new()), V::TimestampTzRange { lower: 0, upper: 1 }.logical_type(), T::Scalar(S::Transit), T::Scalar(S::Oid), T::Scalar(S::F16), T::Scalar(S::I64).join(&T::Scalar(S::Utf8)), T::Scalar(S::Utf8).join(&T::Scalar(S::Uri))] {
        assert_eq!(rtdb_plan::validate_comparison_types(&ty, &ty).unwrap_err().code, "xtdb.expression/function-type-mismatch");
    }
    for ty in [T::Null, T::Scalar(S::Bool).maybe(), T::Scalar(S::I64).join(&T::Scalar(S::Decimal { precision: 20, scale: 0, bit_width: 128 })).maybe(), T::Scalar(S::Binary).join(&T::Scalar(S::FixedSizeBinary(8)))] {
        rtdb_plan::validate_comparison_types(&ty, &ty).unwrap();
    }
    assert_eq!(order_utc(&V::Binary(vec![0, 255]), &V::FixedSizeBinary(vec![1, 0]), false).unwrap(), Ordering::Less);
}

#[test]
fn interval_comparator_factory_rejects_mixed_units_even_when_values_are_absent() {
    let ty = T::Scalar(S::Interval(IntervalUnit::YearMonth)).join(&T::Scalar(S::Interval(IntervalUnit::MonthDayNano)));
    assert_eq!(rtdb_plan::validate_comparison_types(&ty, &ty).unwrap_err().code, "xtdb.expression/cannot-compare-different-unit-intervals");
    assert!(rtdb_plan::validate_comparison_types(&T::Scalar(S::Interval(IntervalUnit::DayTime)), &T::Scalar(S::Interval(IntervalUnit::DayTime))).is_err());
    rtdb_plan::validate_comparison_types(&T::Scalar(S::IntervalMonthDayMicro), &T::Scalar(S::IntervalMonthDayMicro)).unwrap();
}
