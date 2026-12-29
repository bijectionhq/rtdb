//! Laws for composing the decisions made at the six call sites.

use crate::{dml_step, family::Family, field::Scalar as KeyScalar, ordered_atom_step, pg_catalog_step, resources_step,
    runtime_step, scan_parts_step, step};
use crate::{field::{append_scalar, code, key, tag}, fields::{Held, field_is_its_code, field_read_back, held_key, split_held, split_wide_field, wide_key},
    ordered_atom_step::{AtomRef, Scalar, read_shared, read_wide}, value::OrderedField};
use vstd::prelude::*;

verus! {

/// M59. A wide SQL atom reaches only the wide reader and leaves the next field untouched.
fn wide_atom_keeps_its_suffix(atom: AtomRef<'_>, suffix: &[u8])
    requires atom is Integer || atom is Decimal128 || atom is Day || atom is Unordered,
{
    let scalar = atom.scalar();
    let mut bytes = Vec::<u8>::new();
    append_scalar(scalar, &mut bytes);
    bytes.extend_from_slice(suffix);
    proof {
        assert(bytes@ =~= code(key(scalar)) + suffix@);
        assert(tag(key(scalar)) > 8);
        field_read_back(key(scalar), suffix@);
    }
    let shared = split_held(bytes.as_slice());
    assert(shared is None);
    match split_wide_field(bytes.as_slice()) {
        Some((field, rest)) => {
            assert(wide_key(field) == key(scalar));
            assert(rest@ == suffix@);
            let restored = read_wide(field);
            match atom {
                Scalar::Integer(value) => assert(restored == Scalar::Integer(value)),
                Scalar::Day(day) => assert(restored == Scalar::Day(day)),
                Scalar::Unordered => assert(restored == Scalar::Unordered),
                Scalar::Decimal128(p, scale, value) => {
                    match restored {
                        Scalar::Decimal128(precision, read, coefficient) => {
                            proof { step::scale_in_order(scale, read); }
                            assert(precision == p && read == scale && coefficient == value);
                        },
                        _ => assert(false),
                    }
                },
                _ => assert(false),
            }
        },
        None => assert(false),
    }
}

/// M59. Shared keys preserve the held bytes of text and binary fields, the float order word and every following field.
fn shared_atom_keeps_its_suffix(atom: AtomRef<'_>, tail: &[u8])
    requires atom is Null || atom is Bool || atom is FloatOrder || atom is Text ||
        atom is Binary || atom is Uuid || atom is InstantMicros,
{
    let scalar = atom.scalar();
    let mut encoded = Vec::<u8>::new();
    append_scalar(scalar, &mut encoded);
    encoded.extend_from_slice(tail);
    proof {
        assert(encoded@ =~= code(key(scalar)) + tail@);
        assert(tag(key(scalar)) <= 8);
        field_read_back(key(scalar), tail@);
    }
    let wide = split_wide_field(encoded.as_slice());
    assert(wide is None);
    match split_held(encoded.as_slice()) {
        Some((held, rest)) => {
            assert(held_key(held) == key(scalar));
            assert(rest@ == tail@);
        },
        None => assert(false),
    }
}

/// M59. A retained atom keeps its comparison family and writes the original field after any prefix.
fn retaining_an_atom_keeps_its_key(atom: AtomRef<'_>, prefix: &[u8]) {
    let mut before = Vec::<u8>::new();
    before.extend_from_slice(prefix);
    let scalar = atom.scalar();
    let ghost original = key(scalar);
    append_scalar(scalar, &mut before);
    let held = atom.owned();
    let original_family = atom.family();
    let retained_family = held.family();
    assert(retained_family == original_family);
    if let Some(family) = original_family {
        let code = family.code();
        let decoded = Family::of_code(code);
        proof { crate::family::reads_back(family); }
        assert(decoded == Some(family));
    }
    let borrowed = held.borrowed();
    let retained = borrowed.scalar();
    assert(key(retained) == original);
    let mut after = Vec::<u8>::new();
    after.extend_from_slice(prefix);
    append_scalar(retained, &mut after);
    assert(after@ =~= before@);
}

/// M59. The shared fields independent of float conversion and UTF-8 validation rewrite byte for byte.
/// A narrow integer and every identifier of a different width are refused.
fn direct_shared_prefix_is_canonical(input: &[u8]) {
    if let Some((held, tail)) = split_held(input) {
        proof { field_is_its_code(input@); }
        match held {
            Held::Float64(_) | Held::Utf8(_) => {},
            direct => {
                let ghost original = held_key(direct);
                let read = direct.read(|_word: u64| None, |_text: Vec<u8>| None);
                match read {
                    Some(field) => {
                        let decoded = read_shared(field, |_value: f64| 0u64);
                        assert(decoded is Some <==> match original {
                            crate::field::Key::Int64(_) => false,
                            crate::field::Key::Id(bytes) => bytes.len() == 16,
                            _ => true,
                        });
                        if let Some(atom) = decoded {
                            let borrowed = atom.borrowed();
                            let scalar = borrowed.scalar();
                            assert(key(scalar) == original);
                            let mut canonical = Vec::<u8>::new();
                            append_scalar(scalar, &mut canonical);
                            canonical.extend_from_slice(tail);
                            assert(canonical@ =~= input@);
                        }
                    },
                    None => assert(false),
                }
            },
        }
    }
}

/// M59. An arbitrary accepted wide prefix rewrites byte for byte, including the signed decimal scale.
fn wide_prefix_is_canonical(input: &[u8]) {
    if let Some((field, tail)) = split_wide_field(input) {
        proof { field_is_its_code(input@); }
        let restored = read_wide(field);
        let borrowed = restored.borrowed();
        let scalar = borrowed.scalar();
        assert(key(scalar) == wide_key(field));
        let mut rewritten = Vec::<u8>::new();
        append_scalar(scalar, &mut rewritten);
        rewritten.extend_from_slice(tail);
        assert(rewritten@ =~= input@);
    }
}

/// No variable-width identifier or narrow integer is silently recast as a SQL atom.
fn shared_fields_respect_sql_width(bytes: Vec<u8>, number: i64) {
    let ghost original = bytes@;
    let value = read_shared(OrderedField::Id(bytes), |_value: f64| 0u64);
    assert(value is Some <==> original.len() == 16);
    assert(value matches Some(Scalar::Uuid(id)) ==> id@ == original);
    let narrow = read_shared(OrderedField::Int64(number), |_value: f64| 0u64);
    assert(narrow is None);
}

/// A smaller magnitude fits the same precision, even across a sign change.
fn smaller_coefficients_keep_fitting(precision: u8, smaller: i128, larger: i128)
    requires if larger < 0 { larger <= smaller <= -larger } else { -larger <= smaller <= larger },
{
    let fits = step::fits_precision(precision, larger);
    let still_fits = step::fits_precision(precision, smaller);
    assert(fits ==> still_fits);
}

/// Every admitted decimal keeps its exact family, scale and coefficient in the shared key codec.
fn admitted_decimal_fields_round_trip(width: u16, precision: i32, scale: i32, coefficient: i128) {
    if let Some(atom) = ordered_atom_step::decimal(width, precision, scale, coefficient) {
        let family = atom.family();
        assert(family == Some(Family::Decimal128(precision as u8, scale as i8)));
        match atom.scalar() {
            KeyScalar::Decimal(p, byte, value) => {
                let read = step::decode_scale(byte);
                proof { step::scale_in_order(scale as i8, read); }
                assert(p == precision && read == scale && value == coefficient);
            },
            _ => { assert(false); },
        }
    }
}

proof fn taking_a_resolved_batch_cannot_emit_twice<T>(rows: T)
    ensures scan_parts_step::emitted(Some(rows)),
        !scan_parts_step::emitted(None::<T>),
{
}

proof fn one_more_part_prevents_exhaustion(count: usize)
    requires count < usize::MAX,
    ensures !scan_parts_step::drained((count + 1) as usize),
{
}

proof fn filtering_needs_a_ready_partition(parts: usize, ready: bool)
    requires scan_parts_step::filterable(parts, ready),
    ensures parts >= 1, ready,
{
}

proof fn a_larger_cache_preserves_headroom(small: u64, large: u64, used: u64)
    requires small <= large,
    ensures resources_step::available(small, used) <= resources_step::available(large, used),
{
}

proof fn sampling_time_never_goes_back(first: u128, second: u128)
    requires first <= second,
    ensures resources_step::clock(first) <= resources_step::clock(second),
{
}

proof fn an_unbounded_patch_is_not_empty()
    ensures dml_step::bound(true) < dml_step::bound(false),
{
}

proof fn a_cast_cannot_hide_clock_arguments(arity: usize, zoned: bool, precision: bool)
    requires arity > 0,
    ensures !dml_step::transparent(zoned, precision, dml_step::clock_call(true, arity)),
{
}

proof fn a_live_endpoint_preempts_its_static_copy(eligible: bool, seen: bool)
    requires runtime_step::include_uri(eligible, seen),
    ensures !runtime_step::include_uri(true, seen || eligible),
{
}

proof fn a_recorded_failure_is_final(interrupted: bool)
    ensures !runtime_step::records_failure(true, interrupted),
{
}

proof fn schema_search_can_group_fallbacks(explicit: Option<i32>, system: Option<i32>, public_oid: Option<i32>)
    ensures pg_catalog_step::preferred(explicit, pg_catalog_step::preferred(system, public_oid))
        == pg_catalog_step::preferred(pg_catalog_step::preferred(explicit, system), public_oid),
{
}

proof fn a_visible_system_relation_wins(system: i32, public_oid: Option<i32>)
    ensures pg_catalog_step::preferred(Some(system), public_oid) == Some(system),
        pg_catalog_step::visible(true, public_oid is Some),
{
}

}
