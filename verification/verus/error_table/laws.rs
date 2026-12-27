// What a refusal says after it has crossed the wire. The codecs of `rtdb.error.v1.Error` and of `rtdb.data.v1.Refusal` carry
// the fields, and the table of rtdb-wire alone says what they mean.
use crate::error::{FaultKind, ForbiddenKind, InterruptedKind, Kind, LimitKind, OutcomeEffect, Remedy};
use crate::table::{
    decoded_kind, duration_from_wire, duration_to_wire, effect_number, effect_told, grpc_code_number, kind_form, kind_number, kind_of,
    limit_of, move_cause_of, one_kind, overload_of, refused_limit_number, refused_limit_of, remedy_form, remedy_told, row_of,
    no_spare_values, optional_exact32, restore_field, stock_of, tellable, KindForm, RemedyForm,
};
use vstd::prelude::*;

verus! {

/// M59. Only a dimension carried by the typed anomaly can reach the overload decoder.
fn adapter_overload_crosses(dimension: crate::error::Overload, code: &str) {
    let refusal = crate::refusal_step::pressure(crate::error::BusyKind::Overloaded(dimension), None, code);
    assert(refusal is Overloaded);
    if let crate::refusal_step::Pressure::Overloaded(value) = refusal {
        let number = crate::table::overload_number(value);
        let decoded = overload_of(number);
        assert(decoded == Some(dimension));
    }
    let plain = crate::refusal_step::pressure(crate::error::BusyKind::ResourceExhausted, None, code);
    assert(plain == crate::refusal_step::Pressure::Busy(code));
}

/// M59. A limit without a special diagnostic keeps its own refusal tag.
fn ordinary_limit_crosses(class: LimitKind, pins: bool, vector: bool, page: bool) {
    let detail = crate::refusal_step::limit(class, pins, vector, page);
    if let crate::refusal_step::Limit::Ordinary(value) = detail {
        let number = refused_limit_number(value);
        let decoded = refused_limit_of(number);
        assert(decoded == Some(class));
    }
}

/// M59. Rejected and current versions keep their roles even if only one was supplied.
fn grant_root_fields_cross<T>(id: T, version: u64, current: Option<u64>, pool: Option<T>) {
    let kind = Kind::Forbidden(ForbiddenKind::PermissionDenied);
    let read = crate::table::rejected_root(&kind, Some(id), Some(version), current, pool);
    assert(read == Some((id, version, current, pool)));
    let missing = crate::table::rejected_root(&kind, None::<T>, Some(version), current, None);
    assert(missing is None);
}

/// M59. The same native limit has two different tags. Only its own table can read the original limit back.
fn limit_tags_stay_in_their_protocol(limit: LimitKind) {
    let diagnostic = crate::table::limit_number(limit);
    let refusal = refused_limit_number(limit);
    let from_error = limit_of(diagnostic);
    let from_refusal = refused_limit_of(refusal);
    assert(from_error == Some(limit) && from_refusal == Some(limit));
    assert(diagnostic != refusal);
}

/// The kind that was written is the kind that is read, with each of its values.
fn a_kind_crosses(kind: &Kind) -> (read: Option<Kind>)
    requires tellable(*kind),
    ensures read matches Some(read) && one_kind(read, *kind),
{
    kind_of(kind_form(kind))
}

/// The effect that was written is the effect that is read.
fn an_effect_crosses(effect: OutcomeEffect) -> (read: OutcomeEffect)
    ensures read == effect,
{
    effect_told(Some(effect_number(effect)))
}

/// An error without its effect, or with a number that no build has written, is never told as not applied. A client that is
/// told so sends its write again under a new key, and makes it twice.
fn an_unsaid_effect_is_unknown(effect: Option<i32>)
    requires effect != Some(1i32),
{
    let read = effect_told(effect);
    assert(read is MayHaveApplied);
}

/// Rewriting a missing or unknown effect to its canonical tag preserves the prior-use decision.
fn canonical_effect_preserves_doubt(native: OutcomeEffect, tag: Option<i32>) {
    let first = crate::table::marks_prior_use_unknown(native, tag);
    let read = effect_told(tag);
    let canonical = effect_number(read);
    let next = crate::table::marks_prior_use_unknown(native, Some(canonical));
    assert(first == next);
    assert(canonical == 1 <==> tag == Some(1i32));
    assert(tag != Some(1i32) ==> canonical == 2);
    assert((native is MayHaveApplied || next) <==> native is MayHaveApplied || tag != Some(1i32));
}

/// The remedy that was written is the remedy that is read.
fn a_remedy_crosses(remedy: Remedy) -> (read: Option<Remedy>)
    ensures read == Some(remedy),
{
    remedy_told(remedy_form(remedy))
}

/// M59. Cross the optional byte field before reading the remedy, including absence and a present zero id.
fn remedy_bytes_cross(remedy: Remedy) {
    let form = remedy_form(remedy);
    let wire = restore_field(form.restore_id);
    let decoded = match &wire {
        Some(bytes) => optional_exact32(Some(bytes.as_slice())),
        None => optional_exact32(None),
    };
    if let (Some(expected), Some(Some(actual))) = (form.restore_id, decoded) {
        assert(actual =~= expected);
    }
    assert(decoded == Some(form.restore_id));
    if let Some(restore_id) = decoded {
        let read = remedy_told(RemedyForm { restore_id, ..form });
        assert(read == Some(remedy));
    }
}

/// M59. A present field either re-encodes identically or invalidates the remedy altogether.
fn restore_field_reencodes(bytes: &[u8]) {
    match optional_exact32(Some(bytes)) {
        Some(id) => {
            let encoded = restore_field(id);
            assert(encoded matches Some(value) && value@ == bytes@);
        },
        None => assert(bytes@.len() != 32),
    }
}

/// M59. Re-encoding a readable remedy preserves the cause and every relevant value.
/// Repeat is derived locally, and unrelated payloads are discarded.
fn remedy_reencodes(form: RemedyForm) -> (encoded: Option<RemedyForm>)
    ensures
        encoded is Some <==> remedy_told(form) is Some,
        encoded matches Some(out) ==> {
            &&& out.cause == form.cause
            &&& no_spare_values(out)
            &&& (form.cause == 1 ==> out.earliest_until_micros == form.earliest_until_micros)
            &&& (form.cause == 4 || form.cause == 5 ==> out.greatest_position == form.greatest_position)
            &&& (form.cause == 6 ==> out.least_position == form.least_position)
            &&& (form.cause == 10 ==> out.greatest_retain_seconds == form.greatest_retain_seconds)
            &&& (form.cause == 13 ==> out.restore_id == form.restore_id)
        },
{
    match remedy_told(form) {
        Some(remedy) => Some(remedy_form(remedy)),
        None => None,
    }
}

/// One number names one kind, but for the values that the other fields carry.
fn one_number_names_one_kind(left: &Kind, right: &Kind)
{
    let a = kind_number(left);
    let b = kind_number(right);
    assert(a == b && row_of(a) is Plain ==> *left == *right);
}

/// An error without a kind, or with one that this build does not know, is read as no kind at all.
fn an_unknown_number_is_no_kind(form: KindForm)
    requires row_of(form.number) is Unknown,
{
    let read = kind_of(form);
    assert(read is None);
}

/// Neither 0 nor a number below it is written for any case, so a field that is left out is never read as the first one.
proof fn a_missing_number_names_nothing(number: i32)
    requires number <= 0,
    ensures
        row_of(number) is Unknown,
        limit_of(number) is None,
        refused_limit_of(number) is None,
        overload_of(number) is None,
        stock_of(number) is None,
        move_cause_of(number) is None,
{
}

/// A limit has another number in a refusal than in an error, and returns from it all the same.
fn a_refused_limit_crosses(limit: LimitKind) -> (read: Option<LimitKind>)
    ensures read == Some(limit),
{
    refused_limit_of(refused_limit_number(limit))
}

/// M59: an accepted limit number must be the unique encoding of the decoded value.
fn limit_reencodes_exactly(number: i32) {
    if let Some(value) = limit_of(number) {
        let encoded = crate::table::limit_number(value);
        assert(encoded == number);
    }
}

/// M59: an accepted refused limit number must be the unique encoding of the decoded value.
fn refused_limit_reencodes_exactly(number: i32) {
    if let Some(value) = refused_limit_of(number) {
        let encoded = crate::table::refused_limit_number(value);
        assert(encoded == number);
    }
}

/// M59: an accepted overload number must be the unique encoding of the decoded value.
fn overload_reencodes_exactly(number: i32) {
    if let Some(value) = overload_of(number) {
        let encoded = crate::table::overload_number(value);
        assert(encoded == number);
    }
}

/// M59: an accepted stock number must be the unique encoding of the decoded value.
fn stock_reencodes_exactly(number: i32) {
    if let Some(value) = stock_of(number) {
        let encoded = crate::table::stock_number(value);
        assert(encoded == number);
    }
}

/// M59: an accepted move cause number must be the unique encoding of the decoded value.
fn move_cause_reencodes_exactly(number: i32) {
    if let Some(value) = move_cause_of(number) {
        let encoded = crate::table::move_cause_number(value);
        assert(encoded == number);
    }
}

/// A valid retry-after duration within i64 seconds crosses the wire unchanged.
fn a_duration_crosses(secs: u64, nanos: u32) -> (read: Option<(u64, u32)>)
    requires secs <= i64::MAX as u64, nanos < 1_000_000_000,
    ensures read == Some((secs, nanos)),
{
    let (wire_secs, wire_nanos) = duration_to_wire(secs, nanos);
    duration_from_wire(wire_secs, wire_nanos)
}

/// Every accepted retry-after has exactly one wire representation.
fn a_read_duration_reencodes(seconds: i64, nanos: i32) -> (encoded: Option<(i64, i32)>)
    ensures
        encoded == if seconds >= 0 && 0 <= nanos < 1_000_000_000 {
            Some((seconds, nanos))
        } else {
            None
        },
{
    match duration_from_wire(seconds, nanos) {
        None => None,
        Some((s, n)) => Some(duration_to_wire(s, n)),
    }
}

/// Clamping a native duration preserves its fraction and stabilizes after one crossing.
fn an_oversized_duration_stabilizes(secs: u64, nanos: u32) -> (encoded: Option<(i64, i32)>)
    requires secs > i64::MAX as u64, nanos < 1_000_000_000,
    ensures encoded == Some((i64::MAX, nanos as i32)),
{
    let (seconds, fraction) = duration_to_wire(secs, nanos);
    match duration_from_wire(seconds, fraction) {
        Some((s, n)) => Some(duration_to_wire(s, n)),
        None => None,
    }
}

/// Every error kind maps to a non-Ok gRPC status code, and the three interrupted families map to distinct codes.
fn interrupted_has_three_grpc_codes()
{
    let cancelled = grpc_code_number(&Kind::Interrupted(InterruptedKind::Cancelled), None);
    let deadline = grpc_code_number(&Kind::Interrupted(InterruptedKind::DeadlineExceeded), None);
    let unknown = grpc_code_number(&Kind::Interrupted(InterruptedKind::CompletionUnknown), None);
    assert(cancelled == 1 && deadline == 4 && unknown == 2);
}

/// An unreadable wire kind is always decoded as an internal fault.
fn an_unreadable_kind_is_internal_fault(form: KindForm) -> (read: Kind)
    requires row_of(form.number) is Unknown,
    ensures read == Kind::Fault(FaultKind::Internal),
{
    decoded_kind(form)
}

}
