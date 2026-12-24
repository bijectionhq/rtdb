// What a refusal says after it has crossed the wire. The codecs of `rtdb.error.v1.Error` and of `rtdb.data.v1.Refusal` carry
// the fields, and the table of rtdb-wire alone says what they mean.
use crate::error::{Kind, LimitKind, OutcomeEffect, Remedy};
use crate::table::{
    effect_number, effect_told, kind_form, kind_number, kind_of, limit_of, move_cause_of, one_kind, overload_of, refused_limit_number,
    refused_limit_of, remedy_form, remedy_told, row_of, stock_of, tellable, KindForm,
};
use vstd::prelude::*;

verus! {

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

/// The remedy that was written is the remedy that is read.
fn a_remedy_crosses(remedy: Remedy) -> (read: Option<Remedy>)
    ensures read == Some(remedy),
{
    remedy_told(remedy_form(remedy))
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

}
