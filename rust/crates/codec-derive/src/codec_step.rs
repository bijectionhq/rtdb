//! Which declarations of a record have one stored form, which tag each variant gets, and where the tree of fields parts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The stored form of a struct.
#[derive(Clone, Copy)]
pub(crate) enum RecordForm {
    /// Its tag, then the bytes of its fields.
    Tagged(u8),
    /// The bytes of its fields alone.
    Plain,
    /// It would have no byte at all.
    Empty,
}

/// What an enum declares, as far as its stored form goes.
#[derive(Clone, Copy)]
pub(crate) enum EnumForm {
    /// The enum itself has a tag, which belongs to its variants.
    Misplaced,
    /// It has no variant, so no value.
    Empty,
    Arms,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The tag of the variant at a place: the declared one, or the place itself.
pub open spec fn tag_at(declared: Option<u8>, place: int) -> int {
    match declared { Some(tag) => tag as int, None => place }
}

/// Either every variant declares its tag or none does, by what the first one did.
pub open spec fn alike(first: Option<bool>, declares: bool) -> bool {
    first is Some ==> first->0 == declares
}

/// No two variants have one tag.
pub open spec fn distinct(tags: Seq<u8>) -> bool {
    forall|i: int, j: int| 0 <= i < j < tags.len() ==> #[trigger] tags[i] != #[trigger] tags[j]
}

}

/// Whether a declaration is a concrete type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> parameters > 0))]
pub(crate) fn is_concrete(parameters: usize) -> bool {
    parameters == 0
}

/// Whether an attribute is the first `tag` of its item.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!names_tag || tagged)))]
pub(crate) fn is_first_tag(names_tag: bool, tagged: bool) -> bool {
    names_tag && !tagged
}

/// Whether a variant declares a tag exactly where the variants before it did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> alike(first, declares)))]
pub(crate) fn declares_alike(first: Option<bool>, declares: bool) -> bool {
    match first {
        Some(first) => first == declares,
        None => true,
    }
}

/// The tag of the variant at `place`, or none where a byte does not hold its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> tag_at(declared, place as int) > 255,
        out matches Some(tag) ==> tag == tag_at(declared, place as int),
))]
pub(crate) fn tag_of(declared: Option<u8>, place: usize) -> Option<u8> {
    match declared {
        Some(tag) => Some(tag),
        None => if place <= 255 { Some(place as u8) } else { None },
    }
}

/// Whether no variant so far has this tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !tags@.contains(tag), out && distinct(tags@) ==> distinct(tags@.push(tag)),
))]
pub(crate) fn is_free(tags: &[u8], tag: u8) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= tags@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] tags@[i] != tag,
        decreases tags@.len() - at,
    ))]
    while at < tags.len() {
        if tags[at] == tag {
            #[cfg(verus_keep_ghost)]
            proof! { assert(tags@[at as int] == tag); }
            return false;
        }
        at += 1;
    }
    true
}

/// Where a tree of `leaves` parts, so that neither side is empty and none is more than one leaf larger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= leaves,
        leaves >= 2 ==> 0 < out && out < leaves,
        out <= leaves - out && leaves - out <= out + 1,
))]
pub(crate) fn parting(leaves: usize) -> usize {
    leaves / 2
}

/// The form of a struct with this tag and this many fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        RecordForm::Tagged(first) => tag == Some(first),
        RecordForm::Plain => tag is None && fields > 0,
        RecordForm::Empty => tag is None && fields == 0,
    },
))]
pub(crate) fn record_form(tag: Option<u8>, fields: usize) -> RecordForm {
    match tag {
        Some(tag) => RecordForm::Tagged(tag),
        None => if fields == 0 { RecordForm::Empty } else { RecordForm::Plain },
    }
}

/// The form of an enum with this many variants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Misplaced <==> tagged,
        out is Empty <==> (!tagged && variants == 0),
        out is Arms <==> (!tagged && variants > 0),
))]
pub(crate) fn enum_form(tagged: bool, variants: usize) -> EnumForm {
    if tagged {
        EnumForm::Misplaced
    } else if variants == 0 {
        EnumForm::Empty
    } else {
        EnumForm::Arms
    }
}

/// Whether a reader outside the module may unfold a record: the record and each of its fields are public.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (public && forall|i: int| 0 <= i < fields@.len() ==> #[trigger] fields@[i]),
))]
pub(crate) fn unfolds(public: bool, fields: &[bool]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= fields@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] fields@[i],
        decreases fields@.len() - at,
    ))]
    while at < fields.len() {
        if !fields[at] {
            return false;
        }
        at += 1;
    }
    public
}

/// Whether the pack of a shape borrows anything, so that it needs a lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> fields == 0))]
pub(crate) fn borrows(fields: usize) -> bool {
    fields != 0
}
