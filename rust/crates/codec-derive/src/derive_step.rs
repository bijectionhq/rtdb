//! What the next variant of an enum gets for a tag, or why its declaration has no one form.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::codec_step::{declares_alike, is_free, tag_of};
#[cfg(verus_keep_ghost)]
use super::codec_step::{alike, distinct, tag_at};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum VariantTag {
    Takes(u8),
    /// It declares a tag where the variants before it did not, or the other way around.
    Mixed,
    /// A byte does not hold its place.
    Full,
    /// A variant before it has the tag.
    Shared,
}

/// The tag of the variant at `place`, behind variants with `tags` of which the first declared its own if `first` says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Mixed <==> !alike(first, declared is Some),
        out is Full <==> alike(first, declared is Some) && tag_at(declared, place as int) > 255,
        out is Shared ==> tags@.contains(tag_at(declared, place as int) as u8),
        out matches VariantTag::Takes(tag) ==> {
            &&& tag == tag_at(declared, place as int)
            &&& !tags@.contains(tag)
            &&& distinct(tags@) ==> distinct(tags@.push(tag))
        },
))]
pub(crate) fn variant_tag(tags: &[u8], first: Option<bool>, declared: Option<u8>, place: usize) -> VariantTag {
    if !declares_alike(first, declared.is_some()) {
        return VariantTag::Mixed;
    }
    match tag_of(declared, place) {
        None => VariantTag::Full,
        Some(tag) => if is_free(tags, tag) { VariantTag::Takes(tag) } else { VariantTag::Shared },
    }
}

pub(crate) enum TagRefusal { Mixed, Full, Shared }

/// Only accepted tags advance the declaration mode and the ordered byte table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        choice matches VariantTag::Takes(tag) ==> out is Ok && final(tags)@ == old(tags)@.push(tag)
            && *final(mode) == Some(declared),
        out == Err(TagRefusal::Mixed) <==> choice is Mixed,
        out == Err(TagRefusal::Full) <==> choice is Full,
        out == Err(TagRefusal::Shared) <==> choice is Shared,
        out is Err ==> final(tags)@ == old(tags)@ && *final(mode) == *old(mode),
))]
pub(crate) fn take_tag(
    choice: VariantTag, declared: bool, tags: &mut Vec<u8>, mode: &mut Option<bool>,
) -> Result<(), TagRefusal> {
    match choice {
        VariantTag::Takes(tag) => {
            tags.push(tag);
            *mode = Some(declared);
            Ok(())
        }
        VariantTag::Mixed => Err(TagRefusal::Mixed),
        VariantTag::Full => Err(TagRefusal::Full),
        VariantTag::Shared => Err(TagRefusal::Shared),
    }
}
