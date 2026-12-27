//! The stable lifecycle receipt tags. Retired tags stay unused.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Tag {
    Create, Fork, Drop, Restore, Suspend, Resume, MovePool, EditHistoryWindow,
    ClearQuarantine, SealTerminal, Extension,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(tag: Tag, byte: u8) -> bool {
    match tag {
        Tag::Create => byte == 1,
        Tag::Fork => byte == 2,
        Tag::Drop => byte == 3,
        Tag::Restore => byte == 4,
        Tag::Suspend => byte == 5,
        Tag::Resume => byte == 6,
        Tag::MovePool => byte == 7,
        Tag::EditHistoryWindow => byte == 8,
        Tag::ClearQuarantine => byte == 9,
        Tag::SealTerminal => byte == 11,
        Tag::Extension => byte == 22,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(tag, out),
))]
pub(super) const fn request_tag(tag: Tag) -> u8 {
    match tag {
        Tag::Create => 1,
        Tag::Fork => 2,
        Tag::Drop => 3,
        Tag::Restore => 4,
        Tag::Suspend => 5,
        Tag::Resume => 6,
        Tag::MovePool => 7,
        Tag::EditHistoryWindow => 8,
        Tag::ClearQuarantine => 9,
        Tag::SealTerminal => 11,
        Tag::Extension => 22,
    }
}
