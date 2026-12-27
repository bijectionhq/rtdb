//! Order-independent multipart expiry and the delimiters of one conditional write.

use crate::open_w47_step::{longest, opaque, seconds, single_tag};
use vstd::prelude::*;

verus! {

proof fn rule_order_preserves_expiry(
    held: i32, first_enabled: bool, first: Option<i32>, second_enabled: bool, second: Option<i32>,
)
    requires held >= 0,
    ensures
        seconds(longest(longest(held, first_enabled, first), second_enabled, second))
            == seconds(longest(longest(held, second_enabled, second), first_enabled, first)),
{
}

proof fn enabled_limit_survives_later_rules(days: i32, enabled: bool, next: Option<i32>)
    requires days > 0,
    ensures
        seconds(longest(longest(0, true, Some(days)), enabled, next)) >= seconds(days),
        seconds(days) > 0,
{
}

proof fn single_tag_excludes_list_separators(tag: Seq<u8>, i: int)
    requires single_tag(tag), 1 <= i < tag.len() - 1,
    ensures tag[i] != 44, tag[i] != tag[0], tag[i] != tag[tag.len() - 1],
{
    assert(opaque(tag[i]));
}

}
