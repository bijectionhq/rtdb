//! Order-independent multipart expiry, the objects of a covering lifecycle rule and the delimiters of one conditional write.

use crate::open_w47_step::{RuleScope, Selection, covers, leads, opaque, seconds, shortest, single_tag};
use vstd::prelude::*;

verus! {

proof fn rule_order_preserves_expiry(
    held: i32,
    first_enabled: bool, first_covering: bool, first: Option<i32>,
    second_enabled: bool, second_covering: bool, second: Option<i32>,
)
    requires held >= 0,
    ensures
        seconds(shortest(shortest(held, first_enabled, first_covering, first), second_enabled, second_covering, second))
            == seconds(shortest(shortest(held, second_enabled, second_covering, second), first_enabled, first_covering, first)),
{
}

proof fn enabled_limit_survives_later_rules(days: i32, enabled: bool, covering: bool, next: Option<i32>)
    requires days > 0,
    ensures
        0 < seconds(shortest(shortest(0, true, true, Some(days)), enabled, covering, next)) <= seconds(days),
        seconds(days) > 0,
{
}

/// S3 applies a part of a rule to an object that meets each condition that the part states.
spec fn applies(part: Selection<'_>, key: Seq<u8>, tagged: bool, larger: bool, smaller: bool) -> bool {
    leads(part.prefix, key) && (part.tagged ==> tagged) && (part.larger ==> larger) && (part.smaller ==> smaller)
}

spec fn governs(scope: RuleScope<'_>, key: Seq<u8>, tagged: bool, larger: bool, smaller: bool) -> bool {
    leads(scope.legacy, key) && match scope.filter {
        None => true,
        Some(filter) => applies(filter.own, key, tagged, larger, smaller) && match filter.both {
            None => true,
            Some(both) => applies(both, key, tagged, larger, smaller),
        },
    }
}

proof fn a_longer_key_keeps_the_prefix(prefix: Option<&[u8]>, mount: Seq<u8>, key: Seq<u8>)
    requires leads(prefix, mount), mount.len() <= key.len(), key.take(mount.len() as int) == mount,
    ensures leads(prefix, key),
{
    match prefix {
        Some(stated) => {
            assert(key.take(stated@.len() as int) =~= key.take(mount.len() as int).take(stated@.len() as int));
        }
        None => {}
    }
}

proof fn a_covering_rule_governs_every_object_of_the_mount(
    scope: RuleScope<'_>, mount: Seq<u8>, key: Seq<u8>, tagged: bool, larger: bool, smaller: bool,
)
    requires covers(scope, mount), mount.len() <= key.len(), key.take(mount.len() as int) == mount,
    ensures governs(scope, key, tagged, larger, smaller),
{
    a_longer_key_keeps_the_prefix(scope.legacy, mount, key);
    match scope.filter {
        Some(filter) => {
            a_longer_key_keeps_the_prefix(filter.own.prefix, mount, key);
            match filter.both {
                Some(both) => a_longer_key_keeps_the_prefix(both.prefix, mount, key),
                None => {}
            }
        }
        None => {}
    }
}

proof fn single_tag_excludes_list_separators(tag: Seq<u8>, i: int)
    requires single_tag(tag), 1 <= i < tag.len() - 1,
    ensures tag[i] != 44, tag[i] != tag[0], tag[i] != tag[tag.len() - 1],
{
    assert(opaque(tag[i]));
}

}
