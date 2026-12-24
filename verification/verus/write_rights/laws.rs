// What the rights of a write are for, and where the paths agree.

use crate::effect_use::{Does, EffectUse};
use crate::grant_step::{Grant, Told, grant, granted, holds};
use crate::write_step::{WriteBits, WritePath, WriteUse, holds_needs, needed_bits, needs};
use crate::set::{Right, RightSet};
use vstd::prelude::*;

verus! {

/// No path asks less than what the write does, so none is a way round a right.
proof fn a_write_needs_the_right_of_all_that_it_does(path: WritePath, used: WriteUse)
    ensures
        used.erases ==> needs(path, used).erase,
        used.writes ==> needs(path, used).write,
        used.reads ==> needs(path, used).read,
{}

/// Every path asks for some right, also of a write that does nothing on a path that names its effects.
proof fn no_effect_goes_without_a_right(path: WritePath, used: WriteUse)
    requires used.erases || used.writes || used.reads || !(path is Typed),
    ensures needs(path, used).erase || needs(path, used).write || needs(path, used).read,
{}

/// Every path asks the same rights of a write that has an effect other than an erase.
proof fn the_paths_agree_on_an_ordinary_write(one: WritePath, other: WritePath, used: WriteUse)
    requires used.writes,
    ensures needs(one, used) == needs(other, used),
{}

/// Only a session asks for Write where every effect erases.
proof fn only_a_session_asks_write_of_an_erase_alone(path: WritePath, reads: bool)
    ensures needs(path, WriteUse { erases: true, writes: false, reads }).write == (path is Session),
{}

/// Erase is asked only of a write that erases, so no other write needs that right.
proof fn erase_is_asked_only_of_an_erase(path: WritePath, used: WriteUse)
    ensures needs(path, used).erase == used.erases,
{}

/// A grant that admits a request holds each right that the request names, so no part of a request goes unasked.
proof fn an_admitted_request_holds_each_right(held: u16, needed: u16, right: u16, told: Told)
    requires granted(held, needed, told) is Whole, holds(needed, right),
    ensures holds(held, right),
{
    assert(held & needed == needed && needed & right == right ==> held & right == right) by (bit_vector);
}

/// A request that names no right is refused by every grant.
proof fn a_request_without_a_right_is_refused(held: u16, told: Told)
    ensures !(granted(held, 0, told) is Whole),
{}

/// Only a grant that may read is told as one, and only to a request that needs Write and that it does not admit.
proof fn a_grant_is_told_as_read_only_to_a_writer_alone(held: u16, needed: u16, told: Told)
    requires granted(held, needed, told) is ReadOnly,
    ensures holds(held, told.read), holds(needed, told.write), !holds(held, told.write), !holds(held, needed),
{
    let write = told.write;
    assert(held & write != write && needed & write == write ==> held & needed != needed) by (bit_vector);
}

/// A wider grant admits all that a narrower one admits.
proof fn a_wider_grant_admits_no_less(held: u16, wider: u16, needed: u16, told: Told)
    requires granted(held, needed, told) is Whole, holds(wider, held),
    ensures granted(wider, needed, told) is Whole,
{
    assert(wider & held == held && held & needed == needed ==> wider & needed == needed) by (bit_vector);
}

// LAW: who may open a write whose statements are not known has the rights of every later statement that does not erase.
proof fn an_open_write_covers_all_but_an_erase(used: WriteUse, open: WriteUse)
    requires !used.erases, open == (WriteUse { erases: false, writes: true, reads: true }),
    ensures ({
        let held = needs(WritePath::Session, open);
        let asked = needs(WritePath::Session, used);
        &&& !asked.erase && !held.erase
        &&& asked.write ==> held.write
        &&& asked.read ==> held.read
    }),
{
}

proof fn zero_holds_nothing(right: u16)
    ensures 0u16 & right == 0u16,
{
    assert(0u16 & right == 0u16) by (bit_vector);
}

/// A grant admits a write exactly if it holds each right that the write needs on its path, and one that needs none is admitted
/// by nobody.
pub(crate) fn a_grant_admits_what_the_write_needs(held: u16, path: WritePath, used: WriteUse, bits: WriteBits, told: Told)
    requires bits.erase != 0, bits.write != 0, bits.read != 0,
{
    let needed = needed_bits(path, used, bits);
    let answer = grant(held, needed, told);
    let ghost asked = needs(path, used);
    proof {
        zero_holds_nothing(needed);
        assert(0u16 & bits.erase == 0u16) by { zero_holds_nothing(bits.erase); }
        assert(0u16 & bits.write == 0u16) by { zero_holds_nothing(bits.write); }
        assert(0u16 & bits.read == 0u16) by { zero_holds_nothing(bits.read); }
        assert(held & needed == needed <==> holds_needs(held, asked, bits));
        assert(needed == 0 <==> holds_needs(0, asked, bits));
    }
    assert(answer is Whole <==> (asked.erase || asked.write || asked.read) && holds_needs(held, asked, bits));
}

/// A right alone admits its own work and no other: who may only read can neither write nor erase, who may only write learns
/// nothing of stored rows, and Erase does not follow from Write.
pub(crate) fn a_right_alone_admits_its_own_work(right: Right, path: WritePath, used: WriteUse) {
    let out = RightSet::only(right).grant(RightSet::of_write(path, used));
    assert(out is Whole ==> {
        &&& used.erases ==> right == Right::Erase
        &&& used.writes ==> right == Right::Write
        &&& used.reads ==> right == Right::Read
    });
}

/// A set that grows by one right gains that right and nothing else.
pub(crate) fn a_grant_grows_by_what_is_named(held: RightSet, right: Right, other: Right) {
    let before = held.contains(other);
    let after = held.with(right).contains(other);
    assert(after == (before || other == right));
}

/// An effect that was counted asks for its right on every path, whatever is counted after it and whatever the other branch does.
pub(crate) fn a_counted_effect_is_asked(before: EffectUse, does: Does, later: Does, other: EffectUse, path: WritePath, reads: bool) {
    let used = before.with(does).with(later).and(other);
    let ghost asked = needs(path, WriteUse { erases: used.erases, writes: used.writes, reads });
    assert(does is Erases ==> asked.erase);
    assert(does is Writes ==> asked.write);
}

}
