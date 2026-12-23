// What the rights of a write are for, and where the paths agree.

use crate::write_step::{WritePath, WriteUse, needs};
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

}
