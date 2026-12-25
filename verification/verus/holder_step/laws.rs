//! The name against the whole line, with the source behind it.

use crate::holder_step::{Behind, Named, names};
use vstd::prelude::*;

verus! {

/// The position lies at or below every one of the first `count` births. `line` has the position of each birth, the nearest first.
spec fn passes(line: Seq<u64>, position: u64, count: int) -> bool {
    forall|i: int| 0 <= i < count ==> position <= #[trigger] line[i]
}

/// The most distant ancestor that a position reaches past no nearer birth, as `Ancestor::holder` says it.
spec fn at_most(line: Seq<u64>, position: u64) -> Option<usize>
    decreases line.len(),
{
    if line.len() == 0 {
        None
    } else if passes(line, position, line.len() as int) {
        Some((line.len() - 1) as usize)
    } else {
        at_most(line.drop_last(), position)
    }
}

/// LAW: with the source as one more ancestor behind the line, the search of the whole line gives the same name.
proof fn longer(line: Seq<u64>, through: u64, position: u64)
    requires
        line.len() < usize::MAX,
    ensures
        passes(line, position, line.len() as int) && position <= through
            ==> at_most(line.push(through), position) == Some(line.len() as usize),
        !(passes(line, position, line.len() as int) && position <= through)
            ==> at_most(line.push(through), position) == at_most(line, position),
{
    let whole = line.push(through);
    assert(whole.drop_last() =~= line);
    assert(whole[line.len() as int] == through);
    assert forall|i: int| 0 <= i < line.len() implies whole[i] == line[i] by {}
    if passes(line, position, line.len() as int) && position <= through {
        assert(passes(whole, position, whole.len() as int));
    } else if passes(whole, position, whole.len() as int) {
        assert forall|i: int| 0 <= i < line.len() implies position <= #[trigger] line[i] by { assert(whole[i] == line[i]); }
        assert(position <= whole[line.len() as int]);
        assert(false);
    }
}

proof fn within(line: Seq<u64>, position: u64)
    requires
        line.len() <= usize::MAX,
    ensures
        at_most(line, position) matches Some(at) ==> at < line.len(),
        passes(line, position, line.len() as int) && line.len() > 0 ==> at_most(line, position) == Some((line.len() - 1) as usize),
        at_most(line, position) == Some((line.len() - 1) as usize) && line.len() > 0 ==> passes(line, position, line.len() as int),
    decreases line.len(),
{
    if line.len() > 0 { within(line.drop_last(), position); }
}

fn the_name_is_that_of_the_whole_line(Ghost(line): Ghost<Seq<u64>>, listed: usize, found: Option<usize>, through: u64, position: u64)
    -> (out: Named)
    requires
        listed == line.len(),
        listed < usize::MAX,
        found == at_most(line, position),
    ensures
        match at_most(line.push(through), position) {
            None => out is Own,
            Some(at) => if at == listed { out is Source } else { out == Named::Listed(at) },
        },
{
    proof {
        within(line, position);
        longer(line, through, position);
    }
    names(found, listed, Behind::Source { through }, position)
}

}
