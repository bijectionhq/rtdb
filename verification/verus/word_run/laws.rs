//! What stands before the keys of a word are made durable.

use crate::{contract::Law, word_run::*};
use vstd::prelude::*;

verus! {

/// No keys last for a word that is not stored, or that was stored while a writer was awake.
proof fn keys_come_only_behind_the_word<E>(run: WordRun<E>)
    requires
        <WordRun<E> as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::awaits(&run, Ask::Keys),
    ensures
        based(),
        worded(),
{
}

}
