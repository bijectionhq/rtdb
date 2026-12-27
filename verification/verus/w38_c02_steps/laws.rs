//! Composition laws for the feeds and reads of a hosted database, and for the rows that an index counts wrong for good.

use crate::{
    database_w38_step::{self as database, End, Followed, Following, Opening, Word},
    left_counts_step as left,
};
use vstd::prelude::*;

verus! {

/// Except for a page, what ends a feed before its registration ends it afterwards with the same answer.
proof fn a_feed_ends_alike_before_and_after_its_registration<F, A>(word: Word<F, A>)
    requires !(word is Page),
    ensures
        database::opened(word) matches Opening::Ends(told) ==> database::heeded(word) == Following::<F, A>::Ends(told),
        database::heeded(word) matches Following::Ends(told) ==> database::opened(word) == Opening::<F, A>::Ends(told),
{
}

/// Before the registration and after it, a page reaches the caller unchanged.
proof fn a_page_always_reaches_the_caller<F, A>(page: F)
    ensures
        database::opened(Word::<F, A>::Page(page)) == Opening::<F, A>::Ends(Ok(page)),
        database::heeded(Word::<F, A>::Page(page)) == Following::<F, A>::Answers(page),
        database::followed::<F, A>(Ok(page)) == Followed::<F, A>::Returns(Ok(page)),
{
}

/// Only a feed that broke is opened again, so a judgement of the request always reaches the caller.
proof fn only_a_broken_feed_is_opened_again<F, A>(told: Result<F, End<A>>)
    ensures
        database::followed(told) is Reopens ==> told is Err,
        told matches Err(End::Failed(anomaly)) ==> database::followed(told) == Followed::<F, A>::Returns(Err(anomaly)),
{
}

/// A feed that never opened is opened again exactly if its failure is worth another send.
proof fn a_feed_that_never_opened_repeats_only_what_may_repeat<F, A>(repeatable: bool, anomaly: A)
    ensures
        database::followed::<F, A>(Err(database::ended(repeatable, anomaly))) is Reopens <==> repeatable,
{
}

/// The idle feeds never pass their bound, and one that is kept is held.
proof fn idle_feeds_stay_within_their_bound(held: int, most: int)
    requires 0 <= held <= most, 0 < most,
    ensures 0 < database::held_after(held, most) <= most,
{
}

/// A read that leaves a record goes out once.
proof fn a_recorded_read_has_one_copy(exact: bool)
    ensures !database::repeatable(exact, true),
{
}

/// A count never goes down and never leaves its type, and it stands still only when it is full.
proof fn a_count_never_goes_down(rows: int)
    requires 0 <= rows <= u64::MAX,
    ensures
        rows <= left::counted(rows) <= u64::MAX,
        left::counted(rows) == rows ==> rows == u64::MAX,
{
}

/// Of two indexes, the one that counted more rows wrong is never told of fewer after both take one more.
proof fn counts_keep_their_order(fewer: int, more: int)
    requires 0 <= fewer <= more <= u64::MAX,
    ensures left::counted(fewer) <= left::counted(more),
{
}

}
