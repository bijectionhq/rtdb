//! A pool whose nodes lose their served logs: who may leave, how often, and what the asked node goes through.

use crate::{contract::Next, exit_limit::*, give_up::*, pace::*};
use vstd::prelude::*;

verus! {

/// **A log that comes back keeps its node.** Whatever was asked and won before, the node doesn't leave.
fn a_log_that_is_back_keeps_its_node(won: bool) -> (out: Turn)
    ensures out == done(Err(Stays::Back)),
{
    let run = GiveUp { stage: Stage::Looking { won } };
    run.on(Told::Back)
}

/// **A word from before the break counts for nothing.** Only nodes that rolled since then are heard, and with none of those the
/// node stays, however many answered.
fn old_words_keep_the_node(ages: [u64; 3], failing: u64) -> (out: Turn)
    requires
        failing >= GIVE_UP_AFTER_MILLIS ==> lasted(),
        forall|i: int| 0 <= i < 3 ==> #[trigger] ages@[i] > failing,
    ensures out matches Next::Done(Err(_)),
{
    let first = match begin(failing) {
        Next::Ask(_, run) => run,
        Next::Done(end) => return Next::Done(end),
    };
    let second = match first.on(Told::Took { age: ages[0], failing }) {
        Next::Ask(_, run) => run,
        Next::Done(end) => return Next::Done(end),
    };
    let third = match second.on(Told::Took { age: ages[1], failing }) {
        Next::Ask(_, run) => run,
        Next::Done(end) => return Next::Done(end),
    };
    third.on(Told::Took { age: ages[2], failing })
}

/// **An unknown answer is never "won".** The node stays, and nothing else of the pool changes.
fn an_unknown_exit_is_not_won() -> (out: Turn)
    ensures out == done(Err(Stays::NotWon)),
{
    let run = GiveUp { stage: Stage::Winning };
    run.on(Told::NotWon)
}

/// The row of a pool. `node` and `at` are what the last write put there.
ghost struct Row {
    node: int,
    at: int,
}

/// One node looks at the row at a time of its own clock. The write lands only over the row that was read.
ghost struct Try {
    node: int,
    now: int,
}

spec fn may(row: Option<Row>, by: Try) -> bool {
    match row {
        None => true,
        Some(row) => row.node != by.node && 0 <= row.at <= by.now && by.now - row.at >= EXIT_EVERY_MILLIS,
    }
}

#[verifier::opaque]
spec fn after(row: Option<Row>, tries: Seq<Try>) -> Option<Row>
    decreases tries.len(),
{
    if tries.len() == 0 {
        row
    } else {
        let held = after(row, tries.drop_last());
        if may(held, tries.last()) { Some(Row { node: tries.last().node, at: tries.last().now }) } else { held }
    }
}

/// The rule that runs writes the row in exactly these cases.
fn the_rule_is_the_one_that_runs(last: Option<LastExit>, now: i64, Ghost(node): Ghost<int>, Ghost(held): Ghost<int>) -> (out: Exit)
    requires
        last matches Some(row) ==> (row.own <==> held == node),
    ensures
        out is Claim <==> may(
            match last { Some(row) => Some(Row { node: held, at: row.at as int }), None => None },
            Try { node, now: now as int },
        ),
        out is Won ==> held == node && last is Some,
{
    exit(last, now)
}

/// **One node in ten minutes.** After any tries, the next node that writes the row does so at least ten minutes after the time
/// that stands there.
proof fn two_exits_are_ten_minutes_apart(row: Option<Row>, tries: Seq<Try>, by: Try)
    requires after(row, tries) != after(row, tries.push(by)), after(row, tries) is Some,
    ensures
        after(row, tries.push(by)) == Some(Row { node: by.node, at: by.now }),
        by.now - after(row, tries)->Some_0.at >= 600_000,
{
    reveal(after);
    assert(tries.push(by).drop_last() =~= tries);
    assert(tries.push(by).last() == by);
}

/// A question that reaches the asked node.
ghost struct Question {
    /// The node's clock, in milliseconds.
    at: int,
    /// Whether a probe would be answered now. A cut off one isn't.
    answers: bool,
}

/// What the asked node knows. `serves` is its own served log.
ghost struct Asked {
    serves: bool,
    last: Option<(int, bool)>,
    probes: Seq<int>,
}

spec fn seen(asked: Asked, at: int) -> Option<LastProbe> {
    match asked.last {
        Some((began, answered)) => Some(LastProbe { age: (at - began) as u64, answered }),
        None => None,
    }
}

/// `replied` is what the code answers.
spec fn questioned(asked: Asked, question: Question, replied: Reply) -> Asked {
    match replied {
        Reply::Probe => Asked { last: Some((question.at, question.answers)), probes: asked.probes.push(question.at), ..asked },
        _ => asked,
    }
}

/// **A failed probe leaves the asked node serving as before, and nobody makes it probe twice in a minute.** A probe
/// writes nothing to the served log, so what is left to change is this node's own knowledge.
fn an_asked_node_serves_on(
    last: Option<LastProbe>, Ghost(asked): Ghost<Asked>, Ghost(question): Ghost<Question>, works: bool,
) -> (out: Reply)
    requires
        works == asked.serves,
        last == seen(asked, question.at),
        asked.last matches Some((began, _)) ==> 0 <= question.at - began <= u64::MAX,
    ensures
        questioned(asked, question, out).serves == asked.serves,
        !works ==> questioned(asked, question, out) == asked,
        out is Probe ==> (asked.last matches Some((began, _)) ==> question.at - began >= 60_000),
        out matches Reply::Repeat { answered } ==> asked.last matches Some((_, known)) && answered == known,
{
    reply(works, last)
}

}
