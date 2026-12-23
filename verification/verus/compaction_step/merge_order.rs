//! A whole rewrite: every row its merge took is in the outputs, in merge order, or was left out for a reason found of it.
//!
//! A row here is what the merge asks its last question of, or a row left out before that. A row that a newer one of its
//! time split is one row for each part, and the parts share the answers from before the split. The place of a row is its
//! number in merge order.
//!
//! The walk below asks and counts with the production `judge`. That `merge.rs` takes its rows in merge order, asks each
//! question of a row in turn until one decides, and writes a row where it is kept, is read in the source.

use crate::account::Tally;
use crate::dealt::Dealt;
use crate::row_fate::{excuses, fits, judge, keeps, Fate, Found};
use vstd::prelude::*;

verus! {

/// `written` holds places of kept rows only, each at most once and in ascending order, where `kept` says of the rows from
/// `place` on whether each is kept. `written` lists the rows in the order in which they were written, over every output.
// lean-link: compaction_step = RTDB.Repr.Account.inMergeOrder
pub open spec fn in_merge_order(written: Seq<u64>, kept: Seq<bool>, place: int) -> bool
    decreases kept.len(),
{
    if kept.len() == 0 {
        written.len() == 0
    } else if written.len() > 0 && written[0] as int == place {
        kept[0] && in_merge_order(written.drop_first(), kept.drop_first(), place + 1)
    } else {
        in_merge_order(written, kept.drop_first(), place + 1)
    }
}

/// How many rows are kept.
// lean-link: compaction_step = RTDB.Repr.Account.keptCount
pub open spec fn kept_count(kept: Seq<bool>) -> int
    decreases kept.len(),
{
    if kept.len() == 0 {
        0
    } else if kept[0] {
        1 + kept_count(kept.drop_first())
    } else {
        kept_count(kept.drop_first())
    }
}

/// `in_merge_order` says what its name does: the places ascend, and each is that of a kept row.
pub proof fn what_is_written_was_kept_and_ascends(written: Seq<u64>, kept: Seq<bool>, place: int)
    requires in_merge_order(written, kept, place),
    ensures
        forall|i: int| 0 <= i < written.len() ==> place <= #[trigger] written[i] && written[i] < place + kept.len()
            && kept[written[i] - place],
        forall|i: int, j: int| 0 <= i < j < written.len() ==> #[trigger] written[i] < #[trigger] written[j],
    decreases kept.len(),
{
    if kept.len() == 0 {
    } else if written.len() > 0 && written[0] as int == place {
        let later = written.drop_first();
        let rest = kept.drop_first();
        what_is_written_was_kept_and_ascends(later, rest, place + 1);
        assert forall|i: int| 0 <= i < written.len() implies place <= #[trigger] written[i]
            && written[i] < place + kept.len() && kept[written[i] - place] by {
            if i > 0 {
                assert(written[i] == later[i - 1]);
                assert(kept[written[i] - place] == rest[later[i - 1] - (place + 1)]);
            }
        }
        assert forall|i: int, j: int| 0 <= i < j < written.len() implies #[trigger] written[i] < #[trigger] written[j] by {
            assert(written[j] == later[j - 1]);
            if i > 0 { assert(written[i] == later[i - 1]); }
        }
    } else {
        let rest = kept.drop_first();
        what_is_written_was_kept_and_ascends(written, rest, place + 1);
        assert forall|i: int| 0 <= i < written.len() implies place <= #[trigger] written[i]
            && written[i] < place + kept.len() && kept[written[i] - place] by {
            assert(kept[written[i] - place] == rest[written[i] - (place + 1)]);
        }
    }
}

/// The outputs hold no more rows than were kept.
pub proof fn no_more_is_written_than_kept(written: Seq<u64>, kept: Seq<bool>, place: int)
    requires in_merge_order(written, kept, place),
    ensures written.len() <= kept_count(kept),
    decreases kept.len(),
{
    if kept.len() == 0 {
    } else if written.len() > 0 && written[0] as int == place {
        no_more_is_written_than_kept(written.drop_first(), kept.drop_first(), place + 1);
    } else {
        no_more_is_written_than_kept(written, kept.drop_first(), place + 1);
    }
}

/// Outputs in merge order that hold as many rows as were kept hold each of them. So a row lost at a write leaves the
/// outputs short of the count, and the rewrite is refused. `row` is the number of a kept row from `place` on.
pub proof fn as_many_as_were_kept_are_all_of_them(written: Seq<u64>, kept: Seq<bool>, place: int, row: int)
    requires in_merge_order(written, kept, place), written.len() >= kept_count(kept), 0 <= row < kept.len(), kept[row],
    ensures exists|i: int| 0 <= i < written.len() && #[trigger] written[i] == place + row,
    decreases kept.len(),
{
    let rest = kept.drop_first();
    if written.len() > 0 && written[0] as int == place {
        if row == 0 {
            assert(written[0] == place + row);
        } else {
            let later = written.drop_first();
            assert(rest[row - 1] == kept[row]);
            as_many_as_were_kept_are_all_of_them(later, rest, place + 1, row - 1);
            let i = choose|i: int| 0 <= i < later.len() && #[trigger] later[i] == place + 1 + (row - 1);
            assert(written[i + 1] == later[i]);
        }
    } else {
        no_more_is_written_than_kept(written, rest, place + 1);
        assert(!kept[0]);
        assert(rest[row - 1] == kept[row]);
        as_many_as_were_kept_are_all_of_them(written, rest, place + 1, row - 1);
        let i = choose|i: int| 0 <= i < written.len() && #[trigger] written[i] == place + 1 + (row - 1);
        assert(written[i] == place + row);
    }
}

/// Writing the next row where it is kept keeps the order and the count.
proof fn the_next_row_keeps_the_order(written: Seq<u64>, kept: Seq<bool>, place: int, goes: bool, next: u64)
    requires in_merge_order(written, kept, place), next == place + kept.len(),
    ensures
        in_merge_order(if goes { written.push(next) } else { written }, kept.push(goes), place),
        kept_count(kept.push(goes)) == kept_count(kept) + if goes { 1int } else { 0 },
    decreases kept.len(),
{
    reveal_with_fuel(in_merge_order, 3);
    reveal_with_fuel(kept_count, 3);
    let rows = kept.push(goes);
    let rest = kept.drop_first();
    if kept.len() == 0 {
        assert(rows.drop_first() =~= Seq::empty());
        assert(rows[0] == goes);
        if goes { assert(written.push(next).drop_first() =~= Seq::empty()); }
    } else {
        assert(rows.drop_first() =~= rest.push(goes));
        assert(rows[0] == kept[0]);
        if written.len() > 0 && written[0] as int == place {
            the_next_row_keeps_the_order(written.drop_first(), rest, place + 1, goes, next);
            assert(written.push(next).drop_first() =~= written.drop_first().push(next));
            assert(written.push(next)[0] == written[0]);
        } else {
            the_next_row_keeps_the_order(written, rest, place + 1, goes, next);
            if written.len() > 0 { assert(written.push(next)[0] == written[0]); } else { assert(written.push(next)[0] == next); }
        }
    }
}

/// `out` is what the first answer that decides says, and every answer before it left the row to the next question.
pub(crate) open spec fn decided_at(answers: Seq<Found>, out: Fate, last: int) -> bool {
    &&& 0 <= last < answers.len()
    &&& !(out is Stays)
    &&& fits(out, answers[last])
    &&& forall|k: int| 0 <= k < last ==> fits(Fate::Stays, #[trigger] answers[k])
}

/// `out` is the fate of a row by its `answers`.
pub(crate) open spec fn ends(answers: Seq<Found>, out: Fate) -> bool { exists|last: int| #[trigger] decided_at(answers, out, last) }

/// The questions of a row come to an end: the last one decides.
pub(crate) open spec fn decidable(answers: Seq<Found>) -> bool {
    answers.len() > 0 && !fits(Fate::Stays, answers[answers.len() - 1])
}

/// The last question of a merge always decides, whatever was found.
pub(crate) proof fn the_merge_decides_every_row_it_reaches(behind: bool, erase: bool, until: Option<i64>)
    ensures !fits(Fate::Stays, Found::Merged { behind, erase, until }),
{
    let found = Found::Merged { behind, erase, until };
    if behind {
        assert(excuses(crate::account::Reason::Marked, found));
    } else if !erase && until is None {
        assert(excuses(crate::account::Reason::Superseded, found));
    }
}

/// One row: each question in turn, until one decides.
fn asked(answers: &Vec<Found>, tally: Tally) -> (out: (Tally, Fate))
    requires decidable(answers@),
    ensures
        ends(answers@, out.1),
        out.0.kept == if out.1 is Kept { crate::account::one_more(tally.kept) } else { tally.kept },
{
    let mut cur = tally;
    let len = answers.len();
    let mut count: usize = 0;
    loop
        invariant
            count < len, len == answers@.len(), decidable(answers@), cur.kept == tally.kept,
            forall|k: int| 0 <= k < count ==> fits(Fate::Stays, #[trigger] answers@[k]),
        decreases answers@.len() - count,
    {
        let (next, out) = judge(cur, &answers[count]);
        match out {
            Fate::Stays => {
                assert(fits(Fate::Stays, answers@[count as int]));
                assert(count != answers@.len() - 1);
                assert(count + 1 < answers@.len());
                assert(!keeps(answers@[count as int]));
                cur = next;
                count += 1;
            }
            Fate::Kept(until) => {
                assert(fits(Fate::Kept(until), answers@[count as int]));
                assert(keeps(answers@[count as int]));
                assert(decided_at(answers@, Fate::Kept(until), count as int));
                return (next, Fate::Kept(until));
            }
            Fate::Left(why) => {
                assert(fits(Fate::Left(why), answers@[count as int]));
                assert(!keeps(answers@[count as int]));
                assert(decided_at(answers@, Fate::Left(why), count as int));
                return (next, Fate::Left(why));
            }
        }
    }
}

/// Which of the rows are kept.
pub(crate) open spec fn kept_of(fates: Seq<Fate>) -> Seq<bool> { Seq::new(fates.len(), |i: int| fates[i] is Kept) }

/// The law of a whole rewrite, over every question it asks. `rows` are the answers for each row in merge order, and the
/// result is the places of the rows written, the fate of each row, and the counts.
///
/// Every row is written, or left out for a reason that one of its own answers gives. The outputs keep merge order, and
/// hold as many rows as the counts say were kept. `RTDB.Link.compaction_step.a_rewrite_loses_nothing` takes the last three
/// of these to Lean `RTDB.Repr.Account.nothing_lost`, for any outputs in merge order that hold that many rows.
fn every_row_is_written_or_left_for_a_true_reason(rows: &[Vec<Found>]) -> (out: (Vec<u64>, Vec<Fate>, Tally))
    requires rows@.len() < u64::MAX, forall|r: int| 0 <= r < rows@.len() ==> decidable(#[trigger] rows@[r]@),
    ensures
        out.1@.len() == rows@.len(),
        forall|r: int| 0 <= r < rows@.len() ==> ends(rows@[r]@, #[trigger] out.1@[r]),
        forall|r: int| 0 <= r < rows@.len() ==> #[trigger] out.1@[r] is Left
            || exists|i: int| 0 <= i < out.0@.len() && #[trigger] out.0@[i] == r,
        in_merge_order(out.0@, kept_of(out.1@), 0),
        out.2.kept == kept_count(kept_of(out.1@)),
        out.0@.len() == out.2.kept,
{
    let mut written: Vec<u64> = Vec::new();
    let mut fates: Vec<Fate> = Vec::new();
    let mut tally = Tally {
        read: 0, split: 0, kept: 0, capped: 0, unowned: 0, overwritten: 0, expired: 0, masked: 0, marked: 0, superseded: 0,
        dropped: 0,
    };
    let mut row: usize = 0;
    while row < rows.len()
        invariant
            row <= rows@.len(), rows@.len() < u64::MAX,
            forall|r: int| 0 <= r < rows@.len() ==> decidable(#[trigger] rows@[r]@),
            fates@.len() == row,
            forall|r: int| 0 <= r < row ==> ends(rows@[r]@, #[trigger] fates@[r]),
            in_merge_order(written@, kept_of(fates@), 0),
            tally.kept == kept_count(kept_of(fates@)), written@.len() == tally.kept, tally.kept <= row,
        decreases rows@.len() - row,
    {
        let (next, out) = asked(&rows[row], tally);
        let goes = match &out { Fate::Kept(_) => true, _ => false };
        proof {
            the_next_row_keeps_the_order(written@, kept_of(fates@), 0, goes, row as u64);
            assert(kept_of(fates@.push(out)) =~= kept_of(fates@).push(goes));
        }
        if goes { written.push(row as u64); }
        fates.push(out);
        tally = next;
        row += 1;
    }
    let out = (written, fates, tally);
    proof {
        assert forall|r: int| 0 <= r < rows@.len() implies #[trigger] out.1@[r] is Left
            || exists|i: int| 0 <= i < out.0@.len() && #[trigger] out.0@[i] == r by {
            assert(ends(rows@[r]@, out.1@[r]));
            if !(out.1@[r] is Left) {
                assert(kept_of(out.1@)[r]);
                as_many_as_were_kept_are_all_of_them(out.0@, kept_of(out.1@), 0, r);
                let i = choose|i: int| 0 <= i < out.0@.len() && #[trigger] out.0@[i] == 0 + r;
                assert(out.0@[i] == r);
            }
        }
    }
    out
}

/// Each kept row of the first `n` is in the output it was meant for and in no other, and no output holds another row. An output
/// holds its rows in merge order, so it holds none twice.
pub(crate) open spec fn holds_exactly_the_kept(dealt: Dealt<usize>, fates: Seq<Fate>, outputs: Seq<usize>, n: int) -> bool {
    &&& forall|output: int, row: usize| #[trigger] dealt.of(output).contains(row)
            <==> row < n && fates[row as int] is Kept && outputs[row as int] == output
    &&& forall|output: int, i: int, j: int| 0 <= i < j < dealt.of(output).len()
            ==> #[trigger] dealt.of(output)[i] < #[trigger] dealt.of(output)[j]
}

proof fn one_more_row_is_dealt(before: Dealt<usize>, after: Dealt<usize>, fates: Seq<Fate>, outputs: Seq<usize>, row: usize, out: Fate)
    requires
        holds_exactly_the_kept(before, fates, outputs, row as int), fates.len() == row, row < outputs.len(),
        out is Kept ==> forall|output: int| #[trigger] after.of(output)
            == if output == outputs[row as int] { before.of(output).push(row) } else { before.of(output) },
        !(out is Kept) ==> after == before,
    ensures holds_exactly_the_kept(after, fates.push(out), outputs, row + 1),
{
    let all = fates.push(out);
    assert forall|output: int, one: usize| #[trigger] after.of(output).contains(one)
        <==> one < row + 1 && all[one as int] is Kept && outputs[one as int] == output by {
        let held = before.of(output);
        assert(held.contains(one) <==> one < row && fates[one as int] is Kept && outputs[one as int] == output);
        if out is Kept && output == outputs[row as int] {
            let longer = held.push(row);
            assert(longer[held.len() as int] == row);
            if held.contains(one) {
                let i = choose|i: int| 0 <= i < held.len() && held[i] == one;
                assert(longer[i] == one);
            }
            if longer.contains(one) && one != row {
                let i = choose|i: int| 0 <= i < longer.len() && longer[i] == one;
                assert(held[i] == one);
            }
        }
    }
    assert forall|output: int, i: int, j: int| 0 <= i < j < after.of(output).len()
        implies #[trigger] after.of(output)[i] < #[trigger] after.of(output)[j] by {
        let held = before.of(output);
        if j == held.len() {
            assert(held.contains(held[i]));
        } else {
            assert(held[i] < held[j]);
        }
    }
}

/// The outputs of a merge hold exactly the rows whose fate is [`Fate::Kept`]. `outputs` is the output that each row would go
/// to, by its date.
///
/// Read in the source: `merge_tasks` deals a row where its fate is `Kept` and nowhere else, and writes every row dealt to the
/// pages of its output. A row lost there leaves the counts open (`every_row_is_written_or_left_for_a_true_reason`).
fn the_outputs_hold_exactly_the_kept_rows(rows: &[Vec<Found>], outputs: &[usize]) -> (out: (Dealt<usize>, Vec<Fate>))
    requires outputs@.len() == rows@.len(), forall|r: int| 0 <= r < rows@.len() ==> decidable(#[trigger] rows@[r]@),
    ensures
        out.1@.len() == rows@.len(),
        forall|r: int| 0 <= r < rows@.len() ==> ends(rows@[r]@, #[trigger] out.1@[r]),
        holds_exactly_the_kept(out.0, out.1@, outputs@, rows@.len() as int),
{
    let mut dealt: Dealt<usize> = Dealt::none();
    let mut fates: Vec<Fate> = Vec::new();
    let mut row: usize = 0;
    while row < rows.len()
        invariant
            row <= rows@.len(), outputs@.len() == rows@.len(), fates@.len() == row,
            forall|r: int| 0 <= r < rows@.len() ==> decidable(#[trigger] rows@[r]@),
            forall|r: int| 0 <= r < row ==> ends(rows@[r]@, #[trigger] fates@[r]),
            holds_exactly_the_kept(dealt, fates@, outputs@, row as int),
        decreases rows@.len() - row,
    {
        let tally = Tally {
            read: 0, split: 0, kept: 0, capped: 0, unowned: 0, overwritten: 0, expired: 0, masked: 0, marked: 0, superseded: 0,
            dropped: 0,
        };
        let (_, out) = asked(&rows[row], tally);
        let ghost before = dealt;
        let kept = match &out { Fate::Kept(_) => true, _ => false };
        if kept { dealt = dealt.with(outputs[row], row); }
        proof { one_more_row_is_dealt(before, dealt, fates@, outputs@, row, out); }
        fates.push(out);
        row += 1;
    }
    (dealt, fates)
}

}
