//! Composition laws for the decisions of transition exports, append groups and pins.

use crate::{append_w33_step, backup_w33_step};
use vstd::prelude::*;

verus! {








/// What the writer reads of an entry is enough: where it does not read whether the entry changes only trust, the answer
/// would not have changed whose work the write is.
proof fn an_entry_that_is_not_read_would_change_nothing(batch: bool, decided: bool, undecoded: bool, trust_only: bool)
    ensures ({
        let told = batch && !(decided || undecoded) && trust_only;
        append_w33_step::of_application(batch, decided, undecoded, trust_only) <==> batch && !told
    }),
{
}

/// The expiry that a renewal keeps does not move the bound that its feed is judged by.
proof fn a_feed_is_judged_by_its_own_bound(cursor: u64, until: i64, one: i64, other: i64)
    ensures backup_w33_step::asked(Some((cursor, until)), one) == backup_w33_step::asked(Some((cursor, until)), other),
{
}

/// Only a feed brings a cursor.
proof fn a_pin_at_a_time_has_no_cursor(feed: Option<(u64, i64)>, expires: i64)
    ensures backup_w33_step::asked(feed, expires).0 is None <==> feed is None,
{
}

enum CursorCheck {
    PastHead,
    Covered,
    OutsideHistory,
    BeforeFirstCommit,
    LookupTime,
}

/// A covered acknowledgement can bypass the floor check only after the head check.
/// The caller still checks that the covering pin holds at the pending time.
fn cursor_checks_before_history(ack: bool, covers: bool, cursor: u64, floor: u64, head: u64)
    -> (out: CursorCheck)
    ensures
        out is PastHead <==> (ack && head < cursor),
        out is Covered <==> (ack && covers && cursor <= head),
        out is BeforeFirstCommit <==> (!(ack && covers) && floor == 0 && cursor == 0),
        out is LookupTime <==> (!(ack && covers) && floor <= cursor <= head && cursor > 0),
{
    let past = backup_w33_step::acknowledgement_past_head_step(ack, cursor, head);
    if past {
        CursorCheck::PastHead
    } else if ack && covers {
        CursorCheck::Covered
    } else {
        let retained = backup_w33_step::retained_cursor_step(cursor, floor, head);
        if !retained {
            CursorCheck::OutsideHistory
        } else if backup_w33_step::names_commit(cursor) {
            CursorCheck::LookupTime
        } else {
            CursorCheck::BeforeFirstCommit
        }
    }
}

}
