//! The two halves of one promise: an erase is recorded only under its due, and the due goes only when no erase is left.
//!
//! No law here joins them over every order of arms, claims and settlements. For the arms that another pool asks for, Lean
//! `RTDB.Erase.AskedDues` shows that a request removes no due (`a_request_only_adds`).

use crate::{commit_run, contract::Law, finish_run};
use vstd::prelude::*;

verus! {

proof fn a_recorded_erase_has_its_due<W, P, E>(place: P)
    requires <commit_run::CommitRun<W> as Law<commit_run::Ask<W>, commit_run::Told<W, P, E>, Result<P, commit_run::Refusal<E>>>>::meets(
        commit_run::Goal { erases: true }, Ok(place)),
    ensures commit_run::landed(place), commit_run::due_stands(),
{
}

proof fn a_due_that_may_go_left_no_erase<E>()
    requires <finish_run::FinishRun as Law<finish_run::Ask, finish_run::Told<E>, Result<bool, finish_run::Refusal<E>>>>::meets((), Ok(true)),
    ensures finish_run::decided(), finish_run::finished(), finish_run::reported(),
{
}

}
