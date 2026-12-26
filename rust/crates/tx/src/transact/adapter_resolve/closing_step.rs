//! What the record of an erase keeps of the copies that were written ahead of it, how long a staged leg may be published, and
//! from when the deadline of an erase runs. `verification/verus/closing_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::history::held_copies_step::HeldCopies;
#[cfg(verus_keep_ghost)]
use rtdb_fold_persisted::history::held_copies_step::{HeldCopiesStep, stepped};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request says of the copies ahead of its erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ahead {
    /// It names none.
    Unsaid,
    /// It asks how the erase would be judged if they stood. Nothing of that judgement is appended.
    Planned,
    /// They stand under a unit. `is_open` says that the open preparation is of that unit.
    Written { is_open: bool },
}

/// What the record of the erase does with them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Closing {
    /// There are none.
    Bare,
    /// It is not appended, so it does nothing.
    Asked,
    /// It makes all of them final.
    Finishes,
    /// The copies that stand are not the ones that it keeps. It closes nothing.
    Refused,
}

/// What the record of an erase does with the copies ahead of it. `open` is the preparation that stands open at the predecessor,
/// and `kept` the number of copies ahead that the judge counted for the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Bare <==> (open is None && ahead is Unsaid && kept == 0),
        out is Asked <==> (open is None && ahead is Planned),
        out is Finishes ==> ahead == (Ahead::Written { is_open: true })
            && stepped(open, HeldCopiesStep::Finished { copies: kept }) == Some(HeldCopies::Finished { copies: kept }),
        out is Refused ==> !(ahead == (Ahead::Written { is_open: true })
            && stepped(open, HeldCopiesStep::Finished { copies: kept }) is Some),
))]
pub fn closing(open: Option<HeldCopies>, ahead: Ahead, kept: u64) -> Closing {
    match (open, ahead) {
        (None, Ahead::Unsaid) => if kept == 0 { Closing::Bare } else { Closing::Refused },
        (None, Ahead::Planned) => Closing::Asked,
        (Some(HeldCopies::Writing { copies }), Ahead::Written { is_open: true }) =>
            if copies == kept { Closing::Finishes } else { Closing::Refused },
        _ => Closing::Refused,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.legLive
pub open spec fn is_leg_live_spec(expiry: Option<i64>, grant: Option<i64>) -> bool {
    match expiry {
        None => true,
        Some(limit) => match grant {
            Some(tick) => tick < limit,
            None => false,
        },
    }
}

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.origin
pub open spec fn runs_from_spec(request: Option<i64>, commit: i64) -> i64 {
    match request {
        Some(start) => if commit < start { commit } else { start },
        None => commit,
    }
}

} // verus!

/// Whether the staged legs of a publication are live at `moment`, the time of its grant. A leg with an end needs the time to be
/// known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == is_leg_live_spec(live_until, moment),
        out && live_until is Some ==> moment is Some && moment->0 < live_until->0,
        !out ==> live_until is Some && (moment matches Some(at) ==> live_until->0 <= at),
))]
pub fn is_leg_live(live_until: Option<i64>, moment: Option<i64>) -> bool {
    match (live_until, moment) {
        (None, _) => true,
        (Some(end), Some(at)) => at < end,
        (Some(_), None) => false,
    }
}

/// When the legal deadline of an erase starts to run: when it was asked for, and at its commit at the latest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == runs_from_spec(requested, commit),
        out <= commit,
        requested matches Some(asked) ==> out <= asked,
        out == commit || requested == Some(out),
))]
pub fn runs_from(requested: Option<i64>, commit: i64) -> i64 {
    match requested {
        Some(asked) => if asked < commit { asked } else { commit },
        None => commit,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_erase_closes_only_over_the_copies_that_it_counted() {
        let writing = Some(HeldCopies::Writing { copies: 3 });
        let written = |is_open| Ahead::Written { is_open };
        assert_eq!(closing(writing, written(true), 3), Closing::Finishes);
        assert_eq!([2, 4].map(|kept| closing(writing, written(true), kept)), [Closing::Refused; 2]);
        assert_eq!(closing(writing, written(false), 3), Closing::Refused, "they are of another erase");
        assert_eq!(closing(writing, Ahead::Unsaid, 0), Closing::Refused, "an open preparation is removed first");
        assert_eq!(closing(Some(HeldCopies::Removing { parts: 0 }), written(true), 0), Closing::Refused);
        assert_eq!((closing(None, Ahead::Unsaid, 0), closing(None, Ahead::Unsaid, 1)), (Closing::Bare, Closing::Refused));
        assert_eq!((closing(None, Ahead::Planned, 3), closing(None, written(true), 0)), (Closing::Asked, Closing::Refused));
    }

    #[test]
    fn a_leg_with_an_end_needs_a_known_moment_before_it() {
        assert!(is_leg_live(None, None) && is_leg_live(Some(5), Some(4)));
        assert!(!is_leg_live(Some(5), Some(5)) && !is_leg_live(Some(5), None));
    }

    #[test]
    fn a_deadline_runs_from_the_request_and_never_from_after_the_commit() {
        assert_eq!((runs_from(None, 9), runs_from(Some(4), 9), runs_from(Some(12), 9)), (9, 4, 9));
    }
}
