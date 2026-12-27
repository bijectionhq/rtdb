//! Which parts of a record contribute to the recovery cut, and whether the export reached it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Contribution {
    pub epoch: bool,
    pub suffix: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.epoch == (record == cut),
    out.suffix == (root < record),
))]
pub(super) fn contribution(root: u64, record: u64, cut: u64) -> Contribution {
    Contribution { epoch: record == cut, suffix: record > root }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: export_checkpoint
pub(super) enum Verdict {
    Exact,
    Gap,
    WrongEpoch,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: export_checkpoint = RTDB.Writer.ExportCheckpoint.certification
pub(super) open spec fn certify_spec(position: u64, time: i64, epoch: Option<u64>, cut: u64, requested: i64, writer: u64) -> Verdict {
    if position == cut && time == requested {
        match epoch {
            Some(seen) => if seen == writer { Verdict::Exact } else { Verdict::WrongEpoch },
            None => Verdict::Gap
        }
    } else { Verdict::Gap }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == certify_spec(position, time, epoch, cut, requested, writer),
    (out == Verdict::Exact) == (position == cut && time == requested && epoch == Some(writer)),
    (out == Verdict::Gap) == (position != cut || time != requested || epoch == None),
    (out == Verdict::WrongEpoch) == (position == cut && time == requested && (epoch matches Some(e) && e != writer)),
))]
pub(super) fn certify(position: u64, time: i64, epoch: Option<u64>, cut: u64, requested: i64, writer: u64) -> Verdict {
    if position != cut || time != requested {
        return Verdict::Gap;
    }
    match epoch {
        Some(e) if e == writer => Verdict::Exact,
        Some(_) => Verdict::WrongEpoch,
        None => Verdict::Gap,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_record_witnesses_the_tenure_without_joining_the_suffix() {
        let root = contribution(7, 7, 7);
        assert!(root.epoch && !root.suffix);
        let earlier = contribution(7, 8, 9);
        assert!(!earlier.epoch && earlier.suffix);
        let last = contribution(7, 9, 9);
        assert!(last.epoch && last.suffix);
    }

    #[test]
    fn incomplete_history_precedes_a_tenure_mismatch() {
        assert_eq!(certify(6, -1, Some(2), 7, -1, 3), Verdict::Gap);
        assert_eq!(certify(7, 0, Some(2), 7, -1, 3), Verdict::Gap);
        assert_eq!(certify(7, -1, None, 7, -1, 3), Verdict::Gap);
        assert_eq!(certify(7, -1, Some(2), 7, -1, 3), Verdict::WrongEpoch);
        assert_eq!(certify(7, -1, Some(3), 7, -1, 3), Verdict::Exact);
    }
}
