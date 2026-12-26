//! Which stored versions give their label to a batch that takes them from readers. The Verus area is `ended_label_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an effect takes from one stored row.
#[derive(Clone, Copy)]
// lean-link: ended_labels
pub(crate) enum Taking {
    /// What the row shows over an interval, for a put or a delete.
    Slice,
    /// Every version, for an erase of the row.
    Row,
    /// The versions that an erase by unit names.
    Named,
}

/// What the lineage's erases left of a version.
#[derive(Clone, Copy)]
// lean-link: ended_labels
pub(crate) enum Left {
    Whole,
    /// Its valid time stays covered, and its content is gone.
    Cover,
    Nothing,
}

/// One version above the newest erase of its row.
#[derive(Clone, Copy)]
pub(crate) struct Version {
    pub put: bool,
    pub left: Left,
    /// A put of an earlier table of the same name.
    pub earlier: bool,
    /// The effect names it. Only [`Taking::Named`] asks.
    pub named: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: ended_labels
pub(crate) enum Part {
    /// Takes no part.
    Out,
    /// Has no label, and covers the older versions at its valid time.
    Covers,
    /// Its label is named, for a slice where no newer version covers it.
    Labels,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: ended_labels = RTDB.Writer.EndedLabels.part
pub(crate) open spec fn part_spec(taking: Taking, put: bool, left: Left, earlier: bool, named: bool) -> Part {
    if left is Nothing {
        Part::Out
    } else if taking is Slice {
        if put && earlier { Part::Out }
        else if put && left is Whole { Part::Labels }
        else { Part::Covers }
    } else if put && left is Whole && (taking is Row || named) {
        Part::Labels
    } else {
        Part::Out
    }
}

// lean-link: ended_labels = RTDB.Writer.EndedLabels.asksHistory
pub(crate) open spec fn asks_history_spec(present: bool, named_unknown: Option<bool>) -> bool {
    present && named_unknown != Some(true)
}

// lean-link: ended_labels = RTDB.Writer.EndedLabels.takesUnnamed
pub(crate) open spec fn takes_unnamed_spec(same_label: bool, same_generation: bool) -> bool {
    !(same_label && same_generation)
}
}

/// Only a partial erase can rely on an unknown label from an earlier effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> asks_history_spec(present, named_unknown),
))]
pub(crate) fn asks_history(present: bool, named_unknown: Option<bool>) -> bool {
    present && !matches!(named_unknown, Some(true))
}

/// A reader at an older instant can still hold a version of an earlier table, so an erase names its label too. A put or a delete
/// ends nothing of an earlier table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == part_spec(taking, at.put, at.left, at.earlier, at.named),
    out is Labels <==> (at.put && at.left is Whole && match taking {
        Taking::Slice => !at.earlier,
        Taking::Row => true,
        Taking::Named => at.named,
    }),
    out is Covers <==> (taking is Slice && !(at.left is Nothing) && (!at.put || (!at.earlier && at.left is Cover))),
))]
pub(crate) fn part(taking: Taking, at: Version) -> Part {
    let shows = at.put && matches!(at.left, Left::Whole);
    match taking {
        Taking::Slice => {
            if matches!(at.left, Left::Nothing) || (at.put && at.earlier) { return Part::Out; }
            if shows { Part::Labels } else { Part::Covers }
        }
        Taking::Row => if shows { Part::Labels } else { Part::Out },
        Taking::Named => if shows && at.named { Part::Labels } else { Part::Out },
    }
}

/// What a declaration does to a table whose rows have a visibility label.
#[derive(Clone, Copy)]
pub(crate) struct Declared {
    pub same_label: bool,
    /// A drop begins a new generation, also where the same commit defines the table again.
    pub same_generation: bool,
}

/// Whether a declaration takes rows from readers without naming them, so that the batch names the unknown label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> takes_unnamed_spec(at.same_label, at.same_generation),
    out == (!at.same_label || !at.same_generation),
))]
pub(crate) fn takes_unnamed(at: Declared) -> bool { !at.same_label || !at.same_generation }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_named_erase_with_an_unknown_label_can_skip_a_present_table() {
        assert!(asks_history(true, None));
        assert!(asks_history(true, Some(false)));
        assert!(!asks_history(true, Some(true)));
        for known in [None, Some(false), Some(true)] {
            assert!(!asks_history(false, known));
        }
    }

    #[test]
    fn a_named_erase_reaches_only_the_versions_it_names_across_a_drop() {
        let earlier = Version { put: true, left: Left::Whole, earlier: true, named: true };
        assert_eq!(part(Taking::Named, earlier), Part::Labels);
        assert_eq!(part(Taking::Named, Version { named: false, ..earlier }), Part::Out);
        assert_eq!(part(Taking::Named, Version { left: Left::Nothing, ..earlier }), Part::Out);
        assert!(takes_unnamed(Declared { same_label: true, same_generation: false }));
        assert!(takes_unnamed(Declared { same_label: false, same_generation: true }));
        assert!(!takes_unnamed(Declared { same_label: true, same_generation: true }));
    }

    #[test]
    fn an_erase_names_the_labels_of_an_earlier_table_and_a_put_does_not() {
        let at = Version { put: true, left: Left::Whole, earlier: true, named: false };
        assert_eq!(part(Taking::Row, at), Part::Labels);
        assert_eq!(part(Taking::Slice, at), Part::Out);
        assert_eq!(part(Taking::Named, at), Part::Out);
    }

    #[test]
    fn a_version_without_content_covers_older_ones_only_for_a_slice() {
        for at in [
            Version { put: true, left: Left::Cover, earlier: false, named: true },
            Version { put: false, left: Left::Whole, earlier: false, named: true },
        ] {
            assert_eq!(part(Taking::Slice, at), Part::Covers);
            assert_eq!(part(Taking::Row, at), Part::Out);
            assert_eq!(part(Taking::Named, at), Part::Out);
        }
    }
}
