#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use std::num::NonZeroUsize;

#[cfg(not(verus_keep_ghost))]
pub mod feed;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct Basis {
    pub cut: u64,
    pub seen: u64,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Refusal {
    CursorExpired,
    Regressed,
    IncompleteHistory,
    ErasedUnderView,
    Withheld,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct GroupAdmission {
    pub visible: bool,
    pub withheld: bool,
    pub latest_erasure: Option<u64>,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Batch<'a, G> {
    pub at: u64,
    pub groups: Vec<&'a G>,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page<'a, G> {
    pub after: u64,
    pub basis: Basis,
    pub batches: Vec<Batch<'a, G>>,
}

#[cfg(not(verus_keep_ghost))]
pub struct Retained<'a, G> {
    pub trimmed_through: u64,
    pub history_floor: u64,
    pub entries: &'a [Option<Vec<G>>],
}

#[cfg(not(verus_keep_ghost))]
pub fn changes<'a, G>(
    history: Retained<'a, G>,
    after: u64,
    through: u64,
    seen: u64,
    admit: impl FnMut(Basis, &G) -> GroupAdmission,
) -> Result<Page<'a, G>, Refusal> {
    let window = admitted_entries(history, after, through, seen)?;
    let basis = window.basis;
    let (_, batches) = project_batches(window, after, None, admit)?;
    Ok(Page {
        after,
        basis,
        batches,
    })
}

#[cfg(not(verus_keep_ghost))]
fn project_batches<'a, G>(
    window: Window<'a, G>,
    after: u64,
    limit: Option<NonZeroUsize>,
    mut admit: impl FnMut(Basis, &G) -> GroupAdmission,
) -> Result<(u64, Vec<Batch<'a, G>>), Refusal> {
    let Window { basis, entries } = window;
    let mut batches = Vec::new();
    for (offset, batch) in entries.iter().enumerate() {
        let Some(batch) = batch else { continue };
        let at = after + offset as u64 + 1;
        let mut groups = Vec::new();
        for group in batch {
            if group_visible(basis, at, admit(basis, group))? {
                groups.push(group);
            }
        }
        if !groups.is_empty() {
            batches.push(Batch { at, groups });
            if limit.map(NonZeroUsize::get) == Some(batches.len()) {
                return Ok((at, batches));
            }
        }
    }
    Ok((basis.cut, batches))
}

#[cfg(not(verus_keep_ghost))]
struct Window<'a, G> {
    basis: Basis,
    entries: &'a [Option<Vec<G>>],
}

#[cfg(not(verus_keep_ghost))]
fn admitted_entries<G>(
    history: Retained<'_, G>,
    after: u64,
    through: u64,
    seen: u64,
) -> Result<Window<'_, G>, Refusal> {
    let entries = u64::try_from(history.entries.len()).map_err(|_| Refusal::IncompleteHistory)?;
    let basis = admit_window(
        history.trimmed_through,
        history.history_floor,
        entries,
        after,
        through,
        seen,
    )?;
    let start =
        usize::try_from(after - history.trimmed_through).map_err(|_| Refusal::IncompleteHistory)?;
    let end = usize::try_from(through - history.trimmed_through)
        .map_err(|_| Refusal::IncompleteHistory)?;
    Ok(Window {
        basis,
        entries: &history.entries[start..end],
    })
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expected_window(
    trimmed: u64, floor: u64, entries: u64, after: u64, through: u64, seen: u64,
) -> Result<Basis, Refusal> {
    if after < trimmed || after < floor {
        Err(Refusal::CursorExpired)
    } else if through < after || seen < through {
        Err(Refusal::Regressed)
    } else if entries as int != seen as int - trimmed as int {
        Err(Refusal::IncompleteHistory)
    } else {
        Ok(Basis { cut: through, seen })
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_window(trimmed, floor, entries, after, through, seen),
))]
pub(crate) fn admit_window(
    trimmed: u64,
    floor: u64,
    entries: u64,
    after: u64,
    through: u64,
    seen: u64,
) -> Result<Basis, Refusal> {
    if after < trimmed || after < floor {
        return Err(Refusal::CursorExpired);
    }
    if through < after || seen < through {
        return Err(Refusal::Regressed);
    }
    if entries != seen - trimmed {
        return Err(Refusal::IncompleteHistory);
    }
    Ok(Basis { cut: through, seen })
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn expected_visibility(basis: Basis, at: u64, admission: GroupAdmission) -> Result<bool, Refusal> {
    if !admission.visible {
        Ok(false)
    } else if admission.withheld {
        Err(Refusal::Withheld)
    } else {
        match admission.latest_erasure {
            Some(erasure) if erasure <= basis.seen => {
                if basis.cut < erasure { Err(Refusal::ErasedUnderView) } else { Ok(erasure <= at) }
            }
            _ => Ok(true),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_visibility(basis, at, admission),
))]
pub(crate) fn group_visible(
    basis: Basis,
    at: u64,
    admission: GroupAdmission,
) -> Result<bool, Refusal> {
    if !admission.visible {
        return Ok(false);
    }
    if admission.withheld {
        return Err(Refusal::Withheld);
    }
    let Some(erasure) = admission.latest_erasure else {
        return Ok(true);
    };
    if erasure > basis.seen {
        return Ok(true);
    }
    if basis.cut < erasure {
        return Err(Refusal::ErasedUnderView);
    }
    Ok(erasure <= at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!touches && !complete && time_remaining),
))]
pub(crate) fn pending(touches: bool, complete: bool, time_remaining: bool) -> bool {
    !touches && !complete && time_remaining
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const VISIBLE: GroupAdmission = GroupAdmission {
        visible: true,
        withheld: false,
        latest_erasure: None,
    };

    #[test]
    fn changes_returns_whole_batches_with_exact_coverage() {
        let entries = [Some(vec![1, 2]), None, Some(vec![3])];
        let page = changes(
            Retained {
                trimmed_through: 0,
                history_floor: 0,
                entries: &entries,
            },
            0,
            3,
            3,
            |_, _| VISIBLE,
        )
        .unwrap();
        assert_eq!(page.after, 0);
        assert_eq!(page.basis, Basis { cut: 3, seen: 3 });
        assert_eq!(
            page.batches,
            vec![
                Batch {
                    at: 1,
                    groups: vec![&1, &2]
                },
                Batch {
                    at: 3,
                    groups: vec![&3]
                },
            ]
        );
    }

    #[test]
    fn post_erase_basis_elides_old_groups_and_pre_erase_basis_refuses() {
        let entries = [Some(vec!["old", "unrelated"]), None, Some(vec!["new"])];
        let history = || Retained {
            trimmed_through: 0,
            history_floor: 0,
            entries: &entries,
        };
        let admission = |_, group: &&str| GroupAdmission {
            latest_erasure: (*group != "unrelated").then_some(2),
            ..VISIBLE
        };
        assert_eq!(
            changes(history(), 0, 1, 3, admission),
            Err(Refusal::ErasedUnderView)
        );
        let page = changes(history(), 0, 3, 3, admission).unwrap();
        assert_eq!(
            page.batches,
            vec![
                Batch {
                    at: 1,
                    groups: vec![&"unrelated"]
                },
                Batch {
                    at: 3,
                    groups: vec![&"new"]
                },
            ]
        );
    }

    #[test]
    fn changes_refuses_an_expired_cursor_and_missing_retained_positions() {
        let entries = [Some(vec![1]), Some(vec![2])];
        let history = || Retained {
            trimmed_through: 1,
            history_floor: 2,
            entries: &entries,
        };
        assert_eq!(
            changes(history(), 1, 3, 3, |_, _| VISIBLE),
            Err(Refusal::CursorExpired)
        );
        assert_eq!(
            changes(history(), 2, 4, 4, |_, _| VISIBLE),
            Err(Refusal::IncompleteHistory)
        );
    }

    #[test]
    fn label_hidden_groups_do_not_reveal_erasure_or_withholding() {
        let entries = [Some(vec![1]), None];
        let history = Retained {
            trimmed_through: 0,
            history_floor: 0,
            entries: &entries,
        };
        let page = changes(history, 0, 1, 2, |_, _| GroupAdmission {
            visible: false,
            withheld: true,
            latest_erasure: Some(2),
        })
        .unwrap();
        assert!(page.batches.is_empty());
    }
}
