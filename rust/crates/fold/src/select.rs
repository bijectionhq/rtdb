#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PublishPosition {
    pub at: u64,
    pub through: u64,
}

#[cfg(not(verus_keep_ghost))]
pub fn bases(floor: u64, head: u64, root_publishes: &[PublishPosition]) -> Vec<usize> {
    let mut admitted: Vec<_> = root_publishes
        .iter()
        .enumerate()
        .filter(|(_, ann)| eligible_position(floor, head, ann.at, ann.through))
        .map(|(index, _)| index)
        .collect();
    admitted.sort_by_key(|&index| {
        let ann = root_publishes[index];
        (std::cmp::Reverse(ann.through), ann.at)
    });
    admitted
}

#[cfg(not(verus_keep_ghost))]
pub fn base_for(floor: u64, root_publishes: &[PublishPosition]) -> Option<usize> {
    let through = floor.checked_sub(1)?;
    root_publishes
        .iter()
        .enumerate()
        .filter(|(_, ann)| ann.at >= floor && ann.through == through)
        .min_by_key(|(_, ann)| ann.at)
        .map(|(index, _)| index)
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub cut: u64,
    pub verified: bool,
    pub agrees_with_highest: bool,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Conflict;

#[cfg(not(verus_keep_ghost))]
pub fn rank(lineage_floor: u64, candidates: &[Candidate]) -> Result<Vec<usize>, Conflict> {
    let mut ranked = Vec::new();
    for (index, candidate) in candidates.iter().enumerate() {
        if candidate.verified {
            if !candidate.agrees_with_highest {
                return Err(Conflict);
            }
            if candidate.cut >= lineage_floor {
                ranked.push(index);
            }
        }
    }
    ranked.sort_by_key(|&index| std::cmp::Reverse(candidates[index].cut));
    Ok(ranked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < floor && floor as int <= through as int + 1 && through < at && at <= head),
))]
pub(crate) fn eligible_position(floor: u64, head: u64, at: u64, through: u64) -> bool {
    floor > 0 && floor - 1 <= through && through < at && at <= head
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn bases_are_retained_and_ordered_by_the_cuts_they_certify() {
        let root_publishes = [
            PublishPosition { at: 9, through: 3 },
            PublishPosition { at: 10, through: 8 },
            PublishPosition { at: 4, through: 3 },
            PublishPosition { at: 8, through: 8 },
            PublishPosition { at: 11, through: 9 },
            PublishPosition { at: 6, through: 2 },
        ];
        assert_eq!(bases(4, 10, &root_publishes), vec![1, 2, 0]);
        assert_eq!(base_for(4, &root_publishes), Some(2));
        assert_eq!(base_for(6, &root_publishes), None);
        assert!(bases(0, 10, &root_publishes).is_empty());
    }

    #[test]
    fn rank_filters_unverified_and_retired_cuts_and_refuses_a_verified_conflict() {
        let mut candidates = [
            Candidate {
                cut: 8,
                verified: true,
                agrees_with_highest: true,
            },
            Candidate {
                cut: 9,
                verified: false,
                agrees_with_highest: false,
            },
            Candidate {
                cut: 10,
                verified: true,
                agrees_with_highest: true,
            },
            Candidate {
                cut: 7,
                verified: true,
                agrees_with_highest: true,
            },
        ];
        assert_eq!(rank(8, &candidates), Ok(vec![2, 0]));
        candidates[3].agrees_with_highest = false;
        assert_eq!(rank(8, &candidates), Err(Conflict));
    }
}
