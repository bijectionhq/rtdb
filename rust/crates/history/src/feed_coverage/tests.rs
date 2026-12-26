use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Sample(u8, Vec<u16>);

impl Position for Sample {
    type Database = u16;
    fn valid(&self) -> bool { self.0 != 0 }
    fn databases(&self) -> impl Iterator<Item = u16> + '_ { self.1.iter().copied() }
}

#[test]
fn unread_routes_survive_a_page_and_a_cancelled_probe() {
    let ids = BTreeSet::from([1, 2]);
    let first = Sample(1, vec![1, 2]);
    let (mut run, initial) = Coverage::open(first.clone(), &ids, vec![Some(false)], 30);
    assert_eq!(initial.unread, ids);
    assert!(initial.departed.is_empty());
    run.advance(&first, Sample(2, vec![1, 2]), true, &ids, [(1, Commit::Versioned)], [], 5).unwrap();
    let result = run.probe(&ids, 30).complete(vec![Some(true), None], 60);
    assert_eq!(result.read, [1].into());
    assert_eq!(result.unread, [2].into());
    assert!(result.departed.is_empty());
    let cancelled = run.probe(&ids, 60).databases().to_vec();
    assert_eq!(run.deadline(), 60);
    let probe = run.probe(&ids, 60);
    assert_eq!(probe.databases(), cancelled);
    let result = probe.complete(vec![Some(false), Some(true)], 90);
    assert_eq!(result.departed, [2].into());
    assert!(result.read.is_empty());
}

#[test]
fn the_last_unversioned_commit_owes_a_read_even_after_cancellation() {
    let ids = [1].into();
    let first = Sample(1, vec![1]);
    let (mut run, _) = Coverage::open(first.clone(), &ids, vec![Some(true)], 30);
    let second = Sample(2, vec![1]);
    run.advance(&first, second.clone(), true, &ids, [(1, Commit::Unversioned)], [], 5).unwrap();
    run.advance(&second, Sample(3, vec![1]), true, &ids, [(1, Commit::Unversioned)], [], 9).unwrap();
    assert_eq!(run.deadline(), 9);
    assert_eq!(run.probe(&ids, 9).databases(), &[1]);
    assert_eq!(run.deadline(), 9);
    assert_eq!(run.probe(&ids, 9).complete(vec![Some(true)], 39).read, ids);
    assert_eq!(run.deadline(), 39);
}

#[test]
fn an_explicit_move_wins_over_a_change_and_a_new_interest_owes_an_observation() {
    let ids = [1].into();
    let first = Sample(1, vec![1]);
    let (mut run, initial) = Coverage::open(first.clone(), &ids, vec![Some(true)], 30);
    assert_eq!(initial.read, ids);
    run.advance(&first, Sample(2, vec![1]), true, &ids, [(1, Commit::Absent)], [1], 5).unwrap();
    assert_eq!(run.probe(&ids, 30).complete(vec![Some(true)], 60).read, ids);
    run.interests(&ids, &BTreeSet::new(), 31);
    run.interests(&BTreeSet::new(), &ids, 32);
    assert_eq!(run.deadline(), 32);
    assert_eq!(run.probe(&ids, 32).complete(vec![Some(true)], 62).read, ids);
}

#[test]
fn invalid_pages_never_replace_the_last_delivered_position() {
    let first = Sample(1, vec![1]);
    let ids = [1].into();
    let (mut run, _) = Coverage::open(first.clone(), &ids, vec![Some(true)], 30);
    for (from, selected, next) in [(2, true, 3), (1, false, 2), (1, true, 0)] {
        assert_eq!(run.advance(&Sample(from, vec![1]), Sample(next, vec![1]), selected, &ids,
            [(1, Commit::Unversioned)], [], 5), Err(Interruption::Gap));
        assert_eq!(run.cursor(), &first);
        assert_eq!(run.deadline(), 30);
    }
    assert_eq!(recovery(Interruption::Gap, false), Recovery::Resample);
    assert_eq!(recovery(Interruption::Refused, false), Recovery::Resample);
    assert_eq!(recovery(Interruption::Disconnected, false), Recovery::Resume);
    assert_eq!(recovery(Interruption::Disconnected, true), Recovery::Resample);
}

#[test]
fn rotation_covers_every_stable_head_in_ten_probes() {
    for count in [0_u16, 1, 16, 17, 160, 161, 1_000] {
        let swept: BTreeSet<_> = (0..count).collect();
        let (mut after, mut asked) = (None, BTreeSet::new());
        for _ in 0..10 {
            let share = swept_share(&swept, after);
            assert!(share.len() <= 16.max(swept.len().div_ceil(10)));
            after = share.last().copied().or(after);
            asked.extend(share);
        }
        assert_eq!(asked, swept);
    }
}
