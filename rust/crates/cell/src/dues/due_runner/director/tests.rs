use rtdb_effects::actor::tla::{Tla, transitions};

use super::*;

type Desk = Director<&'static str, u32>;
type News = DirectorNews<&'static str, u32, ()>;
type Start = DirectorStart<&'static str, u32, ()>;

fn told(desk: Desk, news: impl IntoIterator<Item = News>) -> (Desk, Vec<Start>) {
    news.into_iter().fold((desk, Vec::new()), |(desk, mut starts), news| {
        let (desk, started) = desk.step(news);
        starts.extend(started);
        (desk, starts)
    })
}

fn listed(shards: &[&'static str]) -> News {
    DirectorNews::Listed(Some(shards.iter().map(|shard| (*shard, false)).collect()))
}

fn serve(shard: &'static str, hints: u32) -> Start {
    DirectorStart::Serve { shard, split: false, slot: (), hints }
}

#[test]
fn a_review_during_a_read_starts_the_next_read() {
    let (desk, starts) = told(Director::new(), [DirectorNews::Review, DirectorNews::Review, DirectorNews::Review]);
    assert_eq!(starts, [DirectorStart::Read]);
    let (desk, starts) = told(desk, [listed(&[])]);
    assert_eq!(starts, [DirectorStart::Read]);
    assert!(told(desk, [listed(&[])]).1.is_empty());
}

#[test]
fn a_followup_read_precedes_every_revocation_in_reverse_review_order() {
    let actions: Vec<Start> = starts(true, vec!["a", "b"]);
    assert_eq!(actions, [Start::Read, Start::Revoke("b"), Start::Revoke("a")]);
    let actions: Vec<Start> = starts(false, vec!["a", "b"]);
    assert_eq!(actions, [Start::Revoke("b"), Start::Revoke("a")]);
}

#[test]
fn shards_get_slots_in_order_through_one_wait_at_a_time() {
    let (desk, starts) = told(Director::new(), [DirectorNews::Review, listed(&["b", "a"])]);
    assert_eq!(starts, [DirectorStart::Read, DirectorStart::Admit]);
    let (_, starts) = told(desk, [DirectorNews::Admitted(()), DirectorNews::Admitted(())]);
    assert_eq!(starts, [serve("a", 0), DirectorStart::Admit, serve("b", 0)]);
}

#[test]
fn a_changed_split_grant_revokes_a_worker_but_preserves_a_pending_place() {
    let held = BTreeMap::from([("held", false), ("same", true)]);
    let mut pending = VecDeque::from([("pending", true), ("gone", false)]);
    let mut hints = BTreeMap::from([("pending", 7), ("gone", 8)]);
    let listed = vec![("first", true), ("held", true), ("same", true), ("pending", false)];

    assert_eq!(review(&held, &mut pending, &mut hints, listed), ["held"]);
    assert_eq!(pending, VecDeque::from([("pending", false), ("first", true)]));
    assert_eq!(hints, BTreeMap::from([("pending", 7)]));
}

#[test]
fn repeated_grants_use_the_last_split_and_never_queue_a_held_shard() {
    let held = BTreeMap::from([("a", false), ("b", true), ("c", true)]);
    let mut pending = VecDeque::from([("z", true), ("y", false)]);
    let mut hints = BTreeMap::from([("a", 1), ("new", 2), ("gone", 3), ("z", 4)]);
    let listed = vec![
        ("a", false), ("z", true), ("b", false), ("new", true), ("y", true),
        ("b", true), ("a", true), ("new", false), ("z", false),
    ];

    assert_eq!(review(&held, &mut pending, &mut hints, listed), ["a", "c"]);
    assert_eq!(pending, VecDeque::from([("z", false), ("y", true), ("new", false)]));
    assert_eq!(hints, BTreeMap::from([("new", 2), ("z", 4)]));

    assert_eq!(review(&held, &mut pending, &mut hints, Vec::new()), ["a", "b", "c"]);
    assert!(pending.is_empty());
    assert!(hints.is_empty());
}

#[test]
fn a_revoked_worker_keeps_its_shard_until_it_returns() {
    let (desk, _) = told(Director::new(), [DirectorNews::Review, listed(&["a"]), DirectorNews::Admitted(())]);
    let (desk, starts) = told(desk, [DirectorNews::Review, listed(&[]), DirectorNews::Review, listed(&["a"])]);
    assert_eq!(starts, [DirectorStart::Read, DirectorStart::Revoke("a"), DirectorStart::Read]);
    let (_, starts) = told(desk, [
        DirectorNews::Returned { shard: "a", hints: 7 }, DirectorNews::Review, listed(&["a"]), DirectorNews::Admitted(()),
    ]);
    assert_eq!(starts, [DirectorStart::Read, DirectorStart::Admit, serve("a", 7)], "it goes on from what its last worker left");
}

#[test]
fn a_failed_read_leaves_the_queue_and_an_empty_queue_withdraws_the_wait() {
    let (desk, _) = told(Director::new(), [DirectorNews::Review, listed(&["a"])]);
    let (desk, starts) = told(desk, [DirectorNews::Review, DirectorNews::Listed(None)]);
    assert_eq!(starts, [DirectorStart::Read]);
    let (desk, starts) = told(desk, [DirectorNews::Review, listed(&[])]);
    assert_eq!(starts, [DirectorStart::Read, DirectorStart::Withdraw]);
    let (_, starts) = told(desk, [DirectorNews::Review, listed(&["b"]), DirectorNews::Withdrawn]);
    assert_eq!(starts, [DirectorStart::Read, DirectorStart::Admit], "the next wait starts once the withdrawn one has ended");
}

#[test]
fn nothing_starts_after_a_stop_but_the_withdrawal() {
    let (desk, _) = told(Director::new(), [DirectorNews::Review, listed(&["a", "b"]), DirectorNews::Admitted(()), DirectorNews::Review]);
    let (_, starts) = told(desk, [
        DirectorNews::Stop, listed(&["a", "b"]), DirectorNews::Admitted(()), DirectorNews::Returned { shard: "a", hints: 0 },
        DirectorNews::Review,
    ]);
    assert_eq!(starts, [DirectorStart::Withdraw]);
}

fn shards<'a>(shards: impl IntoIterator<Item = &'a (&'static str, bool)>) -> Vec<String> {
    shards.into_iter().map(|(shard, split)| format!("<<{}, {}>>", shard.tla(), if *split { "TRUE" } else { "FALSE" })).collect()
}

impl Tla for Director<&'static str, ()> {
    fn tla(&self) -> String {
        let reads = match self.reads {
            Passes::Resting => "resting",
            Passes::Passing { again: false } => "reading",
            Passes::Passing { again: true } => "again",
            Passes::Stopping => "stopping",
            Passes::Stopped => "stopped",
        };
        let admission = match self.admission {
            Admission::Idle => "idle",
            Admission::Waiting => "waiting",
            Admission::Withdrawing => "withdrawing",
        };
        let held: Vec<_> = self.held.iter().map(|(shard, split)| (*shard, *split)).collect();
        format!(
            "[reads |-> {}, admission |-> {}, held |-> {{{}}}, pending |-> <<{}>>]",
            reads.tla(), admission.tla(), shards(&held).join(", "), shards(&self.pending).join(", "),
        )
    }
}

impl Tla for DirectorNews<&'static str, (), ()> {
    fn tla(&self) -> String {
        match self {
            Self::Review => "[kind |-> \"review\"]".into(),
            Self::Listed(None) => "[kind |-> \"unlisted\"]".into(),
            Self::Listed(Some(owned)) => format!("[kind |-> \"listed\", shards |-> {{{}}}]", shards(owned).join(", ")),
            Self::Admitted(()) => "[kind |-> \"admitted\"]".into(),
            Self::Withdrawn => "[kind |-> \"withdrawn\"]".into(),
            Self::Returned { shard, hints: () } => format!("[kind |-> \"returned\", shard |-> {}]", shard.tla()),
            Self::Carried => "[kind |-> \"carried\"]".into(),
            Self::Stop => "[kind |-> \"stop\"]".into(),
        }
    }
}

impl Tla for DirectorStart<&'static str, (), ()> {
    fn tla(&self) -> String {
        match self {
            Self::Read => "read".tla(),
            Self::Admit => "admit".tla(),
            Self::Withdraw => "withdraw".tla(),
            Self::Serve { shard, .. } => format!("serve_{shard}").as_str().tla(),
            Self::Revoke(shard) => format!("revoke_{shard}").as_str().tla(),
        }
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_of_two_shards_are_written_for_tlc() {
    let (a, b) = (("a", false), ("b", false));
    let messages: [DirectorNews<&str, (), ()>; 12] = [
        DirectorNews::Review, DirectorNews::Stop, DirectorNews::Carried, DirectorNews::Admitted(()), DirectorNews::Withdrawn,
        DirectorNews::Returned { shard: "a", hints: () }, DirectorNews::Returned { shard: "b", hints: () },
        DirectorNews::Listed(None), DirectorNews::Listed(Some(vec![])), DirectorNews::Listed(Some(vec![a])),
        DirectorNews::Listed(Some(vec![b])), DirectorNews::Listed(Some(vec![a, b])),
    ];
    // Five states of the reads, three of the wait, four sets of held shards and five orders of pending ones.
    let module = transitions("DirectorTransitions", Director::<&str, ()>::new(), &messages, 5 * 3 * 4 * 5);
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("DirectorTransitions.tla"), module).unwrap();
    }
}
