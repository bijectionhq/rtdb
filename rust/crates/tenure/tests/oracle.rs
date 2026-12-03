use rtdb_tenure::{
    activation::{Predecessor, may_publish},
    policy::{Classification, plan},
    port::{Epoch, Head, HeadView, Plan, Pos, TenureKind},
    session::{Effect, Event, Group, Phase, Retry, Session, Withdrawal, after_unavailable, step},
};

fn part(seed: u64, divisor: u64, modulus: u64) -> u64 {
    seed / divisor % modulus
}

fn effect_code(effect: Effect<()>) -> u64 {
    match effect {
        Effect::Claim { epoch, .. } => 1 + epoch.0,
        Effect::LedgerInstall { epoch } => 16 + epoch.0,
        Effect::ReadThrough { through } => 32 + through.0,
        Effect::Serve { cover, .. } => 48 + cover.0,
        Effect::Append { at, .. } => 64 + at.0,
        Effect::Ack { group } => 80 + group.last().0,
        Effect::Stop(_) => 96,
        Effect::Demote => 97,
        unexpected => panic!("effect outside the Lean replay projection: {unexpected:?}"),
    }
}

fn advance(
    state: Session<()>,
    events: impl IntoIterator<Item = Event<()>>,
) -> (Session<()>, Vec<Effect<()>>) {
    events
        .into_iter()
        .fold((state, Vec::new()), |(state, mut effects), event| {
            let (next, emitted) = step(state, event);
            effects.extend(emitted);
            (next, effects)
        })
}

fn writer(seed: u64) -> u64 {
    let seen = part(seed, 1, 11);
    let applied = Pos(part(seed, 11, 5));
    let cover = Pos(part(seed, 55, 5));
    let conferred = Epoch(seen + 1 + part(seed, 4125, 2));
    let installed = Epoch(seen + part(seed, 8250, 2));
    let promotion = [
        Event::Plan(Plan::Claim),
        Event::Claimed {
            epoch: conferred,
            cover,
        },
        Event::LedgerInstalled { epoch: installed },
        Event::Claimed {
            epoch: conferred,
            cover,
        },
        Event::Applied {
            through: cover,
            stamp: None,
        },
    ];
    let (state, mut effects) = advance(Session::follower(Epoch(seen), applied, None), promotion);
    let mode = part(seed, 16500, 4);
    let (state, written) = match state.phase() {
        Phase::Writable { epoch, .. } if mode == 0 => {
            let applied = state.applied();
            step(
                state,
                Event::Viewed {
                    for_epoch: epoch,
                    applied_at_request: applied,
                    head: Head {
                        head: Pos(applied.0.saturating_sub(1)),
                        epoch,
                        tenure: Some(TenureKind::Writer),
                        mine: true,
                        ended: false,
                    },
                    linearizable: true,
                },
            )
        }
        Phase::Writable { epoch, .. } => {
            let applied = state.applied();
            let next = Pos(applied.0 + 1);
            let group = Group::new(applied, next, [1; 32]).unwrap();
            advance(
                state,
                [
                    Event::Submitted(group),
                    Event::Applied {
                        through: next,
                        stamp: None,
                    },
                    Event::Committed {
                        epoch: Epoch(epoch.0 + u64::from(mode == 1)),
                        at: next,
                        last: next,
                        digest: if mode == 2 { [2; 32] } else { group.digest() },
                    },
                ],
            )
        }
        _ => (state, Vec::new()),
    };
    effects.extend(written);
    let phase = match state.phase() {
        Phase::Follower => 0,
        Phase::Claiming { .. } => 1,
        Phase::Install { .. } => 2,
        Phase::Installed { .. } => 3,
        Phase::Writable { .. } => 4,
        Phase::Withdrawn(Withdrawal::Regressed) => 6,
        Phase::Withdrawn(_) => 5,
        Phase::Ending { .. } | Phase::Ended => unreachable!(),
    };
    effects.into_iter().fold(
        phase + 8 * state.seen().0 + 128 * state.applied().0,
        |code, effect| 128 * code + effect_code(effect),
    )
}

fn retry(seed: u64) -> u64 {
    let basis = Pos(part(seed, 1, 7));
    let last = Pos(basis.0 + 1 + part(seed, 7, 5));
    let head = Pos(part(seed, 35, 14));
    let matched = match part(seed, 490, 3) {
        0 => None,
        1 => Some(head),
        _ => Some(last),
    };
    let group = Group::new(basis, last, [0; 32]).unwrap();
    match after_unavailable(group, head, matched, part(seed, 1470, 2) == 1) {
        Retry::Unknown => 0,
        Retry::Committed => 1,
        Retry::Resend { at } => at.0 + 2,
    }
}

fn policy(seed: u64) -> u64 {
    const ME: u64 = 1;
    const ADDRESSEE: u64 = 2;
    const HOLDER: u64 = 3;

    let tenure = match part(seed, 1, 3) {
        0 => None,
        1 => Some(TenureKind::Writer),
        _ => Some(TenureKind::Custody),
    };
    let release = part(seed, 3, 4);
    let ended = part(seed, 12, 2) == 1;
    let holder_node = match part(seed, 24, 3) {
        0 => None,
        1 => Some(ME),
        _ => Some(HOLDER),
    };
    let released = tenure.is_some() && release != 0;
    let released_to = match (released, release) {
        (true, 2) => Some(ME),
        (true, 3) => Some(ADDRESSEE),
        _ => None,
    };
    let view = HeadView {
        head: Head {
            head: Pos(0),
            epoch: Epoch(1),
            tenure,
            mine: !ended
                && tenure == Some(TenureKind::Writer)
                && !released
                && holder_node == Some(ME),
            ended,
        },
        holder_node,
        released,
        released_to,
    };
    match plan(&view, &ME, |node| *node == HOLDER && part(seed, 72, 2) == 1) {
        Classification::Gone => 0,
        Classification::Serving => 1,
        Classification::Redirect { to: ADDRESSEE } => 2,
        Classification::Redirect { to: HOLDER } => 3,
        Classification::Wake => 4,
        Classification::Failover => 5,
        unexpected => panic!("unexpected activation verdict: {unexpected:?}"),
    }
}

fn activation(seed: u64) -> u64 {
    let source = Pos(part(seed, 1, 7));
    let base = Pos(part(seed, 7, 7));
    let predecessor = match part(seed, 49, 3) {
        0 => Predecessor::Open,
        1 => Predecessor::Ended { at: source },
        _ => Predecessor::DeclaredLoss {
            survivor: source,
            drained: part(seed, 147, 2) == 1,
        },
    };
    u64::from(may_publish(predecessor, base))
}

#[test]
fn kernel_actions_match_the_lean_oracle_across_seeded_traces() {
    let cases: [fn(u64) -> u64; 4] = [writer, retry, policy, activation];
    let expected: Vec<u64> = include_str!("replay.txt")
        .lines()
        .map(|line| line.parse().unwrap())
        .collect();
    let actual = cases.map(|case| {
        (0..4096).fold(0, |hash, index| {
            let seed = (index * 1_103_515_245 + 12_345) % 2_147_483_648;
            (hash * 16_777_619 + case(seed)) % 4_294_967_291
        })
    });
    assert_eq!(actual.as_slice(), expected);
}
