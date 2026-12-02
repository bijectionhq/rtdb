use rtdb_tenure::{
    activation::{ChangeStep, change_step},
    policy::{Observation, Release, plan},
    port::{ClaimRefusal, Epoch, Guard, Head, Plan, Pos, TenureKind},
    session::{Effect, Event, Group, Phase, Retry, Session, Withdrawal, after_unavailable, step},
    tenancy::{Tenancy, WriterKind, admit_committed},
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
    let expect = (part(seed, 275, 3) != 0).then(|| Pos(part(seed, 825, 5)));
    let conferred = Epoch(seen + 1 + part(seed, 4125, 2));
    let installed = Epoch(seen + part(seed, 8250, 2));
    let promotion = [
        Event::Plan(Plan::Claim {
            guard: Guard::None,
            expect,
        }),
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

fn tenancy(seed: u64) -> u64 {
    let old = Epoch(part(seed, 1, 7));
    let epoch = Epoch(part(seed, 7, 7));
    let status = match part(seed, 49, 4) {
        0 => Tenancy::Empty,
        1 => Tenancy::Open { epoch: old },
        2 => Tenancy::Released { epoch: old },
        _ => Tenancy::Retired { epoch: old },
    };
    let kind = match part(seed, 196, 4) {
        0 => WriterKind::<()>::Batch,
        1 => WriterKind::Other,
        2 => WriterKind::Release {
            to: None,
            retire: false,
        },
        _ => WriterKind::Release {
            to: None,
            retire: true,
        },
    };
    match admit_committed(status, epoch, &kind) {
        Err(_) => 0,
        Ok(Tenancy::Empty) => 1,
        Ok(Tenancy::Open { epoch }) => 2 + epoch.0,
        Ok(Tenancy::Released { epoch }) => 9 + epoch.0,
        Ok(Tenancy::Retired { epoch }) => 16 + epoch.0,
    }
}

fn policy(seed: u64) -> u64 {
    let preferred = match part(seed, 1, 3) {
        0 => None,
        1 => Some(true),
        _ => Some(false),
    };
    let view_tenure = match part(seed, 12, 3) {
        0 => None,
        1 => Some(TenureKind::Writer),
        _ => Some(TenureKind::Custody),
    };
    let at = Pos(part(seed, 288, 5));
    let released = match part(seed, 36, 4) {
        0 => None,
        1 => Some(Release { at, to: None }),
        2 => Some(Release { at, to: Some(1) }),
        _ => Some(Release { at, to: Some(2) }),
    };
    let observation = Observation {
        preferred,
        active: part(seed, 3, 2) == 1,
        holding: part(seed, 6, 2) == 1,
        view_tenure,
        released,
        retiring: part(seed, 144, 2) == 1,
        me: 1,
    };
    match plan(&observation, 3000) {
        Plan::Stay => 0,
        Plan::Release { retire: false, .. } => 1,
        Plan::Release { retire: true, .. } => 2,
        Plan::Claim {
            guard: Guard::Quiet { .. },
            ..
        } => 3,
        Plan::Claim {
            guard: Guard::None,
            expect: None,
        } => 4,
        Plan::Claim {
            guard: Guard::None,
            expect: Some(at),
        } => 5 + at.0,
    }
}

fn activation(seed: u64) -> u64 {
    let inspected = Pos(part(seed, 1, 7));
    let value = part(seed, 7, 5);
    let sealed = match part(seed, 35, 3) {
        0 => Err(ClaimRefusal::Unavailable),
        1 => Err(ClaimRefusal::Ended),
        _ => Ok(Pos(part(seed, 105, 7))),
    };
    match change_step((inspected, &value), Epoch(1), sealed, |state| {
        (part(seed, 735, 2) != 0).then(|| state + 1)
    }) {
        ChangeStep::Reread => 0,
        ChangeStep::Terminal => 1,
        ChangeStep::Done => 2,
        ChangeStep::PositionExhausted => 3,
        ChangeStep::Append { at, next, .. } => 4 + 8 * at.0 + next,
    }
}

#[test]
fn kernel_actions_match_the_lean_oracle_across_seeded_traces() {
    let cases: [fn(u64) -> u64; 5] = [writer, retry, tenancy, policy, activation];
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
