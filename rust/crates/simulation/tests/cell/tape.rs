use rtdb_logkeeper::testing::dst::{Decision, Effect, Outcome, Owner};

type TapeEffect = (String, String, String);
pub(super) type TapeDecision = (u64, Vec<TapeEffect>, usize, bool);

pub(super) fn encode_tape(tape: &[Decision]) -> Vec<TapeDecision> {
    tape.iter()
        .map(|decision| {
            let ready = decision
                .ready
                .iter()
                .map(|effect| {
                    let owner = match effect.owner {
                        Owner::Host => "host",
                        Owner::Rtdb => "rtdb",
                    };
                    (
                        owner.into(),
                        effect.endpoint.clone(),
                        effect.operation.clone(),
                    )
                })
                .collect();
            (
                decision.tick,
                ready,
                decision.chosen,
                decision.outcome == Outcome::Lose,
            )
        })
        .collect()
}

pub(super) fn decode_tape(tape: Vec<TapeDecision>) -> Vec<Decision> {
    tape.into_iter()
        .map(|(tick, ready, chosen, lost)| Decision {
            tick,
            ready: ready
                .into_iter()
                .map(|(owner, endpoint, operation)| {
                    let owner = match owner.as_str() {
                        "host" => Owner::Host,
                        "rtdb" => Owner::Rtdb,
                        _ => panic!("unknown cell effect owner {owner}"),
                    };
                    Effect::new(owner, endpoint, operation)
                })
                .collect(),
            chosen,
            outcome: if lost {
                Outcome::Lose
            } else {
                Outcome::Complete
            },
        })
        .collect()
}

#[test]
fn cell_scheduler_tape_preserves_ready_sets_and_reply_loss() {
    let tape = [
        Decision {
            tick: 0,
            ready: vec![
                Effect::new(Owner::Host, "head/pool/db", "register.put.reply"),
                Effect::new(Owner::Rtdb, "node/flight", "flight.reply"),
            ],
            chosen: 1,
            outcome: Outcome::Lose,
        },
        Decision {
            tick: 9,
            ready: vec![Effect::new(
                Owner::Host,
                "head/pool/db",
                "register.put.reply",
            )],
            chosen: 0,
            outcome: Outcome::Complete,
        },
    ];
    let encoded = serde_json::to_string(&encode_tape(&tape)).unwrap();
    let recovered = decode_tape(serde_json::from_str(&encoded).unwrap());
    assert_eq!(recovered, tape);
}
