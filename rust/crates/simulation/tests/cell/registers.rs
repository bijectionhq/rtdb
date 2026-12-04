use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rtdb_logkeeper::{
    log::{
        BoxFuture,
        logkeeper::{Condition, RegisterError, RegisterStore, Tag},
    },
    testing::dst::{Decision, Effect, Outcome},
};
use rtdb_simulation::{registers::ScheduledRegisters, sched::run_seed};

#[derive(Default)]
struct HeadRegister(Mutex<Option<(Bytes, Tag)>>);

impl RegisterStore for HeadRegister {
    fn get<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async { Ok(self.0.lock().unwrap().clone()) })
    }

    fn put<'a>(
        &'a self,
        _key: &'a str,
        bytes: Bytes,
        condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let mut value = self.0.lock().unwrap();
            assert_eq!(condition, Condition::Absent);
            assert!(value.is_none());
            let tag = Tag("created".into());
            *value = Some((bytes, tag.clone()));
            Ok(tag)
        })
    }
}

fn lose_register_put_reply(ready: &[Effect], chosen: usize) -> (usize, Outcome) {
    let outcome = if ready[chosen].operation == "register.put.reply" {
        Outcome::Lose
    } else {
        Outcome::Complete
    };
    (chosen, outcome)
}

#[test]
fn cell_head_register_can_lose_the_reply_to_a_committed_put() {
    let head = "head/pool/71/db";
    let contents = Bytes::from_static(b"a hot segment");
    let submitted = contents.clone();
    let run = run_seed(
        41,
        None,
        |io| async move {
            let registers = ScheduledRegisters::new(Arc::new(HeadRegister::default()), io);
            let written = registers.put(head, submitted, Condition::Absent).await;
            let observed = registers.get(head).await;
            (written, observed)
        },
        lose_register_put_reply,
        |_, _| (),
    )
    .unwrap();

    let (written, observed) = run.result.unwrap();
    assert_eq!(written, Err(RegisterError::Ambiguous));
    assert_eq!(observed, Ok(Some((contents, Tag("created".into())))));
}

fn check_log_create(tape: Option<&[Decision]>) -> Vec<Decision> {
    use std::time::Duration;

    use rtdb_logkeeper::{
        LogId,
        log::{
            CellId, DbId, EMPTY_CHAIN, Head, HeadVersion, Log, LogError, LogLimits, Lsn,
            MemorySegmentKeys, NodeId, PoolId, RootBasis, Versioned, db_ref,
            logkeeper::{LogConfig, LogTier, MemoryKeepers},
        },
    };

    let run = run_seed(
        41,
        tape,
        |io| async move {
            let quiet = Duration::from_secs(1);
            let limits = LogLimits {
                quiet_ms: 1000,
                quota_bytes: 64 << 20,
                max_record_bytes: 1 << 20,
                db_log: LogId(1),
            };
            let cell = CellId::new("cell").unwrap();
            let pool = PoolId::new("pool").unwrap();
            let keepers = MemoryKeepers::new(3, 3, limits.quiet_ms);
            let identities = keepers.identities();
            let port = keepers.port([1; 32], NodeId(1), cell.clone(), pool.clone());
            let registers = ScheduledRegisters::new(Arc::new(HeadRegister::default()), io);
            let tier = LogTier::new(
                port,
                Arc::new(registers),
                keepers.members(),
                cell.clone(),
                limits,
                LogConfig::new(quiet),
                identities.clone(),
                Arc::new(MemorySegmentKeys::new()),
            )
            .unwrap();
            let log = tier.log(&pool).unwrap();
            let db = DbId("00000000-0000-0000-0000-000000000001".parse().unwrap());
            let head = log.create(db, Bytes::from_static(b"empty")).await?;
            head.head
                .check_basis(&db_ref(cell, pool, db), identities.as_ref(), None)?;
            Ok::<_, LogError>(head)
        },
        |ready, chosen| {
            assert!(tape.is_none(), "the recording chooser ran during replay");
            lose_register_put_reply(ready, chosen)
        },
        |_, _| (),
    )
    .unwrap();

    assert_eq!(
        run.result.unwrap(),
        Ok(Versioned {
            version: HeadVersion(1),
            head: Head::Cold {
                root: Bytes::from_static(b"empty"),
                through: Lsn(0),
                chain: EMPTY_CHAIN,
                basis: RootBasis::Empty,
                last_masking: Lsn(0),
            },
        })
    );
    let deliveries: Vec<_> = run
        .decisions
        .iter()
        .map(|decision| {
            (
                decision.ready[decision.chosen].operation.as_str(),
                decision.outcome,
            )
        })
        .collect();
    assert_eq!(
        deliveries,
        [
            ("register.put", Outcome::Complete),
            ("register.put.reply", Outcome::Lose),
            ("register.get", Outcome::Complete),
            ("register.get.reply", Outcome::Complete),
        ]
    );
    run.decisions
}

#[test]
fn cell_log_create_replays_across_processes() {
    use std::{env, process::Command};

    use super::tape::{decode_tape, encode_tape};

    const CHILD_TAPE: &str = "RTDB_SIM_REGISTER_TAPE_CHILD";
    const TAPE_MARKER: &str = "RTDB-CELL-TAPE=";
    if let Ok(previous) = env::var(CHILD_TAPE) {
        let recorded = check_log_create(None);
        if !previous.is_empty() {
            let previous = decode_tape(serde_json::from_str(&previous).unwrap());
            assert_eq!(check_log_create(Some(&previous)), recorded);
        }
        println!(
            "{TAPE_MARKER}{}",
            serde_json::to_string(&encode_tape(&recorded)).unwrap()
        );
        return;
    }

    let child = |previous: &str| {
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "registers::cell_log_create_replays_across_processes",
                "--nocapture",
            ])
            .env(CHILD_TAPE, previous)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
            .lines()
            .find_map(|line| {
                line.split_once(TAPE_MARKER)
                    .map(|(_, tape)| tape.to_owned())
            })
            .expect("a successful child prints its schedule tape")
    };
    let first = child("");
    assert_eq!(child(&first), first);
}
