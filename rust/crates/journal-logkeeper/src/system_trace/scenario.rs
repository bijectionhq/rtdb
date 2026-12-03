use std::{
    env,
    fs::{self, OpenOptions},
    future::Future,
    io::{self, BufWriter},
    path::{Path, PathBuf},
    time::Duration,
};

use bytes::Bytes;
use journal_history::kernel::Caller;
use signed_logkeeper::stream::testing::dst::{
    Decision, Effect, Io, Outcome, Quiescence, Scheduler,
};
use tokio::runtime::Builder;

use super::{Limits, Session, StreamRole, Trace, Traced};
use crate::{
    Durability, Epoch, Genesis, Journal, Keepers, LogSpec, Lsn, Mode, Reader, Record, Tenure,
};

mod application;
mod fixture;

const CONTROL: u8 = 101;
const WRITER: u8 = 102;
const READER: u8 = 103;
const LIMITS: Limits = Limits {
    max_record_bytes: fixture::PARAMS.max_record_bytes as usize,
    max_append_bytes: fixture::PARAMS.max_batch_bytes as usize,
    quota_bytes: fixture::PARAMS.quota_bytes,
};

#[test]
fn system_trace_seeded() -> io::Result<()> {
    let seeds = match env::var("RTDB_SYSTEM_TRACE_SEEDS") {
        Ok(raw) => raw
            .parse()
            .ok()
            .filter(|count: &u64| *count > 0)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "RTDB_SYSTEM_TRACE_SEEDS must be positive",
                )
            })?,
        Err(env::VarError::NotPresent) => 1,
        Err(error) => return Err(io::Error::new(io::ErrorKind::InvalidInput, error)),
    };
    let directory = env::var_os("RTDB_SYSTEM_TRACE_DIR").map(PathBuf::from);
    if let Some(path) = &directory
        && fs::read_dir(path)?.next().is_some()
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "RTDB_SYSTEM_TRACE_DIR must be empty",
        ));
    }
    for seed in 0..seeds {
        let (trace, _) = scheduled(
            seed,
            None,
            |_| Outcome::Complete,
            |effects| async move {
                let fixture = fixture::Fixture::start(effects).await?;
                let result = run_seed(&fixture, seed).await;
                fixture.close().await?;
                result
            },
        )
        .map_err(|error| io::Error::other(format!("seed {seed}: {error}")))?;
        write_seed(seed, trace, directory.as_deref())?;
    }
    Ok(())
}

fn scheduled<T, F: Future<Output = io::Result<T>>>(
    seed: u64,
    replay: Option<&[Decision]>,
    inject: impl FnMut(&Effect) -> Outcome,
    work: impl FnOnce(Io) -> F,
) -> io::Result<(T, Vec<Decision>)> {
    let quiescence = Quiescence::default();
    let mut runtime = Builder::new_current_thread();
    quiescence.install(&mut runtime);
    runtime
        .enable_time()
        .start_paused(true)
        .build()?
        .block_on(async {
            let (mut scheduler, effects) = Scheduler::new(seed, quiescence);
            let result = scheduler.drive(work(effects), replay, inject).await??;
            Ok((result, scheduler.trace().to_vec()))
        })
}

fn write_seed(seed: u64, trace: Trace, directory: Option<&Path>) -> io::Result<()> {
    match directory {
        Some(directory) => {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join(format!("{seed}.jsonl")))?;
            trace.write(BufWriter::new(file))
        }
        None => trace.write(io::sink()),
    }
}

async fn run_seed(fixture: &fixture::Fixture, seed: u64) -> io::Result<Trace> {
    let trace = Trace::new(seed);
    let (control, owner) = fixture.session(CONTROL, "writers");
    let (reader, observer) = fixture.session(READER, "readers");
    let root = genesis(&control, seed, 1, &owner, &observer)?;
    let activation = genesis(&control, seed, 2, &owner, &observer)?;
    let control = trace.session(
        control.contract().as_ref(),
        session(1, &owner),
        Tenure::Writer,
    );
    let reader = trace.session(
        reader.contract().as_ref(),
        session(2, &observer),
        Tenure::Writer,
    );
    let control_streams = [root.stream_id(), activation.stream_id()];
    for (genesis, role) in [
        (root, StreamRole::Root),
        (activation, StreamRole::Activation),
    ] {
        trace.declare_stream(genesis.stream_id(), role, None, LIMITS, fixture.members());
        run_control(&control, &reader, genesis, seed).await?;
    }

    let (application, writer) = fixture.session(WRITER, "writers");
    let genesis = genesis(&application, seed, 3, &writer, &observer)?;
    application::run(
        &trace,
        application.contract().clone(),
        session(0, &writer),
        genesis,
        fixture.members(),
        seed,
    )
    .await?;

    for stream in control_streams {
        let view = reader
            .head(stream, Mode::Linearizable, None)
            .await
            .result
            .map_err(io::Error::other)?;
        assert_eq!((view.head, view.ended), (Lsn(1), false));
    }
    Ok(trace)
}

async fn run_control(
    journal: &Traced<'_, impl Journal + ?Sized>,
    reader: &Traced<'_, impl Reader + ?Sized>,
    genesis: Genesis,
    seed: u64,
) -> io::Result<()> {
    let stream = genesis.stream_id();
    let created = journal
        .create(genesis)
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(stream, created);
    let epoch = Epoch(1);
    journal
        .claim(stream, epoch, Tenure::Writer, None)
        .await
        .result
        .map_err(io::Error::other)?;
    let payload = Bytes::copy_from_slice(&seed.to_be_bytes());
    let size = journal
        .append(
            stream,
            epoch,
            Lsn(1),
            vec![Record::plain(payload.clone())],
            None,
        )
        .await
        .result
        .map_err(io::Error::other)?;
    let head = reader
        .head(stream, Mode::Acknowledged, None)
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(head.head, size);
    let page = reader
        .read(stream, Lsn(1), 1, Duration::from_secs(2))
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(page.records, vec![(Lsn(1), payload)]);
    Ok(())
}

fn session(proposal: u128, caller: &Caller) -> Session {
    Session {
        proposal,
        key: caller.key,
        node: caller.node,
        scope: caller.scope.clone(),
        steward: false,
    }
}

fn genesis(
    keepers: &Keepers,
    seed: u64,
    role: u8,
    writer: &Caller,
    reader: &Caller,
) -> io::Result<Genesis> {
    keepers.genesis(LogSpec {
        nonce: (u128::from(seed) << 8) | u128::from(role),
        writer_scope: writer.scope.clone(),
        reader_scope: reader.scope.clone(),
        quiet_ms: None,
        config: crate::StreamConfig {
            read_fanout: 1,
            ..crate::StreamConfig::default()
        },
        durability: Durability::Quorum,
        fork: None,
    })
}

#[test]
fn fixture_stamp_authenticates_the_challenge_and_distinct_keeper_shares() -> io::Result<()> {
    let challenge = [81; 32];
    let (stamp, _) = scheduled(
        1,
        None,
        |_| Outcome::Complete,
        |effects| async move {
            let fixture = fixture::Fixture::start(effects).await?;
            let (keepers, writer) = fixture.session(WRITER, "writers");
            assert_eq!(keepers.node(), &writer.node);
            assert_eq!(keepers.scope(), &writer.scope);
            let stamp = keepers.stamp(challenge).await;
            fixture.close().await?;
            stamp.map_err(io::Error::other)
        },
    )?;
    assert_eq!(stamp.challenge(), &challenge);
    let known = stamp
        .shares()
        .iter()
        .map(|share| share.keeper)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(known.len(), stamp.shares().len());
    assert!(known.len() >= 2);
    let (lower, upper) = stamp.bound();
    assert!(stamp.shares().iter().all(|share| {
        let offset = i64::try_from(share.keeper).unwrap();
        share.lower_micros == 1_000 + offset
            && share.upper_micros == 1_100 + offset
            && lower <= share.lower_micros
            && upper >= share.upper_micros
    }));
    Ok(())
}

#[test]
fn scheduled_keeper_handoff_replays_a_lost_reply_and_terminal_head() -> io::Result<()> {
    let mut dropped = false;
    let address = format!("{:032x}/{:032x}", WRITER, 1);
    let inject = |effect: &Effect| {
        if !dropped && effect.endpoint == address && effect.operation == "wire.append-reply" {
            dropped = true;
            Outcome::Lose
        } else {
            Outcome::Complete
        }
    };
    let (observed, tape) = scheduled(42, None, inject, directed_handoff)?;
    assert!(tape.iter().any(|decision| {
        decision.outcome == Outcome::Lose
            && decision.ready[decision.chosen].operation == "wire.append-reply"
    }));
    assert!(
        tape.iter()
            .any(|decision| decision.ready[decision.chosen].operation == "wal.sync")
    );
    let (replayed, replay) = scheduled(
        42,
        Some(&tape),
        |_| unreachable!("replay takes outcomes from the recording"),
        directed_handoff,
    )?;
    assert_eq!(observed, replayed);
    assert_eq!(tape, replay);
    Ok(())
}

async fn directed_handoff(effects: Io) -> io::Result<crate::Page> {
    use rtdb_tenure::port::{ClaimRefusal, Epoch as TenureEpoch, FencedLog, Pos};

    use crate::JournalError;

    let fixture = fixture::Fixture::start(effects).await?;
    let (owner, writer) = fixture.session(WRITER, "writers");
    let (successor, candidate) = fixture.session(CONTROL, "writers");
    let (observer, reader) = fixture.session(READER, "readers");
    let genesis = genesis(&owner, 99, 3, &writer, &reader)?;
    let stream = genesis.stream_id();
    let owned = owner.create(genesis).await.map_err(io::Error::other)?;
    let successor = successor.log(stream);
    let observer = observer.log(stream);
    let (first, second) = (Epoch(1), Epoch(2));
    assert_eq!(
        FencedLog::claim(&owned, TenureEpoch(first.0)).await,
        Ok(Pos(0))
    );
    assert_eq!(
        successor.claim(second, Tenure::Writer).await,
        Err(JournalError::Active {
            quiet_ms: fixture::PARAMS.quiet_ms
        })
    );
    assert_eq!(
        FencedLog::claim(&observer, TenureEpoch(second.0)).await,
        Err(ClaimRefusal::Unauthorized)
    );
    let payload = Bytes::from_static(b"acknowledged on the surviving quorum");
    assert_eq!(
        owned
            .append(
                first,
                Lsn(1),
                vec![Record {
                    bytes: payload.clone(),
                    masking: false
                }]
            )
            .await,
        Ok(Lsn(1))
    );
    owned
        .release(first, Some(candidate.node))
        .await
        .map_err(io::Error::other)?;
    let old = owned.head_lin().await.map_err(io::Error::other)?;
    assert!(old.released && !old.holds(first));
    assert_eq!(old.released_to, Some(candidate.node));
    assert_eq!(
        FencedLog::claim(&successor, TenureEpoch(second.0)).await,
        Ok(Pos(1))
    );
    let page = observer
        .read(Lsn(1), 1, Duration::ZERO)
        .await
        .map_err(io::Error::other)?;
    assert_eq!(page.records, vec![(Lsn(1), payload)]);
    successor
        .end(second, Lsn(1), false)
        .await
        .map_err(io::Error::other)?;
    let terminal = successor.head_lin().await.map_err(io::Error::other)?;
    assert!(terminal.ended && !terminal.holds(second));
    assert_eq!(
        FencedLog::claim(&successor, TenureEpoch(3)).await,
        Err(ClaimRefusal::Ended)
    );
    fixture.close().await?;
    Ok(page)
}

#[test]
fn scheduled_custody_preserves_a_batch_with_a_lost_acknowledgement() -> io::Result<()> {
    use crate::{
        JournalError,
        testing::{Call, Fault, FaultJournal},
    };

    scheduled(
        43,
        None,
        |_| Outcome::Complete,
        |effects| async move {
            let fixture = fixture::Fixture::start(effects).await?;
            let (owner, writer) = fixture.session(WRITER, "writers");
            let (successor, candidate) = fixture.session(CONTROL, "writers");
            let (_, reader) = fixture.session(READER, "readers");
            let steward = fixture.steward();
            let genesis = genesis(&owner, 100, 3, &writer, &reader)?;
            let stream = genesis.stream_id();
            let owned = owner.create(genesis).await.map_err(io::Error::other)?;
            let parked = steward.log(stream);
            let successor = successor.log(stream);
            assert_eq!(owned.claim(Epoch(1), Tenure::Writer).await, Ok(Lsn(0)));
            let journal = FaultJournal::new(owner.contract().clone());
            journal.inject(Call::Append, Fault::DropReply);
            let records = [Bytes::from_static(b"one"), Bytes::from_static(b"two")];
            assert_eq!(
                journal
                    .append(
                        stream,
                        Epoch(1),
                        Lsn(1),
                        records.iter().cloned().map(Record::plain).collect()
                    )
                    .await,
                Err(JournalError::Unavailable)
            );
            owned
                .release(Epoch(1), Some(*steward.node()))
                .await
                .map_err(io::Error::other)?;
            assert_eq!(parked.claim(Epoch(2), Tenure::Custody).await, Ok(Lsn(2)));
            let view = successor.head_lin().await.map_err(io::Error::other)?;
            assert_eq!((view.kind, view.head), (Some(Tenure::Custody), Lsn(2)));
            assert!(!view.holds(Epoch(2)));
            parked
                .release(Epoch(2), Some(candidate.node))
                .await
                .map_err(io::Error::other)?;
            let (adopted, serving) = successor
                .claim_serving(Epoch(3))
                .await
                .map_err(io::Error::other)?;
            assert_eq!(adopted, Lsn(2));
            assert!(serving.holds(Epoch(3)));
            let page = successor
                .read(Lsn(1), 2, Duration::ZERO)
                .await
                .map_err(io::Error::other)?;
            assert_eq!(
                page.records,
                vec![(Lsn(1), records[0].clone()), (Lsn(2), records[1].clone())]
            );
            fixture.close().await
        },
    )
    .map(|_| ())
}

#[test]
fn scheduled_keeper_heads_report_the_real_masking_watermark() -> io::Result<()> {
    scheduled(
        44,
        None,
        |_| Outcome::Complete,
        |effects| async move {
            let fixture = fixture::Fixture::start(effects).await?;
            let (owner, writer) = fixture.session(WRITER, "writers");
            let (observer, reader) = fixture.session(READER, "readers");
            let genesis = genesis(&owner, 101, 3, &writer, &reader)?;
            let stream = genesis.stream_id();
            let log = owner.create(genesis).await.map_err(io::Error::other)?;
            let epoch = Epoch(1);
            assert_eq!(log.claim(epoch, Tenure::Writer).await, Ok(Lsn(0)));
            let records = [false, true, false]
                .into_iter()
                .map(|masking| Record {
                    bytes: Bytes::from_static(b"record"),
                    masking,
                })
                .collect();
            assert_eq!(log.append(epoch, Lsn(1), records).await, Ok(Lsn(3)));
            let observer = observer.log(stream);
            let acknowledged = observer
                .head_acknowledged()
                .await
                .map_err(io::Error::other)?;
            let linearizable = observer.head_lin().await.map_err(io::Error::other)?;
            for view in [acknowledged, linearizable] {
                assert_eq!((view.head, view.last_masking), (Lsn(3), Lsn(2)));
            }
            fixture.close().await
        },
    )
    .map(|_| ())
}
