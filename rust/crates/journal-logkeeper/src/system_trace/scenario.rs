use std::{
    env,
    fs::{self, OpenOptions},
    io::{self, BufWriter},
    path::{Path, PathBuf},
    time::Duration,
};

use bytes::Bytes;
use kernel_history::{
    attest::{Anchor, Authority, JournalProof},
    kernel::{self, Params},
};
use kernel_logkeeper::stream::testing::next::{Cluster, Options};

use super::{Limits, StreamMember, StreamRole, Trace, Traced};
use crate::next::{Epoch, Genesis, Guard, Journal, KeyedNamespace, Lsn, Mode, Tenure};

mod application;

const CONTROL: &str = "urn:logkeeper:client:rtdb-system-control";
const WRITER: &str = "urn:logkeeper:client:rtdb-system-writer";
const CLIENT: &str = "urn:logkeeper:client:rtdb-system-reader";
const WRITER_QUIET_MS: u64 = 3_000;
const LIMITS: Limits = Limits {
    max_record_bytes: 4096,
    max_append_bytes: 65_536,
    quota_bytes: 1_048_576,
};

#[tokio::test]
async fn system_trace_seeded() -> io::Result<()> {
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
    if let Some(path) = &directory {
        if fs::read_dir(path)?.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "RTDB_SYSTEM_TRACE_DIR must be empty",
            ));
        }
    }
    for seed in 0..seeds {
        let trace = run_seed(seed)
            .await
            .unwrap_or_else(|error| panic!("seed {seed}: {error}"));
        write_seed(seed, trace, directory.as_deref())?;
    }
    Ok(())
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

async fn run_seed(seed: u64) -> io::Result<Trace> {
    let options = Options {
        keepers: 5,
        quiet_ms: 20_000,
        ..Options::new([CONTROL, WRITER])
            .zones(["zone-a", "zone-b", "zone-c", "zone-d", "zone-e"])
            .clients([CLIENT])
            .limits(LIMITS)
            .seed(seed)
    };
    let mut cluster = Cluster::in_memory(options).await?;
    let trace = Trace::new(seed);
    let client = cluster.reader(CLIENT)?;
    let client = trace.session(&client, 101, Tenure::Writer, false);
    let root = cluster.genesis(1);
    let activation = cluster.genesis(2);
    let control_streams = [root.stream_id(), activation.stream_id()];
    {
        let control = cluster.journal(CONTROL)?;
        let control = trace.session(&control, 100, Tenure::Writer, true);
        for (genesis, role) in [
            (root, StreamRole::Root),
            (activation, StreamRole::Activation),
        ] {
            trace.declare_stream(
                genesis.stream_id(),
                role,
                None,
                LIMITS,
                members(cluster.anchor(), &genesis)?,
            );
            run_control(&control, &client, genesis, seed).await?;
        }
    }

    let anchor = cluster.anchor();
    let authority = Authority {
        journal: JournalProof::default(),
        genesis: anchor.genesis().clone(),
        links: vec![],
    };
    let namespace = KeyedNamespace::from_authority(
        anchor,
        &authority,
        [9; 32],
        Lsn(0),
        Params {
            n: 3,
            ..cluster.params()
        },
        WRITER_QUIET_MS,
    )?;
    let genesis = namespace.genesis(b"rtdb-system-trace/application")?;
    let members = members(anchor, &genesis)?;
    {
        let application = cluster.journal(WRITER)?;
        application::run(&trace, application, genesis, members, seed).await?;
    }
    for stream in control_streams {
        let view = client
            .head(stream, Mode::Linearizable, None)
            .await
            .result
            .map_err(io::Error::other)?;
        assert_eq!((view.head, view.ended), (Lsn(1), false));
    }
    cluster.shutdown().await?;
    Ok(trace)
}

async fn run_control(
    journal: &Traced<'_, impl Journal>,
    client: &Traced<'_, impl crate::next::Reader>,
    genesis: Genesis,
    seed: u64,
) -> io::Result<()> {
    let stream = genesis.stream_id();
    journal
        .create(genesis)
        .await
        .result
        .map_err(io::Error::other)?;
    let epoch = Epoch(1);
    journal
        .seal(stream, epoch, Guard::None, None)
        .await
        .result
        .map_err(io::Error::other)?;
    let payload = Bytes::copy_from_slice(&seed.to_be_bytes());
    let size = journal
        .append(stream, epoch, Lsn(1), vec![payload.clone()], None)
        .await
        .result
        .map_err(io::Error::other)?;
    let head = client
        .head(stream, Mode::Acknowledged, None)
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(head.head, size);
    let page = client
        .read(stream, Lsn(1), 1, Duration::from_secs(2))
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(page.records, vec![(Lsn(1), payload)]);
    journal
        .trim(stream, epoch, size)
        .await
        .result
        .map_err(io::Error::other)?;
    Ok(())
}

fn members(anchor: &Anchor, genesis: &Genesis) -> io::Result<Vec<StreamMember>> {
    let genesis = kernel::Genesis::decode(genesis.as_bytes()).map_err(io::Error::other)?;
    genesis
        .members
        .iter()
        .map(|(member, zone)| {
            let keeper = anchor
                .initial()
                .iter()
                .position(|entry| entry.member == *member && entry.zone == *zone)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "trace fixture member is outside the initial roster",
                    )
                })?;
            Ok(StreamMember {
                keeper: keeper as u64,
                zone: zone.clone(),
            })
        })
        .collect()
}
