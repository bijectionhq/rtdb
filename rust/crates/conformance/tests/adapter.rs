#![cfg(feature = "adapter")]

use std::{
    env,
    fs::File,
    io::Read,
    net::IpAddr,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    time::Duration,
};

use futures::FutureExt as _;
use rtdb_conformance::{
    HostedCase, Operation, Result,
    adapter::{Adapter, Metadata, Target, now},
    run, vectors,
};
use tonic::transport::Channel;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FixtureDescriptor {
    source_revision: String,
    endpoint: String,
    database_name: String,
    database_id: uuid::Uuid,
    pool: String,
    #[serde(rename = "feed_key")]
    _feed_key: String,
    credentials_file: PathBuf,
    #[serde(rename = "fault_actuator")]
    _fault_actuator: PathBuf,
    #[serde(rename = "fault_socket")]
    _fault_socket: PathBuf,
}

fn read_document<T: serde::de::DeserializeOwned>(path: &Path) -> T {
    const LIMIT: u64 = 64 << 10;
    let file = File::open(path).expect("open the Atlas fixture document");
    assert!(
        file.metadata()
            .expect("stat the Atlas fixture document")
            .is_file()
    );
    let mut bytes = Vec::new();
    file.take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .expect("read the Atlas fixture document");
    assert!(
        bytes.len() as u64 <= LIMIT,
        "Atlas fixture document exceeds its bound"
    );
    serde_json::from_slice(&bytes).unwrap_or_else(|_| panic!("invalid Atlas fixture document"))
}

#[tokio::test]
#[ignore = "requires the disposable Store fixture owned by Atlas"]
async fn adapter_server() -> Result<()> {
    let path = PathBuf::from(env::var_os("ATLAS_RTDB_FIXTURE").expect("Atlas fixture descriptor"));
    let fixture: FixtureDescriptor = read_document(&path);
    let revision = &fixture.source_revision;
    assert!(
        revision.len() == 40
            && revision
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && revision.bytes().any(|byte| byte != b'0'),
        "Atlas must supply a full lowercase Git commit"
    );
    assert!(
        !fixture.database_id.is_nil()
            && !fixture.database_name.is_empty()
            && !fixture.pool.is_empty()
    );
    assert_eq!(
        fixture.credentials_file.file_name(),
        Some(fixture.credentials_file.as_os_str())
    );
    let authorization: String = read_document(&path.with_file_name(&fixture.credentials_file));
    assert!(
        !authorization.is_empty(),
        "Atlas must supply a database credential"
    );
    let mut authorization: tonic::metadata::AsciiMetadataValue = authorization
        .parse()
        .unwrap_or_else(|_| panic!("invalid Atlas database credential"));
    authorization.set_sensitive(true);
    let metadata = Metadata {
        authorization: Some(authorization),
        capability_chain: None,
    };
    let target = Target {
        name: fixture.database_name,
        id: *fixture.database_id.as_bytes(),
        writer_epoch: None,
    };
    let channel = Channel::from_shared(fixture.endpoint)
        .expect("Atlas must supply an adapter endpoint")
        .connect_timeout(Duration::from_secs(10));
    assert!(
        channel.uri().scheme_str() == Some("http")
            && channel.uri().host().is_some_and(|host| {
                host.trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
            }),
        "Atlas must supply its loopback HTTP/2 relay"
    );
    let channel = channel.connect().await?;
    let mut failures = Vec::new();
    let hosted_case_budget = Duration::from_secs(60);
    let atlas = HostedCase::ALL.into_iter().filter(|case| !case.requires_family());
    let hosted_count = u32::try_from(atlas.clone().count())?;
    for case in atlas {
        let run_case = AssertUnwindSafe(async {
            let mut runner = Adapter::new(
                channel.clone(),
                target.clone(),
                metadata.clone(),
                case.features(),
            )?;
            runner.require_revision(revision).await?;
            case.run(&mut runner).await
        })
        .catch_unwind();
        match tokio::time::timeout(hosted_case_budget, run_case).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => failures.push(format!("{case:?}: {error}")),
            Ok(Err(_)) => failures.push(format!("{case:?} failed an assertion")),
            Err(_) => failures.push(format!("{case:?} timed out")),
        }
    }

    // Atlas's Store contract owns the fork vector on this shared parent. A second fork would
    // leave an older birth pin and change the floor that vector is meant to observe.
    // A terminal seal would end the shared parent for every later vector.
    let epoch = now();
    let vectors_at_epoch = vectors(epoch);
    let cases: Vec<_> = vectors_at_epoch
        .iter()
        .enumerate()
        .filter(|(_, vector)| {
            !vector
                .operation
                .iter()
                .any(|check| matches!(&check.operation, Operation::Fork { .. } | Operation::Seal))
        })
        .map(|(index, vector)| {
            let mut due_wait = Duration::ZERO;
            let last = vector
                .operation
                .iter()
                .filter_map(|check| match &check.operation {
                    Operation::Dues { through, .. } | Operation::CancelDue { through, .. } => {
                        due_wait += Adapter::ROW_DUE_WAIT;
                        Some(through.0)
                    }
                    Operation::AwaitCoverage { until, .. } | Operation::WaitUntil(until) => {
                        Some(until.0)
                    }
                    _ => None,
                })
                .max()
                .unwrap_or(epoch.0);
            let until_last = Duration::from_micros(last.saturating_sub(epoch.0).max(0) as u64);
            (index, until_last + due_wait)
        })
        .collect();
    let vector_count = u32::try_from(cases.len())?;
    let shared = Duration::from_secs(28 * 60)
        .checked_sub(hosted_case_budget * hosted_count)
        .and_then(|remaining| remaining.checked_sub(cases.iter().map(|(_, wait)| *wait).sum()))
        .and_then(|remaining| remaining.checked_div(vector_count))
        .filter(|share| !share.is_zero())
        .ok_or("Atlas has insufficient time for the native vectors' declared waits")?;
    for (case, wait) in cases {
        let vector = vectors(now()).into_iter().nth(case).unwrap();
        let run_vector = AssertUnwindSafe(async {
            let mut runner = Adapter::new(
                channel.clone(),
                target.clone(),
                metadata.clone(),
                vector.features,
            )?;
            runner.require_revision(revision).await?;
            runner.serving_epoch(&fixture.pool).await?;
            run(&mut runner, &vector).await
        })
        .catch_unwind();
        match tokio::time::timeout(wait + shared.min(Duration::from_secs(150)), run_vector).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => failures.push(format!("{}: {error}", vector.name)),
            Ok(Err(_)) => failures.push(format!("{} failed an assertion", vector.name)),
            Err(_) => failures.push(format!("{} timed out", vector.name)),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n").into())
    }
}
