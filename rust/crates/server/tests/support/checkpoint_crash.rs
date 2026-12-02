use std::{net::TcpListener, os::unix::process::ExitStatusExt, path::PathBuf};

use rtdb_format::{
    envelope::{ReplicaBody, ReplicaFrame},
    keys::{CURRENT_STORAGE_VERSION, StorageRoot},
};
use rtdb_storage::{
    Error as StorageError,
    log::{Log, LogOffset, ReadOnlyLocalLog},
};
use rtdb_types::StorageEpoch;

use super::{Client, Command, Duration, NoTls, Path, Process, TIMEOUT, fs, private_dir, rows};

const HISTORY: &str =
    "SELECT _id, value, _system_from, COALESCE(CAST(_system_to AS VARCHAR), '<open>')
    FROM docs FOR VALID_TIME AS OF TIMESTAMP '2000-01-02T00:00:00Z' FOR ALL SYSTEM_TIME
    ORDER BY _id, _system_from";

fn start_node(state: &Path) -> (Command, u16, String) {
    let binary = std::env::var_os("RTDB_CHECKPOINT_TEST_BINARY")
        .map_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_rtdb")), PathBuf::from)
        .canonicalize()
        .unwrap();
    let pg = TcpListener::bind("127.0.0.1:0").unwrap();
    let health = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = pg.local_addr().unwrap().port();
    let health_port = health.local_addr().unwrap().port();
    let yaml = state.join("node.yaml");
    fs::write(
        &yaml,
        format!(
            "server: {{host: 127.0.0.1, port: {port}}}
flightSql: null
healthz: {{host: 127.0.0.1, port: {health_port}}}
defaultTz: UTC
log: !Local {{path: {log}}}
storage: !Local {{path: {storage}}}
compactor: {{threads: 0, optIn221: false}}
garbageCollector: {{enabled: false}}
",
            log = serde_json::to_string(state.join("log").to_str().unwrap()).unwrap(),
            storage = serde_json::to_string(state.join("storage").to_str().unwrap()).unwrap(),
        ),
    )
    .unwrap();
    let mut command = Command::new(binary);
    command
        .args(["node", "--memory-limit", "1073741824", "--file"])
        .arg(yaml)
        .env("RTDB_CHECKPOINT_SEGMENTS", "true")
        .env("RTDB_APPLE_SYNC", "full")
        .env_remove("DYLD_INSERT_LIBRARIES");
    (command, port, format!("http://127.0.0.1:{health_port}"))
}

async fn connect(child: &mut Process, http: &reqwest::Client, health: &str, port: u16) -> Client {
    while !http
        .get(format!("{health}/healthz/started"))
        .send()
        .await
        .is_ok_and(|response| response.status().is_success())
    {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "node stopped before catching up to its startup replica position"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (client, connection) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("xtdb")
        .dbname("xtdb")
        .connect(NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}

async fn replica_frames(
    journal: &ReadOnlyLocalLog,
) -> rtdb_storage::Result<Vec<(LogOffset, ReplicaFrame)>> {
    Ok(journal
        .read_range(LogOffset(0), LogOffset(i64::MAX))
        .await?
        .into_iter()
        .map(|record| {
            (
                record.metadata.offset,
                ReplicaFrame::decode(&record.payload).unwrap(),
            )
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classic_local_recovers_a_deferred_checkpoint_after_sigkill() {
    let temp = private_dir();
    let state = temp.path().canonicalize().unwrap();
    let source = state.join("checkpoint_barrier.c");
    let dylib = state.join("checkpoint_barrier.dylib");
    fs::write(&source, include_bytes!("checkpoint_barrier.c")).unwrap();
    assert!(
        Command::new("/usr/bin/clang")
            .args(["-O2", "-Wall", "-Wextra", "-Werror", "-dynamiclib"])
            .arg(source)
            .arg("-o")
            .arg(&dylib)
            .status()
            .unwrap()
            .success()
    );

    let storage_root = StorageRoot::new(CURRENT_STORAGE_VERSION, StorageEpoch(0)).unwrap();
    let scratch = state.join("storage").join(storage_root.key()).join(".tmp");
    let marker = state.join("checkpoint-barrier.txt");
    let journal_path = state.join("log/REPLICA_LOG");
    let http = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()
        .unwrap();

    let (mut command, port, health) = start_node(&state);
    let mut node = Process(
        command
            .env("DYLD_INSERT_LIBRARIES", &dylib)
            .env("RTDB_TEST_CHECKPOINT_SCRATCH", &scratch)
            .env("RTDB_TEST_CHECKPOINT_RECEIPT", &marker)
            .spawn()
            .unwrap(),
    );
    let (payload, before_kill) = tokio::time::timeout(TIMEOUT, async {
        let client = connect(&mut node, &http, &health, port).await;
        client
            .batch_execute(
                "BEGIN READ WRITE;
             INSERT INTO docs (_id, value, _valid_from) VALUES
                 (1, 42, TIMESTAMP '2000-01-01T00:00:00Z'),
                 (2, 7, TIMESTAMP '2000-01-01T00:00:00Z');
             COMMIT SYNC",
            )
            .await
            .unwrap();
        http.post(format!("{health}/system/finish-block?db=xtdb"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
        let payload = loop {
            match fs::read_to_string(&marker) {
                Ok(path) if path.ends_with('\n') => break PathBuf::from(path.trim_end()),
                Ok(_) => (),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
                Err(error) => panic!("read checkpoint barrier receipt: {error}"),
            }
            assert!(
                node.0.try_wait().unwrap().is_none(),
                "node stopped before entering barrier"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(payload.parent(), Some(scratch.as_path()));
        assert!(payload.metadata().unwrap().len() > 0);
        client
            .batch_execute(
                "BEGIN READ WRITE;
             INSERT INTO docs (_id, value, _valid_from)
                 VALUES (1, 43, TIMESTAMP '2000-01-01T00:00:00Z');
             COMMIT SYNC",
            )
            .await
            .unwrap();
        let history = rows(&client, HISTORY).await;
        let values: Vec<_> = history
            .iter()
            .map(|row| (row[0].as_str(), row[1].as_str()))
            .collect();
        assert_eq!(values, [("1", "42"), ("1", "43"), ("2", "7")]);
        (payload, history)
    })
    .await
    .expect("seed, barrier and suffix commit must finish");
    node.0.kill().unwrap();
    let signal = node.0.wait().unwrap().signal();
    assert_eq!(signal, Some(libc::SIGKILL));

    let journal = ReadOnlyLocalLog::open(&journal_path, Default::default()).unwrap();
    let stopped = replica_frames(&journal).await.unwrap();
    let (boundary_offset, boundary_term, block, cut) = stopped
        .iter()
        .find_map(|(offset, frame)| match &frame.message {
            Some(ReplicaBody::BlockBoundary(boundary))
                if boundary.deferred_checkpoint == Some(true) =>
            {
                Some((
                    *offset,
                    frame.term,
                    boundary.block_index.unwrap(),
                    boundary.latest_processed_msg_id.unwrap(),
                ))
            }
            _ => None,
        })
        .expect("durable deferred boundary at SIGKILL");
    let suffix: Vec<_> = stopped
        .iter()
        .filter_map(|(offset, frame)| match &frame.message {
            Some(ReplicaBody::ResolvedTx(tx))
                if *offset > boundary_offset && tx.committed == Some(true) =>
            {
                Some((*offset, frame.term, tx.src_msg_id.unwrap()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(suffix.len(), 1);
    let (suffix_offset, suffix_term, suffix_source) = suffix[0];
    assert_eq!(suffix_term, boundary_term);
    assert!(suffix_source > cut);
    assert!(!stopped.iter().any(|(_, frame)| matches!(&frame.message,
        Some(ReplicaBody::BlockUploaded(upload)) if upload.block_index == Some(block))));
    println!(
        "sigkill={signal:?} payload={payload:?} block={block} boundary={boundary_offset:?} term={boundary_term:?} cut={cut} suffix={suffix_offset:?} suffix_source={suffix_source} uploads_before_kill=0"
    );
    println!("history_before_kill={before_kill:?}");

    let (mut command, port, health) = start_node(&state);
    let mut recovered = Process(command.spawn().unwrap());
    let history = tokio::time::timeout(TIMEOUT, async {
        let client = connect(&mut recovered, &http, &health, port).await;
        rows(&client, HISTORY).await
    })
    .await
    .expect("history must recover after reopening");
    assert_eq!(history, before_kill);
    println!("history_after_reopen={history:?}");

    let (offset, term, upload) = tokio::time::timeout(TIMEOUT, async {
        loop {
            let frames = match replica_frames(&journal).await {
                Ok(frames) => frames,
                // A read of the live journal can race a partial append at its tip.
                Err(StorageError::CorruptLog { .. }) => Vec::new(),
                Err(error) => panic!("read recovered replica journal: {error}"),
            };
            if let Some(upload) =
                frames
                    .into_iter()
                    .find_map(|(offset, frame)| match frame.message {
                        Some(ReplicaBody::BlockUploaded(upload))
                            if upload.block_index == Some(block) =>
                        {
                            Some((offset, frame.term, upload))
                        }
                        _ => None,
                    })
            {
                break upload;
            }
            assert!(
                recovered.0.try_wait().unwrap().is_none(),
                "node stopped before publishing the recovered checkpoint"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("checkpoint must publish after reopening");
    assert!(offset > suffix_offset);
    assert!(term > boundary_term);
    assert_eq!(upload.latest_processed_msg_id, Some(cut));
    let digest = upload.catalog_sha256.unwrap();
    assert_eq!(digest.len(), 32);
    println!(
        "recovered_block={block} upload={offset:?} term={term:?} catalog_sha256={digest:02x?}"
    );
}
