//! Signed history and salvage on the public Logkeeper harness (H5, H9).

use sha2::{Digest as _, Sha256};
use signed_logkeeper::stream::testing::tamper;

use super::*;
use crate::history::{HistoryArchive, TimedOriginal};

const APP: &str = "urn:logkeeper:client:app";
const OTHER: &str = "urn:logkeeper:client:other";
const E1: Epoch = Epoch(1);

fn record(at: u64) -> Bytes {
    Bytes::from(format!("record {at}"))
}

async fn cluster(options: Options) -> Cluster {
    Cluster::in_memory(options).await.unwrap()
}

/// A fresh stream sealed at epoch 1 with `records` single-record appends.
async fn stream_with(
    cluster: &Cluster,
    journal: &StreamJournal,
    nonce: u128,
    records: u64,
) -> StreamId {
    let stream = journal.create(testing::genesis(cluster, nonce)).await.unwrap();
    assert_eq!(journal.seal(stream, E1).await, Ok(Lsn(0)));
    for at in 1..=records {
        let appended = journal.append(stream, E1, Lsn(at), vec![record(at)]).await;
        assert_eq!(appended, Ok(Lsn(at)));
    }
    stream
}

/// Waits until `keepers` keepers serve a stored certified cut at `size`.
async fn certified(journal: &StreamJournal, stream: StreamId, keepers: usize, size: u64) {
    for _ in 0..400 {
        if let Ok(survivors) = journal.survivors(stream).await
            && survivors.len() >= keepers
            && survivors
                .iter()
                .all(|survivor| survivor.end() == Lsn(size))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the keepers never stored a certified head at {size}");
}

fn anchor_of(cluster: &Cluster) -> JournalTrustAnchor {
    JournalTrustAnchor(cluster.anchor().clone())
}

fn foreign_of(cluster: &Cluster) -> JournalTrustAnchor {
    JournalTrustAnchor(cluster.foreign_anchor())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cut_inclusion_and_archive_verify_under_the_local_anchor() {
    let cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    assert_eq!(journal.anchor(), &anchor);
    let stream = stream_with(&cluster, &journal, 1, 4).await;
    assert_eq!(journal.timed_original_capacity(stream).await, Ok(None));

    let cut = journal.cut(stream, Lsn(4)).await.unwrap();
    cut.verify(&anchor).unwrap();
    assert_eq!(cut.stream(), stream);
    assert_eq!(cut.end(), Lsn(4));
    assert_eq!(cut.journal(), anchor.journal());

    let inclusion = journal.inclusion(stream, Lsn(2), Lsn(4)).await.unwrap();
    let leaf = inclusion.verify(&anchor).unwrap();
    assert_eq!(
        (leaf.stream, leaf.at, leaf.writer_epoch),
        (stream, Lsn(2), E1)
    );
    assert_eq!(
        leaf.payload_sha256,
        <[u8; 32]>::from(Sha256::digest(record(2)))
    );
    assert_eq!(leaf.timing, None);
    assert!(inclusion.cut().same_prefix(&cut));

    let archive = journal.archive(stream, Lsn(4)).await.unwrap();
    archive.verify(&anchor).unwrap();
    assert!(archive.cut().same_prefix(&cut));
    let offline = archive.inclusion(Lsn(3)).unwrap().verify(&anchor).unwrap();
    assert_eq!(offline.at, Lsn(3));
    assert_eq!(archive.inclusion(Lsn(5)), Err(InvalidProof));

    // An archive is a file: it reads back verifiable.
    let mut bytes = Vec::new();
    archive.write_to(&mut bytes).unwrap();
    let read = HistoryArchive::read_from(&mut bytes.as_slice()).unwrap();
    assert_eq!(read, archive);
    read.verify(&anchor).unwrap();

    // A cut ahead of the head does not exist.
    assert_eq!(
        journal.cut(stream, Lsn(5)).await,
        Err(JournalError::Conflict { head: Lsn(4) })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_anchor_is_refused() {
    let cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let foreign = foreign_of(&cluster);
    assert!(foreign.independent_of(&anchor));
    assert!(anchor.independent_of(&foreign));
    assert!(!anchor.independent_of(&anchor));
    assert_ne!(foreign.journal(), anchor.journal());
    let stream = stream_with(&cluster, &journal, 1, 3).await;

    let cut = journal.cut(stream, Lsn(3)).await.unwrap();
    let inclusion = journal.inclusion(stream, Lsn(1), Lsn(3)).await.unwrap();
    let archive = journal.archive(stream, Lsn(3)).await.unwrap();
    assert_eq!(cut.verify(&foreign), Err(InvalidProof));
    assert_eq!(inclusion.verify(&foreign), Err(InvalidProof));
    assert_eq!(archive.verify(&foreign), Err(InvalidProof));

    // So is another running journal's: control and application are independent.
    let control = self::cluster(Options::new([APP]).seed(1).independent()).await;
    assert!(anchor_of(&control).independent_of(&anchor));
    assert_eq!(cut.verify(&anchor_of(&control)), Err(InvalidProof));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn permanent_close_proves_the_exact_head_and_floor() {
    let cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let stream = stream_with(&cluster, &journal, 1, 3).await;
    journal.trim(stream, E1, Lsn(1)).await.unwrap();
    let head = Lsn(3);
    let floor = Lsn(2);
    let anchor = journal.anchor();
    let open = journal.cut(stream, head).await.unwrap();
    assert_eq!(open.verified_closed_floor(anchor), Ok(None));

    let closed = journal.close_at(stream, head, floor).await.unwrap();
    assert!(closed.same_prefix(&open));
    assert_eq!(closed.verified_closed_floor(anchor), Ok(Some(floor)));
    assert_eq!(closed.verified_closed_floor(&foreign_of(&cluster)), Err(InvalidProof));
    let mut historical_head = open;
    historical_head.0.authority = closed.0.authority.clone();
    assert_eq!(historical_head.verified_closed_floor(anchor), Ok(Some(floor)));
    assert_eq!(journal.close(stream).await.unwrap().verified_closed_floor(anchor), Ok(Some(floor)));
    assert_eq!(journal.close_at(stream, head, Lsn(1)).await, Err(JournalError::Conflict { head }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tampered_proof_is_refused() {
    let cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let stream = stream_with(&cluster, &journal, 1, 4).await;

    let mut cut = journal.cut(stream, Lsn(4)).await.unwrap();
    cut.verify(&anchor).unwrap();
    tamper(&mut cut.0);
    assert_eq!(cut.verify(&anchor), Err(InvalidProof));

    let mut archive = journal.archive(stream, Lsn(4)).await.unwrap();
    tamper(&mut archive.0);
    assert_eq!(archive.verify(&anchor), Err(InvalidProof));
    // The same flaw in a file.
    let mut bytes = Vec::new();
    archive.write_to(&mut bytes).unwrap();
    let read = HistoryArchive::read_from(&mut bytes.as_slice()).unwrap();
    assert_eq!(read.verify(&anchor), Err(InvalidProof));

    let mut inclusion = journal.inclusion(stream, Lsn(2), Lsn(4)).await.unwrap();
    tamper(&mut inclusion.0);
    assert_eq!(inclusion.verify(&anchor), Err(InvalidProof));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inclusion_is_provable_after_a_trim() {
    let cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let stream = stream_with(&cluster, &journal, 1, 4).await;
    let archive = journal.archive(stream, Lsn(4)).await.unwrap();

    journal.trim(stream, E1, Lsn(2)).await.unwrap();
    assert_eq!(
        journal.read(stream, Lsn(1), 10, Duration::ZERO).await,
        Err(JournalError::Trimmed { floor: Lsn(3) }),
        "the records through 2 are gone"
    );

    // The signed leaf of a trimmed record stays provable, from the keepers
    // and from the archive taken before the trim.
    for at in [1, 2, 4] {
        let inclusion = journal.inclusion(stream, Lsn(at), Lsn(4)).await.unwrap();
        assert_eq!(inclusion.verify(&anchor).unwrap().at, Lsn(at));
        let offline = archive.inclusion(Lsn(at)).unwrap();
        assert_eq!(offline.verify(&anchor).unwrap().at, Lsn(at));
    }
    let after = journal.archive(stream, Lsn(4)).await.unwrap();
    after.verify(&anchor).unwrap();
    assert!(after.cut().same_prefix(&archive.cut()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proof_crosses_a_keeper_repair() {
    let mut cluster = cluster(Options::new([APP, OTHER]).spares(1)).await;
    let first = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let stream = stream_with(&cluster, &first, 1, 3).await;
    let before = first.cut(stream, Lsn(3)).await.unwrap();
    let ensemble = first.writer.ensemble(stream).await.unwrap();

    // The member in the spare's zone is lost, and a repairer pass reconfigures
    // the stream onto the roster keeper outside its ensemble.
    let zone = [cluster.keepers()[0], cluster.spares()[0]];
    let lost = *ensemble
        .iter()
        .find(|member| zone.contains(member))
        .expect("one member per zone");
    cluster.lose(&[lost]).await.unwrap();
    let report = cluster.repair_now(lost).await.unwrap();
    assert_eq!(report.pending(), 0, "{report:?}");

    // The repairer fenced the first writer. A successor takes over and commits.
    let second = journal(&cluster, OTHER);
    let mut epoch = Epoch(2);
    let head = loop {
        match second.seal(stream, epoch).await {
            Ok(head) => break head,
            Err(JournalError::Fenced { current }) => epoch = Epoch(current.0 + 1),
            Err(error) => panic!("{error:?}"),
        }
    };
    assert_eq!(head, Lsn(3));
    assert_eq!(
        second.append(stream, epoch, Lsn(4), vec![record(4)]).await,
        Ok(Lsn(4))
    );
    let ensemble = second.writer.ensemble(stream).await.unwrap();
    assert!(!ensemble.contains(&lost), "{ensemble:?}");

    // A cut under the repaired ensemble proves a record the old one committed,
    // and the old cut still verifies.
    let after = second.cut(stream, Lsn(4)).await.unwrap();
    after.verify(&anchor).unwrap();
    before.verify(&anchor).unwrap();
    for at in [1, 3, 4] {
        let inclusion = second.inclusion(stream, Lsn(at), Lsn(4)).await.unwrap();
        assert_eq!(inclusion.verify(&anchor).unwrap().at, Lsn(at));
    }
    let archive = second.archive(stream, Lsn(4)).await.unwrap();
    archive.verify(&anchor).unwrap();
    let old = second.inclusion(stream, Lsn(2), Lsn(3)).await.unwrap();
    assert!(old.cut().same_prefix(&before));
    assert!(!old.cut().same_prefix(&after));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timed_original_returns_its_inclusion() {
    let cluster = cluster(Options::new([APP]).timed()).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let stream = stream_with(&cluster, &journal, 1, 0).await;
    let payload = Bytes::from_static(b"timed original");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;
    let original = TimedOriginal {
        stream,
        epoch: E1,
        at: Lsn(1),
        payload_sha256: Sha256::digest(&payload).into(),
        exclusive_cutoff_micros: now + 60_000_000,
        receiver_certificate_sha256: cluster.receiver_certificate_sha256().unwrap(),
    };
    let inclusion = journal
        .append_timed_original(original, payload.clone())
        .await
        .unwrap();
    let leaf = inclusion.verify(&anchor).unwrap();
    assert_eq!(
        (leaf.stream, leaf.at, leaf.writer_epoch),
        (stream, Lsn(1), E1)
    );
    assert_eq!(leaf.payload_sha256, original.payload_sha256);
    let timing = leaf.timing.expect("a timed leaf");
    assert_eq!(
        timing.exclusive_cutoff_micros,
        original.exclusive_cutoff_micros
    );
    assert_eq!(
        timing.receiver_certificate_sha256,
        original.receiver_certificate_sha256
    );
    assert!(timing.quorum_sync_upper_micros < timing.exclusive_cutoff_micros);
    assert!(journal.timed_original_capacity(stream).await.unwrap().is_some());

    // A retry and another reader prove the same original.
    let retry = journal
        .append_timed_original(original, payload)
        .await
        .unwrap();
    assert_eq!(retry.verify(&anchor).unwrap(), leaf);
    let other = self::journal(&cluster, APP);
    assert_eq!(
        other
            .prove_timed_original(original)
            .await
            .unwrap()
            .verify(&anchor)
            .unwrap(),
        leaf
    );
    assert_eq!(inclusion.verify(&foreign_of(&cluster)), Err(InvalidProof));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_survivor_serves_its_certified_cut_after_two_keepers_are_lost() {
    let mut cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let anchor = anchor_of(&cluster);
    let stream = stream_with(&cluster, &journal, 1, 3).await;
    certified(&journal, stream, 3, 3).await;
    assert_eq!(cluster.uncertified_tail(stream, 2).await.unwrap(), Lsn(5));
    let keepers = cluster.keepers();
    cluster.lose(&keepers[1..]).await.unwrap();

    let survivors = journal.survivors(stream).await.unwrap();
    assert_eq!(survivors.len(), 1);
    let survivor = &survivors[0];
    assert_eq!(survivor.keeper().keeper(), keepers[0]);
    let cut = survivor.cut();
    cut.verify(&anchor).unwrap();
    assert_eq!(cut.stream(), stream);
    assert_eq!(
        survivor.end(),
        Lsn(3),
        "the tail after it stayed uncertified"
    );

    // Salvage never reads past the cut, and its archive verifies offline.
    let page = journal
        .salvage_read(survivor, Lsn(1), 10)
        .await
        .unwrap();
    assert_eq!(page.head, Lsn(3));
    assert_eq!(
        page.records,
        (1..=3).map(|at| (Lsn(at), record(at))).collect::<Vec<_>>()
    );
    let archive = journal
        .salvage_archive(survivor)
        .await
        .unwrap();
    archive.verify(&anchor).unwrap();
    assert!(archive.cut().same_prefix(&cut));
    for (at, payload) in page.records {
        let leaf = archive.inclusion(at).unwrap().verify(&anchor).unwrap();
        assert_eq!(
            leaf.payload_sha256,
            <[u8; 32]>::from(Sha256::digest(payload))
        );
    }

    // A foreign anchor refuses all of it.
    let foreign = foreign_of(&cluster);
    assert_eq!(cut.verify(&foreign), Err(InvalidProof));
    assert_eq!(archive.verify(&foreign), Err(InvalidProof));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_certified_head_is_refused() {
    let mut cluster = cluster(Options::new([APP])).await;
    let journal = journal(&cluster, APP);
    let stream = stream_with(&cluster, &journal, 1, 3).await;
    certified(&journal, stream, 3, 3).await;
    let keepers = cluster.keepers();
    cluster.lose(&keepers[1..]).await.unwrap();
    let survivor = journal.survivors(stream).await.unwrap().remove(0);
    cluster
        .forge_certified_head(keepers[0], stream)
        .await
        .unwrap();

    assert_eq!(journal.survivors(stream).await.unwrap(), vec![]);
    let archive = journal.salvage_archive(&survivor).await.unwrap();
    archive.verify(journal.anchor()).unwrap();
    assert!(archive.cut().same_prefix(&survivor.cut()));
    let page = journal.salvage_read(&survivor, Lsn(1), 10).await.unwrap();
    assert_eq!(page.head, survivor.end());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_binding_connects_over_tls_and_refuses_a_root_that_is_not_its_genesis() {
    let cluster = Cluster::start(Options::new([APP])).await.unwrap();
    cluster.credentials(APP).unwrap();
    let root_genesis = testing::genesis(&cluster, 1);
    let binding = JournalBinding {
        url: cluster.url(),
        anchor: anchor_of(&cluster),
        root: root_genesis.stream_id(),
        root_genesis,
        stream_quota_bytes: std::num::NonZeroU64::new(1 << 20),
        tls_dir: cluster.credentials_dir(APP),
    };
    let connected = StreamJournal::connect(&binding, Duration::from_secs(5)).unwrap();
    assert_eq!(connected.anchor(), &binding.anchor);
    assert_eq!(connected.stream_quota_bytes(), 1 << 20);
    let stream = connected.create(testing::genesis(&cluster, 2)).await.unwrap();
    assert_eq!(connected.seal(stream, E1).await, Ok(Lsn(0)));
    assert_eq!(
        connected.append(stream, E1, Lsn(1), vec![record(1)]).await,
        Ok(Lsn(1))
    );
    let cut = connected.cut(stream, Lsn(1)).await.unwrap();
    cut.verify(&binding.anchor).unwrap();

    let other = JournalBinding {
        root: testing::genesis(&cluster, 3).stream_id(),
        ..binding
    };
    let refused = StreamJournal::connect(&other, Duration::from_secs(5));
    assert_eq!(
        refused.err().map(|error| error.kind()),
        Some(io::ErrorKind::InvalidData)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_installed_journal_connects_with_a_named_keeper_down() {
    let mut cluster = Cluster::start(Options::new([APP])).await.unwrap();
    cluster.credentials(APP).unwrap();
    let root_genesis = testing::genesis(&cluster, 1);
    let binding = JournalBinding {
        url: cluster.url(),
        anchor: anchor_of(&cluster),
        root: root_genesis.stream_id(),
        root_genesis,
        stream_quota_bytes: None,
        tls_dir: cluster.credentials_dir(APP),
    };
    let deadline = Duration::from_secs(5);
    let writer = StreamJournal::connect(&binding, deadline).unwrap();
    let stream = stream_with(&cluster, &writer, 2, 1).await;
    let keepers = cluster.keepers();
    cluster.stop(keepers[0]).await.unwrap();

    let reopened = StreamJournal::connect(&binding, deadline).unwrap();
    assert_eq!(reopened.head(stream).await, Ok(Lsn(1)));
    let epoch = Epoch(2);
    assert_eq!(reopened.seal(stream, epoch).await, Ok(Lsn(1)));
    assert_eq!(reopened.append(stream, epoch, Lsn(2), vec![record(2)]).await, Ok(Lsn(2)));
    reopened.cut(stream, Lsn(2)).await.unwrap().verify(&binding.anchor).unwrap();

    cluster.stop(keepers[1]).await.unwrap();
    assert_eq!(reopened.head(stream).await, Err(JournalError::Unavailable));
}
