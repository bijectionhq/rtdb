use std::time::Duration;

use bytes::Bytes;
use kernel_contract::next::MemoryJournal;

use super::*;

const WRITER: Identity = Identity::from_static("urn:logkeeper:client:writer");

#[test]
fn takeover_quiet_period_uses_the_exact_bound_without_overflow() {
    let params = Params {
        n: 3,
        quiet_ms: 20_000,
        quota_bytes: 4096,
        max_record_bytes: 64,
        max_batch_bytes: 256,
    };
    assert!(validate_takeover_quiet(params, 5_000).is_ok());
    assert_eq!(
        validate_takeover_quiet(params, 0).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        validate_takeover_quiet(params, 5_001).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        validate_takeover_quiet(params, u64::MAX)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[tokio::test]
async fn terminal_view_is_available_but_serving_fails_closed() {
    let memory = MemoryJournal::default();
    let writer = memory.handle(WRITER);
    let reader = memory.reader(Identity::from_static("urn:logkeeper:client:reader"));
    let stream = writer
        .create(Genesis::new(Bytes::from_static(b"terminal")))
        .await
        .unwrap();
    let epoch = Epoch(1);
    let view = seal_active(&writer, stream, epoch, Guard::None)
        .await
        .unwrap();
    assert_eq!(
        (view.head, view.epoch, view.tenure, view.mine),
        (Lsn(0), Some(epoch), Some(Tenure::Writer), true)
    );

    let record = Bytes::from_static(b"published");
    let size = writer
        .append(stream, epoch, Lsn(1), vec![record.clone()])
        .await
        .unwrap();
    writer.end(stream, epoch, size).await.unwrap();

    let successor = memory.handle(WRITER);
    assert_eq!(
        successor.seal(stream, Epoch(2), Guard::None).await,
        Ok(size)
    );
    for mode in [Mode::Acknowledged, Mode::Linearizable] {
        let terminal = reader.head(stream, mode).await.unwrap();
        assert!(terminal.ended);
        assert_eq!(terminal.head, size);
        assert_eq!(
            active_head(&reader, stream, mode).await,
            Err(JournalError::Ended { size })
        );
    }
    assert_eq!(
        seal_active(&successor, stream, Epoch(2), Guard::None).await,
        Err(JournalError::Ended { size })
    );

    let page = reader
        .read(stream, Lsn(1), 1, Duration::ZERO)
        .await
        .unwrap();
    assert!(page.ended);
    assert_eq!(page.records, vec![(Lsn(1), record)]);
}

#[tokio::test]
async fn another_session_with_the_same_identity_is_fenced() {
    let memory = MemoryJournal::default();
    let writer = memory.handle(WRITER);
    let competitor = memory.handle(WRITER);
    let stream = writer
        .create(Genesis::new(Bytes::from_static(b"session")))
        .await
        .unwrap();
    let epoch = Epoch(5);
    seal_active(&writer, stream, epoch, Guard::None)
        .await
        .unwrap();
    assert_eq!(
        seal_active(&competitor, stream, epoch, Guard::None).await,
        Err(JournalError::Fenced {
            current: epoch,
            tenure: Tenure::Writer
        })
    );
}
