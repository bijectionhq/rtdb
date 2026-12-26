#![forbid(unsafe_code)]

use rtdb_uring_shell::{
    sim_backend::{TornSector, SECTOR_SIZE},
    wal_driver::MAX_PAYLOAD,
    CompletionBackend, CompletionEntry, CompletionWalDriver, Faults, FixedBufferSlab, IoErr,
    SimIoRingBackend, SlabError, SqeOp, SubmissionEntry, WalError, WalEvent, PAGE_SIZE,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
const PAGE: u64 = PAGE_SIZE as u64;

fn sim(depth: usize) -> TestResult<SimIoRingBackend> {
    Ok(SimIoRingBackend::new(
        FixedBufferSlab::new(4, PAGE_SIZE)?,
        depth,
        1,
        16 * PAGE_SIZE,
        42,
    )?)
}

fn recover<B: CompletionBackend + AsMut<FixedBufferSlab>>(
    wal: &mut CompletionWalDriver<B>,
    discarded: bool,
) -> Result<Vec<Vec<u8>>, WalError> {
    let mut records = Vec::new();
    let mut ended = false;
    for _ in 0..4096 {
        wal.poll(1, |event| match event {
            WalEvent::Recovered { offset, payload } => {
                assert!(!ended);
                assert_eq!(offset, records.len() as u64 * PAGE);
                records.push(payload.to_vec());
            },
            WalEvent::RecoveryComplete {
                valid_bytes,
                discarded_tail,
            } => {
                assert!(!ended);
                assert_eq!(valid_bytes, records.len() as u64 * PAGE);
                assert_eq!(discarded_tail, discarded);
                ended = true;
            },
            WalEvent::Durable { .. } => panic!("recovery acknowledged an append"),
        })?;
        if wal.is_ready() {
            break;
        }
    }
    assert!(ended && wal.is_ready());
    Ok(records)
}

fn commit<B: CompletionBackend + AsMut<FixedBufferSlab>>(
    wal: &mut CompletionWalDriver<B>,
    records: &[&[u8]],
) -> Result<(), WalError> {
    let start = wal.valid_bytes();
    let end = start + records.len() as u64 * PAGE;
    wal.append(records)?;
    let mut callbacks = 0;
    for _ in 0..4096 {
        wal.poll(1, |event| {
            assert_eq!(event, WalEvent::Durable { start, end });
            callbacks += 1;
        })?;
        if wal.is_ready() {
            break;
        }
        assert_eq!(callbacks, 0);
        assert_eq!(wal.valid_bytes(), start);
    }
    assert_eq!(callbacks, 1);
    assert_eq!(wal.valid_bytes(), end);
    assert!(wal.is_ready());
    Ok(())
}

#[test]
fn aligned_slots_exhaust_and_reject_expired_and_foreign_leases() -> TestResult {
    let mut slab = FixedBufferSlab::new(2, PAGE_SIZE + 1)?;
    let a = slab.acquire()?;
    let b = slab.acquire()?;
    assert_ne!(a.id(), b.id());
    let addr = slab.get(a)?.as_ptr().addr();
    assert_eq!(addr % PAGE_SIZE, 0);
    assert_eq!(slab.get(b)?.as_ptr().addr() % PAGE_SIZE, 0);
    assert_eq!(slab.get(b)?.len(), PAGE_SIZE + 1);
    assert_eq!(slab.acquire(), Err(SlabError::Exhausted));
    let mut other = FixedBufferSlab::new(1, PAGE_SIZE)?;
    let foreign = other.acquire()?;
    assert_eq!(slab.release(foreign), Err(SlabError::Stale));
    slab.release(a)?;
    assert_eq!(slab.release(a), Err(SlabError::Stale));
    let renewed = slab.acquire()?;
    assert_eq!(a.id(), renewed.id());
    assert_eq!(addr, slab.get(renewed)?.as_ptr().addr());
    assert_eq!(slab.get(a), Err(SlabError::Stale));
    assert_eq!(slab.get_mut(a), Err(SlabError::Stale));
    assert_eq!(slab.release(a), Err(SlabError::Stale));
    slab.release(renewed)?;
    slab.release(b)?;
    assert_eq!(slab.available(), 2);
    assert!(matches!(
        FixedBufferSlab::new(1, usize::MAX),
        Err(SlabError::Capacity)
    ));
    Ok(())
}

#[test]
fn accepted_prefix_holds_the_buffer_until_its_own_cqe() -> TestResult {
    let mut backend = sim(2)?;
    backend.faults.reverse_completions = true;
    let lease = backend.as_mut().acquire()?;
    let write = SqeOp::WriteAt {
        fd_slot: 0,
        offset: 0,
        buf: lease.at(0),
        len: 8,
    };
    let entries = [
        SubmissionEntry {
            user_data: 1,
            op: write,
        },
        SubmissionEntry {
            user_data: 2,
            op: write,
        },
        SubmissionEntry {
            user_data: 3,
            op: SqeOp::Nop,
        },
    ];
    assert_eq!(backend.submit_batch(&entries), 2);
    assert_eq!(backend.submit_batch(&entries[2..]), 0);
    assert_eq!(backend.as_mut().get(lease), Err(SlabError::InFlight));
    let mut out = Vec::with_capacity(1);
    assert_eq!(backend.poll_completions(&mut out, 2), 1);
    assert_eq!(
        out[0],
        CompletionEntry {
            user_data: 2,
            result: Err(IoErr::Buffer(SlabError::InFlight))
        }
    );
    assert_eq!(backend.as_mut().release(lease), Err(SlabError::InFlight));
    assert_eq!(backend.poll_completions(&mut out, 1), 0);
    out.clear();
    assert_eq!(backend.poll_completions(&mut out, 0), 1);
    assert_eq!(
        out[0],
        CompletionEntry {
            user_data: 1,
            result: Ok(8)
        }
    );
    backend.as_mut().release(lease)?;
    assert_eq!(backend.submit_batch(&entries[..1]), 1);
    out.clear();
    assert_eq!(backend.poll_completions(&mut out, 1), 1);
    assert_eq!(out[0].result, Err(IoErr::Buffer(SlabError::Stale)));
    Ok(())
}

#[test]
fn rejected_ranges_do_not_pin_the_lease_and_sync_is_per_file() -> TestResult {
    let slab = FixedBufferSlab::new(1, PAGE_SIZE)?;
    let mut device = SimIoRingBackend::new(slab, 4, 2, PAGE_SIZE, 17)?;
    let lease = device.as_mut().acquire()?;
    device.as_mut().get_mut(lease)?.fill(9);
    let write = |user_data, start| SubmissionEntry {
        user_data,
        op: SqeOp::WriteAt {
            fd_slot: 1,
            offset: 0,
            buf: lease.at(start),
            len: 2,
        },
    };
    let batch = [
        write(0, usize::MAX),
        write(1, PAGE_SIZE - 1),
        write(2, 0),
        SubmissionEntry {
            user_data: 3,
            op: SqeOp::Fsync { fd_slot: 0 },
        },
    ];
    assert_eq!(device.submit_batch(&batch), 4);
    let mut out = Vec::with_capacity(4);
    assert_eq!(device.poll_completions(&mut out, 4), 4);
    assert_eq!(out[0].result, Err(IoErr::Buffer(SlabError::Bounds)));
    assert_eq!(out[1].result, Err(IoErr::Buffer(SlabError::Bounds)));
    assert_eq!(out[2].result, Ok(2));
    assert_eq!(out[3].result, Ok(0));
    assert_eq!(device.volatile(1)?, &[9, 9]);
    device.power_loss(None)?;
    assert!(device.volatile(1)?.is_empty());
    Ok(())
}

#[test]
fn jitter_replays_the_same_nonblocking_poll_trace() -> TestResult {
    fn trace() -> TestResult<Vec<Vec<u64>>> {
        let mut backend = sim(8)?;
        backend.faults.max_jitter_ticks = 32;
        let batch: Vec<_> = (0..8)
            .map(|user_data| SubmissionEntry {
                user_data,
                op: SqeOp::Nop,
            })
            .collect();
        assert_eq!(backend.submit_batch(&batch), 8);
        let mut ticks = Vec::new();
        let mut out = Vec::with_capacity(8);
        for _ in 0..32 {
            backend.poll_completions(&mut out, 0);
            ticks.push(out.drain(..).map(|c| c.user_data).collect());
        }
        Ok(ticks)
    }
    let first = trace()?;
    assert_eq!(first, trace()?);
    assert!(first.iter().filter(|tick| !tick.is_empty()).count() > 1);
    let mut tags = first.concat();
    tags.sort_unstable();
    assert_eq!(tags, (0..8).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn short_transfers_reverse_delivery_and_backpressure_keep_record_order() -> TestResult {
    let mut backend = sim(2)?;
    backend.faults = Faults {
        max_write: Some(113),
        max_read: Some(37),
        reverse_completions: true,
        max_jitter_ticks: 9,
        eio_after: None,
    };
    let mut wal = CompletionWalDriver::new(backend, 0)?;
    assert_eq!(wal.append(&[b"early"]), Err(WalError::Busy));
    assert!(recover(&mut wal, false)?.is_empty());
    assert_eq!(wal.append(&[]), Err(WalError::BatchSize));
    assert_eq!(
        wal.append(&[&[0; MAX_PAYLOAD + 1]]),
        Err(WalError::RecordSize)
    );
    let full = [7; MAX_PAYLOAD];
    let records: &[&[u8]] = &[b"first", &full, b"", b"last"];
    commit(&mut wal, records)?;
    commit(&mut wal, &[b"more"])?;
    let mut backend = wal.into_backend()?;
    assert_eq!(backend.as_mut().available(), 4);
    backend.power_loss(None)?;
    let mut restarted = CompletionWalDriver::new(backend, 0)?;
    let mut expected: Vec<_> = records.iter().map(|r| r.to_vec()).collect();
    expected.push(b"more".to_vec());
    assert_eq!(recover(&mut restarted, false)?, expected);
    Ok(())
}

#[test]
fn torn_sector_before_barrier_recovers_only_the_previous_group() -> TestResult {
    let mut wal = CompletionWalDriver::new(sim(4)?, 0)?;
    recover(&mut wal, false)?;
    commit(&mut wal, &[b"a", b"b"])?;
    wal.append(&[b"c", b"d"])?;
    wal.poll(1, |_| panic!("commit before fsync"))?;
    assert_eq!(wal.backend().volatile(0)?.len(), 4 * PAGE_SIZE);
    assert_eq!(wal.backend().durable(0)?.len(), 2 * PAGE_SIZE);
    let mut backend = wal.into_backend()?;
    backend.power_loss(Some(TornSector {
        fd_slot: 0,
        sector: 2 * PAGE_SIZE / SECTOR_SIZE,
        prefix: 63,
    }))?;
    assert_eq!(backend.durable(0)?.len(), 2 * PAGE_SIZE + 63);
    let mut restarted = CompletionWalDriver::new(backend, 0)?;
    assert_eq!(
        recover(&mut restarted, true)?,
        vec![b"a".to_vec(), b"b".to_vec()]
    );
    assert_eq!(restarted.valid_bytes(), 2 * PAGE);
    commit(&mut restarted, &[b"replacement"])?;
    let mut reopened = CompletionWalDriver::new(restarted.into_backend()?, 0)?;
    assert_eq!(
        recover(&mut reopened, false)?,
        vec![b"a".to_vec(), b"b".to_vec(), b"replacement".to_vec()]
    );
    Ok(())
}

#[test]
fn damaged_full_page_discards_its_entire_batch() -> TestResult {
    let mut wal = CompletionWalDriver::new(sim(4)?, 0)?;
    recover(&mut wal, false)?;
    commit(&mut wal, &[b"good"])?;
    commit(&mut wal, &[b"valid first page", b"damaged second page"])?;
    let mut backend = wal.into_backend()?;
    let lease = backend.as_mut().acquire()?;
    backend.as_mut().get_mut(lease)?.fill(0xff);
    let op = SqeOp::WriteAt {
        fd_slot: 0,
        offset: 2 * PAGE + 12,
        buf: lease.at(0),
        len: 1,
    };
    assert_eq!(
        backend.submit_batch(&[SubmissionEntry { user_data: 9, op }]),
        1
    );
    // Persist the damaged sector with a full-length old page behind it.
    backend.power_loss(Some(TornSector {
        fd_slot: 0,
        sector: 2 * PAGE_SIZE / SECTOR_SIZE,
        prefix: 13,
    }))?;
    assert_eq!(backend.durable(0)?.len(), 3 * PAGE_SIZE);
    assert_eq!(backend.as_mut().get(lease), Err(SlabError::Stale));
    assert_eq!(backend.poll_completions(&mut Vec::with_capacity(1), 1), 0);
    let mut reopened = CompletionWalDriver::new(backend, 0)?;
    assert_eq!(recover(&mut reopened, true)?, vec![b"good".to_vec()]);
    Ok(())
}

#[test]
fn failed_write_or_fsync_never_acknowledges_or_moves_the_cursor() -> TestResult {
    for after in [0, 1, 2] {
        let mut wal = CompletionWalDriver::new(sim(2)?, 0)?;
        recover(&mut wal, false)?;
        commit(&mut wal, &[b"base"])?;
        wal.backend_mut().faults.eio_after = Some(after);
        assert_eq!(
            commit(&mut wal, &[b"a", b"b"]),
            Err(WalError::Io(IoErr::Eio))
        );
        assert_eq!(wal.valid_bytes(), PAGE);
        assert_eq!(wal.append(&[b"refused"]), Err(WalError::Failed));
        let mut backend = wal.into_backend()?;
        assert_eq!(backend.as_mut().available(), 4);
        backend.power_loss(None)?;
        let mut reopened = CompletionWalDriver::new(backend, 0)?;
        assert_eq!(recover(&mut reopened, false)?, vec![b"base".to_vec()]);
    }
    Ok(())
}

#[test]
fn read_error_is_not_eof_and_zero_write_cannot_spin() -> TestResult {
    let mut backend = sim(1)?;
    backend.faults.eio_after = Some(0);
    let mut wal = CompletionWalDriver::new(backend, 0)?;
    assert_eq!(
        wal.poll(1, |_| panic!("error treated as EOF")),
        Err(WalError::Io(IoErr::Eio))
    );
    let mut reopened = CompletionWalDriver::new(wal.into_backend()?, 0)?;
    recover(&mut reopened, false)?;
    reopened.backend_mut().faults.max_write = Some(0);
    assert_eq!(commit(&mut reopened, &[b"a"]), Err(WalError::WriteZero));
    Ok(())
}

#[cfg(unix)]
#[test]
fn posix_batch_sync_close_and_recover() -> TestResult {
    use rtdb_uring_shell::PosixRingBackend;

    let file = tempfile::NamedTempFile::new()?;
    let open = |slots| -> TestResult<CompletionWalDriver<PosixRingBackend>> {
        let slab = FixedBufferSlab::new(slots, PAGE_SIZE)?;
        Ok(CompletionWalDriver::new(
            PosixRingBackend::new(slab, 2, vec![file.reopen()?])?,
            0,
        )?)
    };
    let mut wal = open(4)?;
    assert!(recover(&mut wal, false)?.is_empty());
    commit(&mut wal, &[b"one", b"two", b"three"])?;
    commit(&mut wal, &[b"four"])?;
    drop(wal);
    assert_eq!(file.as_file().metadata()?.len(), 4 * PAGE);
    let mut reopened = open(4)?;
    let records = recover(&mut reopened, false)?;
    assert_eq!(
        records,
        ["one", "two", "three", "four"].map(|s| s.as_bytes().to_vec())
    );
    drop(reopened);
    assert_eq!(recover(&mut open(2)?, false), Err(WalError::BatchSize));
    file.as_file().set_len(2 * PAGE)?;
    assert!(recover(&mut open(4)?, true)?.is_empty());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn linux_fixed_layout_preserves_buffer_index_and_cookie() -> TestResult {
    use rtdb_uring_shell::os_backend::linux::{registration_iovecs, Cqe, FixedSqe};

    let mut slab = FixedBufferSlab::new(2, PAGE_SIZE)?;
    let regions: Vec<_> = registration_iovecs(&mut slab)?.collect();
    let _first = slab.acquire()?;
    let lease = slab.acquire()?;
    let entry = |offset| SubmissionEntry {
        user_data: u64::MAX,
        op: SqeOp::ReadAt {
            fd_slot: 7,
            offset,
            buf: lease.at(0),
            len: PAGE_SIZE,
        },
    };
    let sqe = FixedSqe::prepare(entry(PAGE), &mut slab)?;
    assert_eq!(sqe.buf_index, 1);
    assert_eq!(sqe.fd, 7);
    assert_eq!(sqe.addr, regions[1].iov_base as u64);
    assert_eq!(sqe.len, PAGE_SIZE as u32);
    assert_eq!(std::mem::offset_of!(FixedSqe, user_data), 32);
    assert_eq!(std::mem::offset_of!(FixedSqe, buf_index), 40);
    assert!(matches!(
        FixedSqe::prepare(entry(1), &mut slab),
        Err(IoErr::Invalid)
    ));
    let cqe = Cqe {
        user_data: sqe.user_data,
        res: -libc::EIO,
        flags: 0,
    };
    assert_eq!(
        CompletionEntry::from(cqe),
        CompletionEntry {
            user_data: u64::MAX,
            result: Err(IoErr::Eio)
        }
    );
    Ok(())
}
