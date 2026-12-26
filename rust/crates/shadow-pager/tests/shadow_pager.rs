#![forbid(unsafe_code)]

use std::{
    io,
    mem::{align_of, size_of},
    sync::Mutex,
};

use rtdb_shadow_pager::{
    MemoryPageDevice, Page, PageDevice, ShadowPager, SnapshotTxId, MAX_READERS, PAGE_SIZE,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Op {
    Empty,
    Read(u64),
    Write(u64),
    Sync,
}

struct RecordingDevice<'a> {
    memory: MemoryPageDevice,
    log: &'a Mutex<Vec<Op>>,
    fail_sync: bool,
}

impl PageDevice for RecordingDevice<'_> {
    fn is_empty(&self) -> io::Result<bool> {
        self.log.lock().unwrap().push(Op::Empty);
        self.memory.is_empty()
    }

    fn read_page(&self, id: u64) -> io::Result<Box<Page>> {
        self.log.lock().unwrap().push(Op::Read(id));
        self.memory.read_page(id)
    }

    fn write_page(&self, id: u64, page: &Page) -> io::Result<()> {
        self.log.lock().unwrap().push(Op::Write(id));
        self.memory.write_page(id, page)
    }

    fn sync(&self) -> io::Result<()> {
        self.log.lock().unwrap().push(Op::Sync);
        if self.fail_sync {
            return Err(io::Error::other("simulated data barrier failure"));
        }
        self.memory.sync()
    }
}

fn directory(ids: &[u64]) -> Page {
    let mut root = Page::default();
    for (out, id) in root.0.chunks_exact_mut(8).zip(ids) {
        out.copy_from_slice(&id.to_le_bytes());
    }
    root
}

#[test]
fn torn_superblock_51_recovers_all_fifty_pages_in_two_reads() -> io::Result<()> {
    assert_eq!(size_of::<Page>(), 4096);
    assert_eq!(align_of::<Page>(), 4096);
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let mut children = Vec::new();
    for version in 1..=50_u8 {
        let mut tx = pager.begin_write()?;
        children.push(tx.write_page(Page([version; PAGE_SIZE]))?);
        assert_eq!(
            tx.commit(directory(&children))?,
            SnapshotTxId(u64::from(version))
        );
    }
    let memory = pager.into_device();
    let meta_a = memory.read_page(0)?;
    let meta_b = memory.read_page(1)?;
    assert_eq!(&meta_a.0[..8], b"BIJSHD01");
    assert_eq!(&meta_a.0[8..16], &50_u64.to_le_bytes());
    assert_eq!(&meta_b.0[8..16], &49_u64.to_le_bytes());

    let log = Mutex::new(Vec::new());
    memory.tear_next_superblock();
    let pager = ShadowPager::open_recover(RecordingDevice {
        memory,
        log: &log,
        fail_sync: false,
    })?;
    let mut tx = pager.begin_write()?;
    for &child in &children {
        tx.free_page(child)?;
    }
    let replacement = tx.write_page(Page([51; PAGE_SIZE]))?;
    log.lock().unwrap().clear();
    assert!(tx.commit(directory(&[replacement])).is_err());
    let ops = std::mem::take(&mut *log.lock().unwrap());
    let (data, publication) = ops.split_at(ops.len() - 3);
    assert!(data.contains(&Op::Write(replacement)));
    assert!(data
        .iter()
        .all(|op| matches!(op, Op::Write(id) if *id >= 2)));
    assert_eq!(publication, &[Op::Sync, Op::Write(1), Op::Sync]);
    assert!(pager.begin_write().is_err());
    assert_eq!(pager.snapshot()?.tx_id(), SnapshotTxId(50));

    let mut device = pager.into_device();
    device.memory.power_loss();
    assert_eq!(device.memory.read_page(0)?, meta_a);
    let torn = device.memory.read_page(1)?;
    assert_eq!(&torn.0[8..16], &51_u64.to_le_bytes());
    assert_eq!(&torn.0[40..72], &meta_b.0[40..72]);
    log.lock().unwrap().clear();
    let recovered = ShadowPager::open_recover(device)?;
    let view = recovered.snapshot()?;
    assert_eq!(view.tx_id(), SnapshotTxId(50));
    assert_eq!(*log.lock().unwrap(), [Op::Read(0), Op::Read(1)]);
    assert_eq!(*view.read_page(view.root_page_id())?, directory(&children));
    for (index, &id) in children.iter().enumerate() {
        assert_eq!(view.read_page(id)?.0, [(index + 1) as u8; PAGE_SIZE]);
    }
    drop(view);
    assert_eq!(
        recovered.begin_write()?.commit(directory(&children))?,
        SnapshotTxId(51)
    );
    Ok(())
}

#[test]
fn failed_first_barrier_never_writes_a_superblock() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    pager.begin_write()?.commit(Page([1; PAGE_SIZE]))?;
    let log = Mutex::new(Vec::new());
    let pager = ShadowPager::open_recover(RecordingDevice {
        memory: pager.into_device(),
        log: &log,
        fail_sync: true,
    })?;
    let tx = pager.begin_write()?;
    log.lock().unwrap().clear();
    assert!(tx.commit(Page([2; PAGE_SIZE])).is_err());
    assert_eq!(*log.lock().unwrap(), [Op::Write(3), Op::Write(4), Op::Sync]);
    let mut memory = pager.into_device().memory;
    memory.power_loss();
    let pager = ShadowPager::open_recover(memory)?;
    let view = pager.snapshot()?;
    assert_eq!(view.tx_id(), SnapshotTxId(1));
    assert_eq!(view.read_page(view.root_page_id())?.0, [1; PAGE_SIZE]);
    Ok(())
}

fn replace_child(
    pager: &ShadowPager<MemoryPageDevice>,
    previous: Option<u64>,
    version: u8,
) -> io::Result<u64> {
    let mut tx = pager.begin_write()?;
    if let Some(old) = previous {
        tx.free_page(old)?;
    }
    let child = tx.write_page(Page([version; PAGE_SIZE]))?;
    assert_eq!(
        tx.commit(directory(&[child]))?,
        SnapshotTxId(u64::from(version))
    );
    Ok(child)
}

#[test]
fn reader_at_ten_keeps_its_root_child_and_allocator_through_thirty() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let mut child = None;
    for version in 1..=10 {
        child = Some(replace_child(&pager, child, version)?);
    }
    let old = pager.snapshot()?;
    let root_ten = old.root_page_id();
    let child_ten = child.unwrap();
    for version in 11..=30 {
        let next = replace_child(&pager, child, version)?;
        let current = pager.snapshot()?;
        assert_eq!(current.read_page(next)?.0, [version; PAGE_SIZE]);
        assert!(current.read_page(child_ten).is_err());
        assert_eq!(old.tx_id(), SnapshotTxId(10));
        assert_eq!(*old.read_page(root_ten)?, directory(&[child_ten]));
        child = Some(next);
    }
    // First child access also needs the original free-list chain, twenty
    // commits after it was replaced.
    assert_eq!(old.read_page(child_ten)?.0, [10; PAGE_SIZE]);
    drop(old);
    let mut tx = pager.begin_write()?;
    let mut reused = Vec::new();
    for _ in 0..80 {
        reused.push(tx.write_page(Page::default())?);
    }
    assert!(reused.contains(&root_ten));
    assert!(reused.contains(&child_ten));
    tx.commit(directory(&reused))?;
    Ok(())
}

#[test]
fn reuse_waits_two_transactions_even_across_recovery() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let first = replace_child(&pager, None, 1)?;
    let second = replace_child(&pager, Some(first), 2)?;
    assert_ne!(second, first);
    let pager = ShadowPager::open_recover(pager.into_device())?;
    let third = replace_child(&pager, Some(second), 3)?;
    assert_ne!(third, first);
    let pager = ShadowPager::open_recover(pager.into_device())?;
    let fourth = replace_child(&pager, Some(third), 4)?;
    assert_eq!(fourth, first);
    Ok(())
}

#[test]
fn spilled_free_list_survives_remount_and_recycles_every_child_once() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let mut tx = pager.begin_write()?;
    let mut children = Vec::new();
    for _ in 0..300 {
        children.push(tx.write_page(Page::default())?);
    }
    tx.commit(directory(&children))?;
    let mut tx = pager.begin_write()?;
    for &id in &children {
        tx.free_page(id)?;
    }
    tx.commit(Page::default())?;
    let pager = ShadowPager::open_recover(pager.into_device())?;
    pager.begin_write()?.commit(Page::default())?;
    let mut tx = pager.begin_write()?;
    for &id in &children {
        assert_eq!(tx.write_page(Page([4; PAGE_SIZE]))?, id);
    }
    tx.commit(directory(&children))?;
    let view = pager.snapshot()?;
    for &id in &children {
        assert_eq!(view.read_page(id)?.0, [4; PAGE_SIZE]);
    }
    Ok(())
}

#[test]
fn aborted_writes_and_invalid_frees_leave_the_old_snapshot_intact() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let child = replace_child(&pager, None, 1)?;
    let mut tx = pager.begin_write()?;
    assert!(pager.begin_write().is_err());
    let view = std::thread::scope(|scope| scope.spawn(|| pager.snapshot()).join().unwrap())?;
    let staged = tx.write_page(Page::default())?;
    for invalid in [0, 1, view.root_page_id(), staged, u64::MAX] {
        assert!(tx.free_page(invalid).is_err());
    }
    tx.free_page(child)?;
    assert!(tx.free_page(child).is_err());
    drop(tx);
    assert_eq!(pager.snapshot()?.tx_id(), SnapshotTxId(1));
    assert_eq!(view.read_page(child)?.0, [1; PAGE_SIZE]);
    assert!(view.read_page(staged).is_err());
    Ok(())
}

#[test]
fn pins_are_bounded_and_released_by_drop() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    let mut readers = (0..MAX_READERS)
        .map(|_| pager.snapshot())
        .collect::<io::Result<Vec<_>>>()?;
    assert!(matches!(pager.snapshot(), Err(e) if e.kind() == io::ErrorKind::WouldBlock));
    readers.pop();
    pager.begin_write()?.commit(Page::default())?;
    assert_eq!(pager.snapshot()?.tx_id(), SnapshotTxId(1));
    assert!(readers.iter().all(|r| r.tx_id() == SnapshotTxId(0)));
    Ok(())
}

#[test]
fn damaged_allocator_fails_closed_and_two_bad_superblocks_do_not_reformat() -> io::Result<()> {
    let pager = ShadowPager::create(MemoryPageDevice::default())?;
    pager.begin_write()?.commit(Page::default())?;
    pager.begin_write()?.commit(Page::default())?;
    let memory = pager.into_device();
    let meta = memory.read_page(0)?;
    let list = u64::from_le_bytes(meta.0[24..32].try_into().unwrap());
    let mut broken = memory.read_page(list)?;
    broken.0[40] ^= 1;
    memory.write_page(list, &broken)?;
    memory.sync()?;
    let pager = ShadowPager::open_recover(memory)?;
    assert_eq!(pager.snapshot()?.tx_id(), SnapshotTxId(2));
    assert!(matches!(pager.begin_write(), Err(e) if e.kind() == io::ErrorKind::InvalidData));
    let memory = pager.into_device();
    for slot in [0, 1] {
        let mut page = memory.read_page(slot)?;
        page.0[40] ^= 1;
        memory.write_page(slot, &page)?;
    }
    memory.sync()?;
    assert!(
        matches!(ShadowPager::open_recover(memory), Err(e) if e.kind() == io::ErrorKind::InvalidData)
    );
    Ok(())
}
