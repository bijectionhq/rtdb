//! Only the unflushed prefix lives here. Rotating the checkpoint also rotates
//! the journal, so recovery never replays keys already moved into tables.

use std::{collections::BTreeSet, fs::File, io::Write, os::unix::fs::FileExt};

use anyhow::{ensure, Context, Result};
use rtdb_shadow_pager::{FilePageDevice, Page, ShadowPager};
use crate::sha256_bytes;
use rtdb_uring_shell::{
    CompletionWalDriver, FixedBufferSlab, PosixRingBackend, WalEvent, PAGE_SIZE,
};
use crate::checkpoint::sync_directory;

use crate::{checkpoint::Directory, decode, Durability, Record, Rows, GROUP_SIZE};

type Wal = CompletionWalDriver<PosixRingBackend>;
type Pager = ShadowPager<FilePageDevice>;

pub(crate) enum Journal {
    Wal(Wal),
    Shadow {
        pager: Box<Pager>,
        children: BTreeSet<u64>,
    },
}

impl Journal {
    /// Shadow mount reads just the superblocks. The first operation loads the
    /// active tree. WAL recovery finishes before the writer can be used.
    pub fn open(
        dir: &Directory,
        mode: Durability,
        through: u64,
        create: bool,
    ) -> Result<(Self, Option<Rows>)> {
        let path = dir.journal(through, mode);
        let file = crate::checkpoint::open_private(
            &path,
            File::options().read(true).write(true).create_new(create),
        )?;
        let result = match mode {
            Durability::Wal => {
                let slab = FixedBufferSlab::new(GROUP_SIZE as u32, PAGE_SIZE)?;
                let backend = PosixRingBackend::new(slab, GROUP_SIZE, vec![file.try_clone()?])?;
                let mut wal = Wal::new(backend, 0)?;
                let rows = recover_wal(&mut wal, &file, through)?;
                (Self::Wal(wal), Some(rows))
            },
            Durability::Shadow => {
                let device = FilePageDevice::open(path)?;
                let pager = if create {
                    Pager::create(device)?
                } else {
                    Pager::open_recover(device)?
                };
                (
                    Self::Shadow {
                        pager: Box::new(pager),
                        children: BTreeSet::new(),
                    },
                    None,
                )
            },
        };
        file.sync_all()?;
        if create {
            sync_directory(&dir.root)?;
        }
        Ok(result)
    }

    pub fn load_shadow(&mut self) -> Result<Rows> {
        let Self::Shadow { pager, children } = self else {
            anyhow::bail!("missing WAL recovery");
        };
        let snapshot = pager.snapshot()?;
        let mut id = snapshot.root_page_id();
        if id == 0 {
            return Ok(Rows::new());
        }
        let mut bytes = Vec::new();
        loop {
            let page = snapshot.read_page(id)?;
            let (body, stored) = page.0.split_last_chunk::<32>().context("short page")?;
            ensure!(&sha256_bytes(body) == stored, "damaged shadow page");
            let (next, rest) = body.split_first_chunk::<8>().context("missing page link")?;
            let (len, data) = rest
                .split_first_chunk::<4>()
                .context("missing page length")?;
            let len = u32::from_le_bytes(*len) as usize;
            bytes.extend_from_slice(data.get(..len).context("invalid page length")?);
            id = u64::from_le_bytes(*next);
            if id == 0 {
                break;
            }
            ensure!(
                id != snapshot.root_page_id() && children.insert(id),
                "cyclic shadow pages"
            );
        }
        decode(&bytes)
    }

    pub fn stage(&mut self, records: &[Record]) -> Result<()> {
        if let Self::Wal(wal) = self {
            let frames = records
                .iter()
                .map(postcard::to_stdvec)
                .collect::<Result<Vec<_>, _>>()?;
            let payloads = frames.iter().map(Vec::as_slice).collect::<Vec<_>>();
            wal.append(&payloads)?;
        }
        Ok(())
    }

    pub fn sync(&mut self, rows: &Rows) -> Result<()> {
        match self {
            Self::Wal(wal) => {
                let mut durable = false;
                while !wal.is_ready() {
                    wal.poll(1, |event| {
                        durable |= matches!(event, WalEvent::Durable { .. })
                    })?;
                }
                ensure!(durable, "missing WAL barrier");
            },
            Self::Shadow { pager, children } => {
                let bytes = postcard::to_stdvec(rows)?;
                let mut tx = pager.begin_write()?;
                for id in std::mem::take(children) {
                    tx.free_page(id)?;
                }
                // Build backwards so every link names an already allocated child.
                let mut chunks = bytes.chunks(PAGE_SIZE - 32 - 8 - 4);
                let first = chunks.next().context("missing shadow root")?;
                let mut next = 0;
                for data in chunks.rev() {
                    next = tx.write_page(page(data, next)?)?;
                    children.insert(next);
                }
                tx.commit(page(first, next)?)?;
            },
        }
        Ok(())
    }
}

fn page(data: &[u8], next: u64) -> Result<Page> {
    let mut page = Page::default();
    let (body, digest) = page.0.split_last_chunk_mut::<32>().context("short page")?;
    let mut out = &mut *body;
    out.write_all(&next.to_le_bytes())?;
    out.write_all(&u32::try_from(data.len())?.to_le_bytes())?;
    out.write_all(data)?;
    *digest = sha256_bytes(body);
    Ok(page)
}

fn recover_wal(wal: &mut Wal, file: &File, mut sequence: u64) -> Result<Rows> {
    let mut rows = Rows::new();
    while !wal.is_ready() {
        let mut recovered = Vec::new();
        wal.poll(1, |event| {
            if let WalEvent::Recovered { payload, .. } = event {
                recovered.push(decode::<Record>(payload));
            }
        })?;
        for entry in recovered {
            let Record { key, row } = entry?;
            ensure!(
                sequence.checked_add(1) == Some(row.sequence),
                "out of order WAL"
            );
            sequence = row.sequence;
            rows.insert(key, row);
        }
    }

    // The driver treats corruption and short groups alike. Never silently
    // truncate a complete group on a checksum failure. BW01 records the group
    // page count in the third little-endian word of its first page.
    let valid = wal.valid_bytes();
    let tail = file
        .metadata()?
        .len()
        .checked_sub(valid)
        .context("short WAL")?;
    if tail >= PAGE_SIZE as u64 {
        let mut previous = [0; 32];
        if valid > 0 {
            file.read_exact_at(
                &mut previous,
                valid.checked_sub(32).context("short WAL prefix")?,
            )?;
        }
        let mut first = [0; PAGE_SIZE];
        file.read_exact_at(&mut first, valid)?;
        let (body, stored) = first.split_last_chunk::<32>().context("short WAL page")?;
        let count = u32::from_le_bytes(
            *body
                .get(8..)
                .and_then(|b| b.first_chunk::<4>())
                .context("short WAL header")?,
        );
        ensure!(
            body.starts_with(b"BW01")
                && count as usize <= GROUP_SIZE
                && sha256_bytes(&[previous.as_slice(), body].concat()) == *stored
                && u64::from(count) * PAGE_SIZE as u64 > tail,
            "damaged WAL group"
        );
    }
    if tail != 0 {
        file.set_len(valid)?;
    }
    Ok(rows)
}
