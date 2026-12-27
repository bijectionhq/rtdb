//! All integers are little-endian. Zero denotes the absence of a page link.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind::InvalidData, Write},
};

use sha2::{Digest, Sha256};

use crate::{Page, PageDevice, PAGE_SIZE};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod format_step;

const MAGIC: [u8; 8] = *b"BIJSHD01";
const FREE_MAGIC: [u8; 8] = *b"BIJFRE01";
pub(crate) const HEADER_SIZE: usize = 8 + 4 * 8;
const DIGEST_SIZE: usize = 32;
pub(crate) const ENTRIES_PER_PAGE: usize = (PAGE_SIZE - HEADER_SIZE - DIGEST_SIZE) / 16;

fn word(bytes: &mut &[u8]) -> io::Result<u64> {
    let (value, rest) = bytes.split_first_chunk::<8>().ok_or(InvalidData)?;
    *bytes = rest;
    Ok(u64::from_le_bytes(*value))
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Superblock {
    pub tx_id: u64,
    pub root_page_id: u64,
    pub free_list_page_id: u64,
    pub page_count: u64,
}

impl Superblock {
    pub const EMPTY: Self = Self {
        tx_id: 0,
        root_page_id: 0,
        free_list_page_id: 0,
        page_count: 2,
    };

    pub fn contains(&self, id: u64) -> bool {
        format_step::holds(id, self.page_count)
    }

    pub fn encode(self) -> io::Result<Box<Page>> {
        let mut page = Box::<Page>::default();
        let (header, mut tail) = page
            .0
            .split_first_chunk_mut::<HEADER_SIZE>()
            .ok_or(InvalidData)?;
        let mut out = header.as_mut_slice();
        out.write_all(&MAGIC)?;
        for value in [
            self.tx_id,
            self.root_page_id,
            self.free_list_page_id,
            self.page_count,
        ] {
            out.write_all(&value.to_le_bytes())?;
        }
        let meta_sha256: [u8; DIGEST_SIZE] = Sha256::digest(header).into();
        tail.write_all(&meta_sha256)?;
        Ok(page)
    }

    pub fn decode(slot: u64, page: &Page) -> Option<Self> {
        let (header, tail) = page.0.split_first_chunk::<HEADER_SIZE>()?;
        let (meta_sha256, padding) = tail.split_first_chunk::<DIGEST_SIZE>()?;
        let computed: [u8; DIGEST_SIZE] = Sha256::digest(header).into();
        if *meta_sha256 != computed || !format_step::is_blank(padding) {
            return None;
        }
        let (magic, bytes) = header.split_first_chunk::<8>()?;
        let meta = Self::fields(bytes).ok()?;
        (format_step::is_in_slot(*magic == MAGIC, meta.tx_id, slot) && meta.names_state())
            .then_some(meta)
    }

    fn fields(mut bytes: &[u8]) -> io::Result<Self> {
        Ok(Self {
            tx_id: word(&mut bytes)?,
            root_page_id: word(&mut bytes)?,
            free_list_page_id: word(&mut bytes)?,
            page_count: word(&mut bytes)?,
        })
    }

    fn names_state(&self) -> bool {
        format_step::names_state(
            self.tx_id,
            *self == Self::EMPTY,
            self.root_page_id,
            self.free_list_page_id,
            self.page_count,
        )
    }
}

/// The list's own pages are live until the next commit replaces the chain.
#[derive(Default)]
pub(crate) struct FreeList {
    pub nodes: BTreeSet<u64>,
    pub pending_free: BTreeMap<u64, u64>,
}

impl FreeList {
    pub fn available_to_reader(&self, id: u64) -> bool {
        format_step::is_available(self.nodes.contains(&id), self.pending_free.contains_key(&id))
    }

    pub fn load(device: &impl PageDevice, meta: Superblock) -> io::Result<Self> {
        let mut list = Self::default();
        let mut id = meta.free_list_page_id;
        while id != 0 {
            list.require_listable(meta, id)?;
            list.nodes.insert(id);
            let page = device.read_page(id)?;
            let mut bytes = node_fields(&page, meta, id)?;
            id = word(&mut bytes)?;
            list.take_entries(meta, bytes)?;
        }
        Ok(list)
    }

    /// The list lies on a page, or names it, only where the page is of the file, no root and not met before.
    fn require_listable(&self, meta: Superblock, id: u64) -> io::Result<()> {
        let unmet = self.available_to_reader(id);
        if !format_step::is_listable(id, meta.page_count, meta.root_page_id, unmet) {
            return Err(InvalidData.into());
        }
        Ok(())
    }

    /// Takes the retired pages that a node names. `bytes` begin with their number.
    fn take_entries(&mut self, meta: Superblock, mut bytes: &[u8]) -> io::Result<()> {
        let count = word(&mut bytes)?;
        if !format_step::has_room(count, ENTRIES_PER_PAGE) {
            return Err(InvalidData.into());
        }
        for _ in 0..count {
            let retired = word(&mut bytes)?;
            let tx = word(&mut bytes)?;
            self.require_listable(meta, retired)?;
            if !format_step::is_past(tx, meta.tx_id) {
                return Err(InvalidData.into());
            }
            self.pending_free.insert(retired, tx);
        }
        Ok(())
    }

    pub fn encode_node(
        tx_id: u64,
        id: u64,
        next: u64,
        entries: &mut impl ExactSizeIterator<Item = (u64, u64)>,
    ) -> io::Result<Box<Page>> {
        let mut page = Box::<Page>::default();
        let (body, digest) = page
            .0
            .split_last_chunk_mut::<DIGEST_SIZE>()
            .ok_or(InvalidData)?;
        let mut out = &mut *body;
        let count = format_step::taken(entries.len(), ENTRIES_PER_PAGE);
        out.write_all(&FREE_MAGIC)?;
        for value in [tx_id, id, next, count as u64] {
            out.write_all(&value.to_le_bytes())?;
        }
        for (page_id, freed_in) in entries.take(count) {
            out.write_all(&page_id.to_le_bytes())?;
            out.write_all(&freed_in.to_le_bytes())?;
        }
        *digest = Sha256::digest(body).into();
        Ok(page)
    }
}

/// The fields of the free-list node at `id` behind its checked head: the link to the next node, then the entries.
fn node_fields(page: &Page, meta: Superblock, id: u64) -> io::Result<&[u8]> {
    let (body, digest) = page
        .0
        .split_last_chunk::<DIGEST_SIZE>()
        .ok_or(InvalidData)?;
    let computed: [u8; DIGEST_SIZE] = Sha256::digest(body).into();
    let (magic, mut bytes) = body.split_first_chunk::<8>().ok_or(InvalidData)?;
    let (tx_id, written) = (word(&mut bytes)?, word(&mut bytes)?);
    let whole = computed == *digest;
    if !format_step::is_node(whole, *magic == FREE_MAGIC, tx_id, meta.tx_id, written, id) {
        return Err(InvalidData.into());
    }
    Ok(bytes)
}
