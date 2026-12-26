//! All integers are little-endian. Zero denotes the absence of a page link.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, ErrorKind::InvalidData, Write},
};

use sha2::{Digest, Sha256};

use crate::{Page, PageDevice, PAGE_SIZE};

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
        (2..self.page_count).contains(&id)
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
        if *meta_sha256 != computed || padding.iter().any(|&byte| byte != 0) {
            return None;
        }
        let (magic, mut bytes) = header.split_first_chunk::<8>()?;
        let meta = Self {
            tx_id: word(&mut bytes).ok()?,
            root_page_id: word(&mut bytes).ok()?,
            free_list_page_id: word(&mut bytes).ok()?,
            page_count: word(&mut bytes).ok()?,
        };
        if *magic != MAGIC || meta.tx_id % 2 != slot || meta.tx_id == u64::MAX {
            return None;
        }
        if meta.tx_id == 0 {
            return (meta == Self::EMPTY).then_some(meta);
        }
        (meta.contains(meta.root_page_id)
            && (meta.free_list_page_id == 0 || meta.contains(meta.free_list_page_id))
            && meta.root_page_id != meta.free_list_page_id)
            .then_some(meta)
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
        !self.nodes.contains(&id) && !self.pending_free.contains_key(&id)
    }

    pub fn load(device: &impl PageDevice, meta: Superblock) -> io::Result<Self> {
        let mut list = Self::default();
        let mut id = meta.free_list_page_id;
        while id != 0 {
            if !meta.contains(id) || id == meta.root_page_id || !list.available_to_reader(id) {
                return Err(InvalidData.into());
            }
            list.nodes.insert(id);
            let page = device.read_page(id)?;
            let (body, digest) = page
                .0
                .split_last_chunk::<DIGEST_SIZE>()
                .ok_or(InvalidData)?;
            let computed: [u8; DIGEST_SIZE] = Sha256::digest(body).into();
            let (magic, mut bytes) = body.split_first_chunk::<8>().ok_or(InvalidData)?;
            if computed != *digest
                || *magic != FREE_MAGIC
                || word(&mut bytes)? != meta.tx_id
                || word(&mut bytes)? != id
            {
                return Err(InvalidData.into());
            }
            id = word(&mut bytes)?;
            let count = word(&mut bytes)?;
            if count > ENTRIES_PER_PAGE as u64 {
                return Err(InvalidData.into());
            }
            for _ in 0..count {
                let retired = word(&mut bytes)?;
                let tx = word(&mut bytes)?;
                if !meta.contains(retired)
                    || retired == meta.root_page_id
                    || !list.available_to_reader(retired)
                    || !(1..=meta.tx_id).contains(&tx)
                {
                    return Err(InvalidData.into());
                }
                list.pending_free.insert(retired, tx);
            }
        }
        Ok(list)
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
        let count = entries.len().min(ENTRIES_PER_PAGE);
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
