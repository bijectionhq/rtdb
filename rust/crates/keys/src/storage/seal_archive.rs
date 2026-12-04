//! Immutable segment packs under the database's evidence prefix.

use std::ops::Range;

use bytes::Bytes;
use rtdb_store::ObjectRead;
use rtdb_types::{Result, seal_pack, store::{Error, ObjectKey}, writer_seal::WriterSeal};
use uuid::Uuid;

use super::{ObjectStore, receipt_seals};

pub struct Archive<'a> {
    store: &'a dyn ObjectStore,
    domain: &'a str,
    database: Uuid,
}

#[derive(Clone, Copy)]
pub struct SegmentRange {
    pub first: u64,
    pub last: u64,
    pub segment: u128,
}

impl SegmentRange {
    fn name(self) -> String {
        format!("{:016x}-{:016x}-{:032x}", self.last, self.first, self.segment)
    }

    fn parse(name: &str) -> Option<Self> {
        let (last, rest) = name.split_once('-')?;
        let (first, segment) = rest.split_once('-')?;
        let range = Self {
            last: u64::from_str_radix(last, 16).ok()?,
            first: u64::from_str_radix(first, 16).ok()?,
            segment: u128::from_str_radix(segment, 16).ok()?,
        };
        (range.name() == name && range.first > 0 && range.first <= range.last).then_some(range)
    }
}

impl<'a> Archive<'a> {
    pub fn new(store: &'a dyn ObjectStore, domain: &'a str, database: Uuid) -> Self {
        Self { store, domain, database }
    }

    pub async fn floor(&self) -> Result<u64> {
        Ok(super::root_registry::read_registry(self.store, self.database).await?.map_or(0, |root| root.archive_floor))
    }

    fn prefix(&self) -> String {
        format!("{}/packs/", receipt_seals::prefix(self.domain, self.database))
    }

    fn key(&self, range: SegmentRange) -> Result<ObjectKey> {
        Ok(ObjectKey::new(format!("{}{}", self.prefix(), range.name()))?)
    }

    pub async fn contains(&self, range: SegmentRange) -> Result<bool> {
        match self.store.head_fresh(&self.key(range)?).await {
            Ok(_) => Ok(true),
            Err(Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    pub async fn keep(&self, sealing: &dyn ObjectStore, range: SegmentRange, bytes: Bytes) -> Result<()> {
        let key = self.key(range)?;
        let name = crate::UnitName::new(key)?;
        sealing.put_unit(&name, rtdb_columnar::page_layout::ObjectForm::Opaque, bytes).await?;
        Ok(())
    }

    async fn ranges(&self) -> Result<Vec<(SegmentRange, ObjectKey)>> {
        let prefix = self.prefix();
        let mut ranges: Vec<_> = self.store.list(Some(&ObjectKey::new(prefix.trim_end_matches('/'))?)).await?
            .into_iter().map(|object| {
                let range = object.key.as_str().strip_prefix(&prefix).and_then(SegmentRange::parse)
                    .ok_or_else(seal_pack::malformed)?;
                Ok((range, object.key))
            }).collect::<Result<_>>()?;
        ranges.sort_unstable_by_key(|(range, _)| range.first);
        Ok(ranges)
    }

    pub async fn retired(&self, floor: u64) -> Result<Vec<ObjectKey>> {
        if floor == 0 { return Ok(Vec::new()); }
        let ranges = self.ranges().await?;
        let birth = self.first_birth(&ranges).await?.map(|(_, key, _)| key);
        Ok(ranges.iter().filter(|(range, key)| range.last < floor && birth != Some(key))
            .map(|(_, key)| key.clone()).collect())
    }

    pub async fn birth_key(&self) -> Result<Option<ObjectKey>> {
        Ok(self.first_birth(&self.ranges().await?).await?.map(|(_, key, _)| key.clone()))
    }

    /// The immutable first child frame, with the original singleton batch seal.
    pub async fn birth(&self) -> Result<Option<(Bytes, WriterSeal)>> {
        let ranges = self.ranges().await?;
        let Some((range, key, bytes)) = self.first_birth(&ranges).await? else { return Ok(None) };
        let Some((digest, mut seals)) = self.page(range, key, range.first, 1, true).await? else { return Ok(None) };
        let seal = seals.pop().ok_or_else(seal_pack::malformed)?;
        let frame = self.read(key, bytes).await?;
        seal_pack::check_birth(range.first, seal.seal.as_ref().ok_or_else(seal_pack::malformed)?, &digest, &frame)?;
        Ok(Some((frame, seal)))
    }

    async fn first_birth<'r>(&self, ranges: &'r [(SegmentRange, ObjectKey)]) -> Result<Option<(SegmentRange, &'r ObjectKey, Range<u64>)>> {
        for (range, key) in ranges {
            let header = match self.read(key, 0..seal_pack::HEADER_BYTES).await {
                Err(error) if error.code == "rtdb.storage/missing-object" => continue,
                result => seal_pack::Header::decode(&result?)?,
            };
            if (header.first, header.last) != (range.first, range.last) { return Err(seal_pack::malformed()); }
            return Ok(header.birth()?.map(|bytes| (*range, key, bytes)));
        }
        Ok(None)
    }

    pub async fn cut(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        let ranges = self.ranges().await?;
        let Some((range, key)) = ranges.iter().find(|(range, _)| (range.first..=range.last).contains(&position)) else {
            return Ok(None);
        };
        let Some((digest, mut seals)) = self.page(*range, key, position, 1, true).await? else { return Ok(None); };
        Ok(Some((digest, seals.pop().ok_or_else(seal_pack::malformed)?)))
    }

    /// The contiguous archive prefix above `after`. A missing pack leaves the caller at the last signed batch.
    pub async fn seals_after(&self, mut after: u64, through: u64, max: usize) -> Result<Vec<WriterSeal>> {
        if after >= through || max == 0 { return Ok(Vec::new()); }
        let mut result = Vec::new();
        for (range, key) in self.ranges().await? {
            if range.last <= after { continue; }
            if range.first > after.saturating_add(1) || after >= through || result.len() >= max { break; }
            let Some((_, seals)) = self.page(range, &key, after + 1, max - result.len(), false).await? else { break; };
            for seal in seals {
                let batch = seal.seal.as_ref().ok_or_else(seal_pack::malformed)?;
                if batch.last.0 > through { return Ok(result); }
                after = batch.last.0;
                result.push(seal);
            }
        }
        Ok(result)
    }

    async fn page(&self, range: SegmentRange, key: &ObjectKey, at: u64, max: usize, with_digest: bool) -> Result<Option<([u8; 32], Vec<WriterSeal>)>> {
        match self.read_page(range, key, at, max, with_digest).await {
            Err(error) if error.code == "rtdb.storage/missing-object" => Ok(None),
            result => result.map(Some),
        }
    }

    async fn read_page(&self, range: SegmentRange, key: &ObjectKey, at: u64, max: usize, with_digest: bool) -> Result<([u8; 32], Vec<WriterSeal>)> {
        let header = seal_pack::Header::decode(&self.read(key, 0..seal_pack::HEADER_BYTES).await?)?;
        if (header.first, header.last) != (range.first, range.last) { return Err(seal_pack::malformed()); }
        let base = self.read(key, header.genesis().start..header.index().end).await?;
        let genesis_len = (header.genesis().end - header.genesis().start) as usize;
        let (genesis, index) = base.split_at_checked(genesis_len).ok_or_else(seal_pack::malformed)?;
        let seals = self.read(key, header.seals_at(index, at, max)?).await?;
        let seals = seal_pack::evidence(&header, genesis, &seals, self.database, range.segment, at, max)?;
        let digest = if with_digest {
            self.read(key, header.frame(at)?).await?.as_ref().try_into().map_err(|_| seal_pack::malformed())?
        } else {
            [0; 32]
        };
        Ok((digest, seals))
    }

    async fn read(&self, key: &ObjectKey, range: Range<u64>) -> Result<Bytes> {
        Ok(self.store.read_object(key, ObjectRead::Range(range)).await?)
    }
}
