use std::collections::{BTreeMap, BTreeSet};

use futures::{StreamExt, stream};
use sha2::{Digest, Sha256};

use super::{Bytes, Condition, FeedInterval, HeadFeed, PoolId, ROOTS_SHARD, RegisterError, corrupted, intersects, shard_ranges, state_key, take_num, valid_shard};

const SUMMARY_TAG: &[u8] = b"rtdb/headfeed-summary/v1\0";
const DIRTY_TAG: &[u8] = b"rtdb/headfeed-summary-dirty/v1\0";

pub fn summary_repair_prefix(pool: &PoolId) -> String {
    format!("headfeed-summary/{pool}/pending/")
}

fn summary_key(pool: &PoolId) -> String {
    format!("headfeed-summary/{pool}/current")
}

pub(super) fn valid_summary_cursor(key: &str) -> bool {
    key.strip_prefix('~').is_some_and(|digest| {
        digest.len() == 64 && digest.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

pub(super) struct Summary([u64; 256]);

impl Summary {
    fn bytes(&self) -> Bytes {
        let mut bytes = SUMMARY_TAG.to_vec();
        for through in self.0 { bytes.extend_from_slice(&through.to_be_bytes()); }
        bytes.into()
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = bytes.strip_prefix(SUMMARY_TAG)?;
        let mut roots = [0; 256];
        for root in &mut roots { *root = u64::from_be_bytes(take_num(&mut input)?); }
        input.is_empty().then_some(Self(roots))
    }

    pub(super) fn checkpoint(&self, interval: &FeedInterval) -> (String, u64) {
        let mut digest = Sha256::new();
        digest.update((interval.start.len() as u64).to_be_bytes());
        digest.update(&interval.start);
        if let Some(end) = &interval.end {
            digest.update([1]);
            digest.update(end);
        } else {
            digest.update([0]);
        }
        let ranges = shard_ranges(std::slice::from_ref(interval));
        let through = self.0.iter().enumerate().filter(|(index, _)| intersects(&format!("{index:02x}"), &ranges))
            .map(|(_, revision)| *revision).max().unwrap_or_default();
        (format!("~{:x}", digest.finalize()), through)
    }

    fn advance(&mut self, roots: BTreeSet<u8>) -> Result<(), RegisterError> {
        let revision = self.0.iter().max().copied().unwrap_or_default().checked_add(1).ok_or_else(corrupted)?;
        for root in roots { self.0[usize::from(root)] = revision; }
        Ok(())
    }
}

impl HeadFeed {
    async fn read_summary(&self, key: &str) -> Result<(Summary, Condition), RegisterError> {
        match self.0.get(key).await? {
            Some((bytes, tag)) => Ok((Summary::decode(&bytes).ok_or_else(corrupted)?, Condition::Matches(tag))),
            None => Ok((Summary([0; 256]), Condition::Absent)),
        }
    }

    pub(super) async fn summary(&self, pool: &PoolId) -> Result<Summary, RegisterError> {
        Ok(self.read_summary(&summary_key(pool)).await?.0)
    }

    pub(super) async fn mark_summary(&self, pool: &PoolId, shard: &str, through: u64) -> Result<(), RegisterError> {
        if shard == ROOTS_SHARD { return Ok(()); }
        let key = format!("{}{shard}/{through:020}", summary_repair_prefix(pool));
        match self.0.put(&key, Bytes::from_static(DIRTY_TAG), Condition::Absent).await {
            Ok(_) | Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub async fn repair_summary(&self, pool: &PoolId, keys: &[String]) -> Result<(), RegisterError> {
        let prefix = summary_repair_prefix(pool);
        let mut shards = BTreeMap::<&str, Vec<(u64, &str)>>::new();
        for key in keys {
            let (shard, through) = key.strip_prefix(&prefix).and_then(|path| path.split_once('/')).ok_or_else(corrupted)?;
            if !valid_shard(shard) { return Err(corrupted()); }
            let through = through.parse::<u64>().map_err(|_| corrupted())?;
            shards.entry(shard).or_default().push((through, key));
        }
        let results = stream::iter(shards.into_iter().map(|(shard, marks)| async move {
            let key = state_key(pool, shard);
            let (mut state, expected) = self.state(&key).await?;
            if marks.iter().any(|(through, _)| *through > state.tail) && state.pending.is_some() {
                self.finish(pool, shard, &key, &state, expected).await?;
                state = self.state(&key).await?.0;
            }
            let root = u8::from_str_radix(&shard[..2], 16).map_err(|_| corrupted())?;
            let visible = marks.into_iter().filter(|(through, _)| *through <= state.tail).map(|(_, mark)| mark).collect::<Vec<_>>();
            Ok::<_, RegisterError>((root, visible))
        })).buffer_unordered(64).collect::<Vec<_>>().await;
        let mut roots = BTreeSet::new();
        let mut visible = Vec::new();
        let mut failure = None;
        for result in results {
            match result {
                Ok((root, marks)) if !marks.is_empty() => {
                    roots.insert(root);
                    visible.extend(marks);
                }
                Ok(_) => (),
                Err(error) => failure = Some(error),
            }
        }
        if !visible.is_empty() {
            let key = summary_key(pool);
            loop {
                let (mut summary, expected) = self.read_summary(&key).await?;
                summary.advance(roots.clone())?;
                match self.0.put(&key, summary.bytes(), expected).await {
                    Ok(_) => break,
                    Err(RegisterError::Lost) => continue,
                    Err(error) => return Err(error),
                }
            }
            for shard in roots { self.notifier().publish_ranges(pool, shard); }
            futures::future::try_join_all(visible.into_iter().map(|key| self.0.delete(key))).await?;
        }
        failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_summary_refuses_an_unknown_format() {
        let mut body = Summary([0; 256]).bytes().to_vec();
        body[SUMMARY_TAG.len() - 2] = b'0';
        assert!(Summary::decode(&body).is_none());
    }
}
