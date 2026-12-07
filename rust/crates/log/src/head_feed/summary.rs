use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}},
    time::{Duration, Instant},
};

use futures::{StreamExt, stream};
use sha2::{Digest, Sha256};

use super::{
    BATCH_SIZE, Bytes, Condition, FeedInterval, HeadFeed, MAX_FEED_KEY, PoolId, ROOTS_SHARD, RegisterError, Tag,
    TaggedSummary, corrupted, field, in_shard, state_key, take_field, valid_shard,
};
use super::notifier::interval_shards;

const SUMMARY_TAG: &[u8] = b"rtdb/headfeed-summary/v2\0";
const DIRTY_TAG: &[u8] = b"rtdb/headfeed-summary-dirty/v2\0";
pub(super) const RECHECK_AFTER: Duration = Duration::from_secs(5);

pub fn summary_repair_prefix(pool: &PoolId) -> String {
    format!("headfeed-summary/{pool}/pending/")
}

fn summary_mark_key(pool: &PoolId, shard: &str, through: u64) -> String {
    format!("{}{shard}/{through:020}", summary_repair_prefix(pool))
}

pub(super) fn summary_key(pool: &PoolId, root: u8) -> String {
    format!("headfeed-summary/{pool}/current/{root:02x}")
}

pub(super) fn valid_summary_cursor(key: &str) -> bool {
    key.strip_prefix("~2").is_some_and(|digest| {
        digest.len() == 64 && digest.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

pub fn summary_cursor(interval: &FeedInterval) -> String {
    let mut digest = Sha256::new();
    digest.update((interval.start.len() as u64).to_be_bytes());
    digest.update(&interval.start);
    if let Some(end) = &interval.end {
        digest.update([1]);
        digest.update(end);
    } else {
        digest.update([0]);
    }
    format!("~2{:x}", digest.finalize())
}

pub(super) struct Summary([u64; 256]);

impl Summary {
    pub(super) fn checkpoint(&self, interval: &FeedInterval) -> Result<(String, u64), RegisterError> {
        let through = interval_shards(interval).try_fold(0_u64, |sum, root| sum.checked_add(self.0[usize::from(root)]))
            .ok_or_else(corrupted)?;
        Ok((summary_cursor(interval), through))
    }
}

fn encode_revision(revision: u64) -> Bytes {
    let mut body = SUMMARY_TAG.to_vec();
    body.extend_from_slice(&revision.to_be_bytes());
    body.into()
}

fn decode_revision(bytes: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(bytes.strip_prefix(SUMMARY_TAG)?.try_into().ok()?))
}

fn decode_mark(shard: &str, body: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut input = body.strip_prefix(DIRTY_TAG)?;
    let mut keys = Vec::new();
    while !input.is_empty() {
        let key = take_field(&mut input)?;
        if keys.len() == BATCH_SIZE || key.len() > MAX_FEED_KEY || key.is_empty() || !in_shard(key, shard) {
            return None;
        }
        keys.push(key.to_vec());
    }
    Some(keys)
}

#[derive(Default)]
pub(super) struct SummaryCache(Mutex<HashMap<(PoolId, u8), Arc<CachedRoot>>>);

#[derive(Default)]
struct CachedRoot {
    epoch: AtomicU64,
    observed: tokio::sync::Mutex<Option<Observation>>,
}

struct Observation {
    epoch: u64,
    expires_at: Instant,
    revision: u64,
    tag: Option<Tag>,
}

impl SummaryCache {
    pub(super) fn invalidate(&self, pool: &PoolId, root: u8) {
        if let Some(cached) = self.0.lock().unwrap().get(&(pool.clone(), root)) {
            cached.epoch.fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn read(&self, feed: &HeadFeed, pool: &PoolId, root: u8) -> Result<u64, RegisterError> {
        let cached = Arc::clone(self.0.lock().unwrap().entry((pool.clone(), root)).or_default());
        let mut observed = cached.observed.lock().await;
        let epoch = cached.epoch.load(Ordering::Relaxed);
        let now = feed.0.runtime_now();
        if let Some(previous) = observed.as_ref()
            && previous.epoch == epoch && now < previous.expires_at
        {
            return Ok(previous.revision);
        }

        let key = summary_key(pool, root);
        let (revision, tag) = if let Some(previous) = observed.as_ref()
            && let Some(tag) = previous.tag.as_ref()
        {
            match feed.0.read_tagged(&key, tag).await? {
                TaggedSummary::Missing => (0, None),
                TaggedSummary::Unchanged => (previous.revision, Some(tag.clone())),
                TaggedSummary::Changed(body, tag) => (decode_revision(&body).ok_or_else(corrupted)?, Some(tag)),
            }
        } else {
            match feed.0.get(&key).await? {
                Some((body, tag)) => (decode_revision(&body).ok_or_else(corrupted)?, Some(tag)),
                None => (0, None),
            }
        };
        // A notice arriving during the GET leaves this observation invalidated.
        *observed = Some(Observation { epoch, expires_at: now + RECHECK_AFTER, revision, tag });
        Ok(revision)
    }
}

#[derive(Default)]
struct VisibleMarks<'a> {
    marks: Vec<&'a str>,
    keys: BTreeSet<Vec<u8>>,
}

impl HeadFeed {
    pub(super) async fn summary(&self, pool: &PoolId, intervals: &[FeedInterval]) -> Result<Summary, RegisterError> {
        let roots: BTreeSet<_> = intervals.iter().flat_map(interval_shards).map(|root| root as u8).collect();
        let reads: Vec<_> = roots.into_iter().map(|root| async move {
            self.notifier().summaries.read(self, pool, root).await.map(|revision| (root, revision))
        }).collect();
        let mut reads = stream::iter(reads).buffer_unordered(32);
        let mut summary = Summary([0; 256]);
        while let Some(read) = reads.next().await {
            let (root, revision) = read?;
            summary.0[usize::from(root)] = revision;
        }
        Ok(summary)
    }

    pub(super) async fn mark_summary<'a>(
        &self, pool: &PoolId, shard: &str, through: u64, keys: impl IntoIterator<Item = &'a [u8]>,
    ) -> Result<(), RegisterError> {
        if shard == ROOTS_SHARD { return Ok(()); }
        let key = summary_mark_key(pool, shard, through);
        let mut body = DIRTY_TAG.to_vec();
        for changed in keys { field(&mut body, changed)?; }
        match self.0.put(&key, body.into(), Condition::Absent).await {
            Ok(_) | Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn advance_summary(&self, pool: &PoolId, shard: &str, through: u64) -> Result<(), RegisterError> {
        let mark = summary_mark_key(pool, shard, through);
        if let Some((body, _)) = self.0.get(&mark).await? {
            let root = u8::from_str_radix(&shard[..2], 16).map_err(|_| corrupted())?;
            let keys = decode_mark(shard, &body).ok_or_else(corrupted)?;
            self.publish_summary(pool, root, VisibleMarks { marks: vec![&mark], keys: keys.into_iter().collect() }).await?;
        }
        Ok(())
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
        // The streams below are built from eager Vecs: a lazy closure-mapped
        // stream across an await defeats the compiler's `Send` inference.
        let repairs: Vec<_> = shards.into_iter().map(|(shard, marks)| async move {
            let key = state_key(pool, shard);
            let (mut state, expected) = self.state(&key).await?;
            if marks.iter().any(|(through, _)| *through > state.tail) && state.pending.is_some() {
                self.finish(pool, shard, &key, &state, expected).await?;
                state = self.state(&key).await?.0;
            }
            let root = u8::from_str_radix(&shard[..2], 16).map_err(|_| corrupted())?;
            let mut visible = VisibleMarks::default();
            let marks: Vec<_> = marks.into_iter().filter(|(through, _)| *through <= state.tail).collect();
            for (_, mark) in marks {
                if let Some((body, _)) = self.0.get(mark).await? {
                    visible.keys.extend(decode_mark(shard, &body).ok_or_else(corrupted)?);
                    visible.marks.push(mark);
                }
            }
            Ok::<_, RegisterError>((root, visible))
        }).collect();
        let mut results = stream::iter(repairs).buffer_unordered(64);

        let mut by_root = BTreeMap::<u8, VisibleMarks<'_>>::new();
        let mut failure = None;
        while let Some(result) = results.next().await {
            match result {
                Ok((root, mut visible)) if !visible.marks.is_empty() => {
                    let marks = by_root.entry(root).or_default();
                    marks.marks.append(&mut visible.marks);
                    marks.keys.append(&mut visible.keys);
                }
                Ok(_) => (),
                Err(error) => failure = Some(error),
            }
        }
        let publications: Vec<_> = by_root.into_iter().map(|(root, marks)| self.publish_summary(pool, root, marks)).collect();
        let mut published = stream::iter(publications).buffer_unordered(32);
        while let Some(result) = published.next().await {
            if let Err(error) = result { failure = Some(error); }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn publish_summary(&self, pool: &PoolId, root: u8, visible: VisibleMarks<'_>) -> Result<(), RegisterError> {
        let key = summary_key(pool, root);
        loop {
            let (revision, expected) = match self.0.get(&key).await? {
                Some((bytes, tag)) => (decode_revision(&bytes).ok_or_else(corrupted)?, Condition::Matches(tag)),
                None => (0, Condition::Absent),
            };
            let next = revision.checked_add(1).ok_or_else(corrupted)?;
            match self.0.put(&key, encode_revision(next), expected).await {
                Ok(_) => break,
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(error),
            }
        }
        self.notifier().publish_summary(pool, root, visible.keys);
        futures::future::try_join_all(visible.marks.into_iter().map(|key| self.0.delete(key))).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summaries_marks_and_cursors_refuse_the_pool_wide_format() {
        let mut body = b"rtdb/headfeed-summary/v1\0".to_vec();
        body.extend([0; 256 * 8]);
        assert!(decode_revision(&body).is_none());
        assert!(decode_mark("61", b"rtdb/headfeed-summary-dirty/v1\0").is_none());
        assert!(!valid_summary_cursor(&format!("~{}", "0".repeat(64))));
    }
}
