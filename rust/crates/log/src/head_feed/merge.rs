use futures::{StreamExt, stream};

use super::{BATCH_SIZE, Bytes, Condition, HeadFeed, PoolId, RegisterError, State, corrupted, entry_key, state_key, take_num, valid_shard};

const MERGE_TAG: &[u8] = b"rtdb/headfeed-merge/v1\0";
const SAMPLE_TAG: &[u8] = b"rtdb/headfeed-quiet/v1\0";
const QUIET_SECONDS: u64 = 60;

#[derive(Clone, Copy)]
pub(super) enum Join {
    Freezing,
    Frozen([u64; 2]),
}

#[derive(Default)]
struct Sample {
    tails: [u64; 2],
    since: Option<u64>,
}

impl Sample {
    fn bytes(&self) -> Bytes {
        let mut bytes = SAMPLE_TAG.to_vec();
        if let Some(since) = self.since {
            for value in [self.tails[0], self.tails[1], since] { bytes.extend_from_slice(&value.to_be_bytes()); }
        }
        bytes.into()
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = bytes.strip_prefix(SAMPLE_TAG)?;
        if input.is_empty() { return Some(Self::default()); }
        let tails = [u64::from_be_bytes(take_num(&mut input)?), u64::from_be_bytes(take_num(&mut input)?)];
        let since = u64::from_be_bytes(take_num(&mut input)?);
        input.is_empty().then_some(Self { tails, since: Some(since) })
    }
}

pub(super) struct Folded {
    pub after: [u64; 2],
    pub through: [u64; 2],
}

impl Folded {
    fn bytes(&self) -> Bytes {
        let mut bytes = MERGE_TAG.to_vec();
        for value in self.after.into_iter().chain(self.through) { bytes.extend_from_slice(&value.to_be_bytes()); }
        bytes.into()
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Option<Self>, RegisterError> {
        let Some(mut input) = bytes.strip_prefix(MERGE_TAG) else { return Ok(None); };
        let (after, through) = (read_pair(&mut input).ok_or_else(corrupted)?, read_pair(&mut input).ok_or_else(corrupted)?);
        if !input.is_empty() || after.iter().zip(through).any(|(start, end)| *start > end) { return Err(corrupted()); }
        Ok(Some(Self { after, through }))
    }
}

pub(super) fn read_pair(input: &mut &[u8]) -> Option<[u64; 2]> {
    Some([u64::from_be_bytes(take_num(input)?), u64::from_be_bytes(take_num(input)?)])
}

pub fn merge_repair_prefix(pool: &PoolId) -> String {
    format!("headfeed-summary/{pool}/merge/")
}

impl HeadFeed {
    pub(super) async fn mark_split(&self, pool: &PoolId, shard: &str, through: u64) -> Result<(), RegisterError> {
        let key = format!("{}{shard}/{through:020}", merge_repair_prefix(pool));
        match self.0.put(&key, Sample::default().bytes(), Condition::Absent).await {
            Ok(_) | Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn open_shard(
        &self, key: &str, state: &mut State, expected: Condition, parent_route: Option<u64>,
    ) -> Result<Condition, RegisterError> {
        if let Some(frozen) = state.frozen {
            if parent_route.is_none_or(|route| route <= frozen) { return Err(RegisterError::Busy); }
            state.frozen = None;
            state.activity = Default::default();
            return Ok(Condition::Matches(self.0.put(key, state.bytes()?, expected).await?));
        }
        if state.join.is_some() { return Err(RegisterError::Busy); }
        Ok(expected)
    }

    pub async fn repair_merges(&self, pool: &PoolId, keys: &[String], second: u64) -> Result<(), RegisterError> {
        // Built eagerly: a lazy closure-mapped stream across the await defeats `Send` inference for callers.
        let merges: Vec<_> = keys.iter().map(|key| self.consider_merge(pool, key, second)).collect();
        let results = stream::iter(merges).buffer_unordered(BATCH_SIZE).collect::<Vec<_>>().await;
        for result in results { result?; }
        Ok(())
    }

    async fn consider_merge(&self, pool: &PoolId, marker: &str, second: u64) -> Result<(), RegisterError> {
        let prefix = merge_repair_prefix(pool);
        let (shard, split_tail) = marker.strip_prefix(&prefix).and_then(|path| path.split_once('/')).ok_or_else(corrupted)?;
        if !valid_shard(shard) { return Err(corrupted()); }
        let split_tail = split_tail.parse::<u64>().map_err(|_| corrupted())?;
        let key = state_key(pool, shard);
        let (mut parent, expected) = self.state(&key).await?;
        if parent.tail < split_tail || parent.batch.is_some() { return Ok(()); }
        if parent.tail > split_tail || !parent.split { return self.0.delete(marker).await; }
        if parent.join.is_some() { return self.finish_join(pool, shard, &key, parent, expected).await; }

        let Some((bytes, tag)) = self.0.get(marker).await? else { return Ok(()); };
        let sample = Sample::decode(&bytes).ok_or_else(corrupted)?;
        let left = self.state(&state_key(pool, &format!("{shard}0"))).await?.0;
        let right = self.state(&state_key(pool, &format!("{shard}1"))).await?.0;
        if [&left, &right].into_iter().any(|child| child.split || child.pending.is_some() || child.batch.is_some()) {
            return Ok(());
        }
        let tails = [left.tail, right.tail];
        let matched = sample.since.filter(|_| sample.tails == tails);
        let Some(since) = matched else {
            let sample = Sample { tails, since: Some(second) };
            return match self.0.put(marker, sample.bytes(), Condition::Matches(tag)).await {
                Ok(_) | Err(RegisterError::Lost) => Ok(()),
                Err(error) => Err(error),
            };
        };
        if second.saturating_sub(since) < QUIET_SECONDS { return Ok(()); }

        parent.join = Some(Join::Freezing);
        parent.route = parent.route.checked_add(1).ok_or_else(corrupted)?;
        match self.0.put(&key, parent.bytes()?, expected).await {
            Ok(tag) => self.finish_join(pool, shard, &key, parent, Condition::Matches(tag)).await,
            Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn finish_join(
        &self, pool: &PoolId, shard: &str, key: &str, mut parent: State, mut expected: Condition,
    ) -> Result<(), RegisterError> {
        let through = match parent.join.take().ok_or_else(corrupted)? {
            Join::Frozen(through) => through,
            Join::Freezing => {
                let mut through = [0; 2];
                for (side, tail) in through.iter_mut().enumerate() {
                    let child_key = state_key(pool, &format!("{shard}{side}"));
                    let (mut child, tag) = self.state(&child_key).await?;
                    if child.frozen == Some(parent.route) {
                        *tail = child.tail;
                        continue;
                    }
                    if self.state(key).await?.1 != expected { return Ok(()); }
                    if child.split || child.pending.is_some() || child.batch.is_some() {
                        parent.route = parent.route.checked_add(1).ok_or_else(corrupted)?;
                        return match self.0.put(key, parent.bytes()?, expected).await {
                            Ok(_) | Err(RegisterError::Lost) => Ok(()),
                            Err(error) => Err(error),
                        };
                    }
                    child.frozen = Some(parent.route);
                    match self.0.put(&child_key, child.bytes()?, tag).await {
                        Ok(_) => *tail = child.tail,
                        Err(RegisterError::Lost) => return Ok(()),
                        Err(error) => return Err(error),
                    }
                }
                // Freezing can abort. The frozen parent generation reserves the merge record's sequence irrevocably.
                parent.join = Some(Join::Frozen(through));
                match self.0.put(key, parent.bytes()?, expected).await {
                    Ok(tag) => expected = Condition::Matches(tag),
                    Err(RegisterError::Lost) => return Ok(()),
                    Err(error) => return Err(error),
                }
                through
            }
        };
        let sequence = parent.tail.checked_add(1).ok_or_else(corrupted)?;
        self.prune_replay_entry(pool, shard, parent.replay_floor).await?;
        let fold = Folded { after: parent.child_base, through };
        self.write_entry(&entry_key(pool, shard, sequence), fold.bytes()).await?;
        self.mark_summary(pool, shard, sequence, []).await?;
        parent.join = None;
        parent.split = false;
        parent.tail = sequence;
        parent.last_fold = sequence;
        parent.replay_folds.push(sequence);
        parent.advance_replay_floor(shard);
        parent.child_base = through;
        parent.route = parent.route.checked_add(1).ok_or_else(corrupted)?;
        parent.activity = Default::default();
        match self.0.put(key, parent.bytes()?, expected).await {
            Ok(_) => {
                self.advance_summary(pool, shard, sequence).await?;
                Ok(())
            }
            Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fold_without_its_boundaries_is_refused() {
        assert!(Folded::decode(MERGE_TAG).is_err());
        assert!(Sample::decode(b"rtdb/headfeed-quiet/v0\0").is_none());
    }
}
