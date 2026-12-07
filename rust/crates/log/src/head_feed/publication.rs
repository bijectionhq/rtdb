use futures::{StreamExt, stream};
use logkeeper_contract::DbRef;
use sha2::{Digest, Sha256};

use super::*;
use crate::scoped_head::{publication_id, with_publication};

const PUBLICATION_TAG: &[u8] = b"rtdb/headfeed-pending/v3\0";
pub(super) const BATCH_SIZE: usize = 64;

pub fn repair_prefix(pool: &PoolId) -> String {
    format!("headfeed-pending/{pool}/v3/")
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct PublicationId {
    point: u64,
    nonce: Uuid,
}

impl PublicationId {
    pub(crate) const SIZE: usize = 24;
    pub(crate) const ABSENT: [u8; Self::SIZE] = [0; Self::SIZE];

    fn new(pool: &PoolId, shard: &str) -> Self {
        let address = format!("{}{shard}", repair_prefix(pool));
        let digest = Sha256::digest(address.as_bytes());
        let point = u64::from_be_bytes(digest[..8].try_into().unwrap());
        Self { point, nonce: Uuid::new_v4() }
    }

    fn key(self, pool: &PoolId) -> String {
        format!("{}{:016x}/{}", repair_prefix(pool), self.point, self.nonce)
    }

    fn from_key(pool: &PoolId, key: &str) -> Option<Self> {
        let (point, nonce) = key.strip_prefix(&repair_prefix(pool))?.split_once('/')?;
        let id = Self { point: u64::from_str_radix(point, 16).ok()?, nonce: Uuid::parse_str(nonce).ok()? };
        (!id.nonce.is_nil() && id.key(pool) == key).then_some(id)
    }

    pub(crate) fn bytes(self) -> [u8; Self::SIZE] {
        let mut bytes = Self::ABSENT;
        bytes[..8].copy_from_slice(&self.point.to_be_bytes());
        bytes[8..].copy_from_slice(self.nonce.as_bytes());
        bytes
    }

    pub(crate) fn decode(bytes: [u8; Self::SIZE]) -> Option<Self> {
        let point = u64::from_be_bytes(bytes[..8].try_into().unwrap());
        let nonce = Uuid::from_bytes(bytes[8..].try_into().unwrap());
        (!nonce.is_nil()).then_some(Self { point, nonce })
    }

    pub(crate) fn decode_optional(bytes: [u8; Self::SIZE]) -> Option<Option<Self>> {
        if bytes == Self::ABSENT { return Some(None); }
        Self::decode(bytes).map(Some)
    }
}

struct Publication {
    previous: Option<PublicationId>,
    expected: Option<Condition>,
    entry: Bytes,
}

impl Publication {
    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = PUBLICATION_TAG.to_vec();
        bytes.extend_from_slice(&self.previous.map_or(PublicationId::ABSENT, PublicationId::bytes));
        match &self.expected {
            None => bytes.push(0),
            Some(Condition::Absent) => bytes.push(1),
            Some(Condition::Matches(tag)) => {
                bytes.push(2);
                field(&mut bytes, tag.0.as_bytes())?;
            }
        }
        bytes.extend_from_slice(&self.entry);
        Ok(bytes.into())
    }

    fn decode(bytes: Bytes) -> Option<Self> {
        let mut input = bytes.strip_prefix(PUBLICATION_TAG)?;
        let previous = PublicationId::decode_optional(take_num(&mut input)?)?;
        let [status] = take_num(&mut input)?;
        let expected = match status {
            0 => None,
            1 => Some(Condition::Absent),
            2 => Some(Condition::Matches(Tag(std::str::from_utf8(take_field(&mut input)?).ok()?.to_owned()))),
            _ => return None,
        };
        Some(Self { previous, expected, entry: bytes.slice_ref(input) })
    }
}

#[derive(Clone)]
pub(super) struct Batch {
    pub ids: Vec<PublicationId>,
    pub visible: bool,
    pub second: u64,
}

impl HeadFeed {
    pub(crate) async fn put_head(
        &self, db: &DbRef, feed_key: &[u8], bytes: Bytes, condition: Condition, previous: Option<PublicationId>,
        (kind, previous_epoch, detail): (ChangeKind, Option<u64>, &[u8]), second: u64,
    ) -> Result<Tag, RegisterError> {
        if feed_key.is_empty() || feed_key.len() > MAX_FEED_KEY { return Err(corrupted()); }
        if let Some(previous) = previous {
            self.certify(&previous.key(&db.pool)).await?;
        }
        let path = key_path(feed_key);
        let mut shard = path[..2].to_owned();
        while self.state(&state_key(&db.pool, &shard)).await?.0.split {
            if shard.len() == MAX_SHARD_LEN { return Err(corrupted()); }
            shard.push(side(&path, shard.len()));
        }
        let id = PublicationId::new(&db.pool, &shard);
        let key = id.key(&db.pool);
        let entry = FeedEntry { database: db.db, key: feed_key, kind, previous_epoch, head: &bytes, detail }.bytes()?;
        let intent = Publication { previous, expected: Some(condition.clone()), entry };
        self.0.put(&key, intent.bytes()?, Condition::Absent).await?;

        let authority = head_key(db);
        let value = with_publication(bytes, Some(id))?;
        let tag = match self.0.put(&authority, value.clone(), condition).await {
            Ok(tag) => tag,
            Err(RegisterError::Lost) => {
                let observed = self.0.get(&authority).await.map_err(|_| RegisterError::Ambiguous)?;
                match observed {
                    Some((head, tag)) if head == value => tag,
                    Some((head, _)) if publication_id(&head)? == Some(id) => return Err(RegisterError::Ambiguous),
                    other => {
                        let current = other.map_or(Condition::Absent, |(_, tag)| Condition::Matches(tag));
                        return match self.publication(&key).await.map_err(|_| RegisterError::Ambiguous)? {
                            Some((Publication { expected: Some(expected), .. }, _)) => {
                                if current != expected { let _ = self.0.delete(&key).await; }
                                Err(RegisterError::Lost)
                            }
                            _ => Err(RegisterError::Ambiguous),
                        };
                    }
                }
            }
            Err(_) => return Err(RegisterError::Ambiguous),
        };
        self.publish_committed(&db.pool, feed_key, id, previous, second).await.map_err(|_| RegisterError::Ambiguous)?;
        Ok(tag)
    }

    async fn publish_committed(
        &self, pool: &PoolId, feed_key: &[u8], id: PublicationId, mut previous: Option<PublicationId>, second: u64,
    ) -> Result<(), RegisterError> {
        if !self.certify(&id.key(pool)).await? { return Ok(()); }
        let path = key_path(feed_key);
        let mut intents = vec![(id, path.clone())];
        // A crash can leave a predecessor unpublished even though its successor has won the head.
        while let Some(id) = previous {
            let Some((intent, _)) = self.publication(&id.key(pool)).await? else { break; };
            if intent.expected.is_some() { return Err(corrupted()); }
            intents.push((id, path.clone()));
            previous = intent.previous;
        }
        intents.reverse();
        self.append_batches(pool, path[..2].to_owned(), intents, second).await
    }

    async fn publication(&self, key: &str) -> Result<Option<(Publication, Tag)>, RegisterError> {
        self.0.get(key).await?.map(|(bytes, tag)| {
            Ok((Publication::decode(bytes).ok_or_else(corrupted)?, tag))
        }).transpose()
    }

    // Certifying before overwriting a head pointer lets repair classify an older intent after the head moves.
    async fn certify(&self, key: &str) -> Result<bool, RegisterError> {
        while let Some((mut intent, tag)) = self.publication(key).await? {
            if intent.expected.take().is_none() { return Ok(true); }
            match self.0.put(key, intent.bytes()?, Condition::Matches(tag)).await {
                Ok(_) => return Ok(true),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    async fn ready(&self, scope: &Scope, key: &str) -> Result<Option<(PublicationId, String)>, RegisterError> {
        let Some((intent, _)) = self.publication(key).await? else { return Ok(None); };
        let id = PublicationId::from_key(&scope.pool, key).ok_or_else(corrupted)?;
        let FeedEntry { database: db, key: feed_key, head, .. } = FeedEntry::decode(&intent.entry).ok_or_else(corrupted)?;
        let (record, _, _, _, _) = decode(head).ok_or_else(corrupted)?;
        if record.db.db != db || record.db.cell != scope.cell || record.db.pool != scope.pool
            || record.feed_key.as_bytes() != feed_key || feed_key.is_empty() || feed_key.len() > MAX_FEED_KEY
        {
            return Err(corrupted());
        }
        if let Some(expected) = intent.expected {
            let authority = head_key(&record.db);
            let observed = self.0.get(&authority).await?;
            let current = observed.as_ref().map_or(Condition::Absent, |(_, tag)| Condition::Matches(tag.clone()));
            let pending = observed.as_ref().map(|(head, _)| publication_id(head)).transpose()?.flatten();
            if pending == Some(id) {
                if !self.certify(key).await? { return Ok(None); }
            } else if current == expected {
                let value = with_publication(intent.entry.slice_ref(head), Some(id))?;
                match self.0.put(&authority, value, expected).await {
                    Ok(_) => if !self.certify(key).await? { return Ok(None); },
                    Err(RegisterError::Lost) => return Ok(None),
                    Err(error) => return Err(error),
                }
            } else {
                let Some((latest, _)) = self.publication(key).await? else { return Ok(None); };
                if latest.expected.is_some() {
                    self.0.delete(key).await?;
                    return Ok(None);
                }
            }
        }
        if let Some(previous) = intent.previous
            && self.0.get(&previous.key(&scope.pool)).await?.is_some()
        {
            return Ok(None);
        }
        Ok(Some((id, key_path(feed_key))))
    }

    pub async fn repair(&self, scope: &Scope, keys: &[String], second: u64) -> Result<(), RegisterError> {
        // Streams here run over eager Vecs: a lazy closure-mapped stream across
        // an await defeats the compiler's `Send` inference for callers.
        let reads: Vec<_> = keys.iter().map(|key| self.ready(scope, key)).collect();
        let ready = stream::iter(reads).buffer_unordered(BATCH_SIZE).collect::<Vec<_>>().await;
        let mut by_shard = BTreeMap::<String, Vec<(PublicationId, String)>>::new();
        let mut failure = None;
        for result in ready {
            match result {
                Ok(Some((id, path))) => by_shard.entry(path[..2].to_owned()).or_default().push((id, path)),
                Ok(None) => (),
                Err(error) => { failure = Some(error); }
            }
        }
        let appends: Vec<_> = by_shard.into_iter().map(|(shard, intents)| self.append_batches(&scope.pool, shard, intents, second)).collect();
        let batches = stream::iter(appends).buffer_unordered(BATCH_SIZE).collect::<Vec<_>>().await;
        for result in batches { result?; }
        failure.map_or(Ok(()), Err)
    }

    async fn append_batches(
        &self, pool: &PoolId, shard: String, intents: Vec<(PublicationId, String)>, second: u64,
    ) -> Result<(), RegisterError> {
        let mut work = vec![(shard, intents, None)];
        while let Some((shard, intents, parent_route)) = work.pop() {
            let key = state_key(pool, &shard);
            let (mut state, expected) = self.state(&key).await?;
            let expected = self.open_shard(&key, &mut state, expected, parent_route).await?;
            if state.batch.is_some() {
                self.finish_batch(pool, &shard, &key, state, expected).await?;
                work.push((shard, intents, parent_route));
            } else if state.pending.is_some() {
                self.finish(pool, &shard, &key, &state, expected).await?;
                work.push((shard, intents, parent_route));
            } else if state.split {
                let (left, right): (Vec<_>, Vec<_>) = intents.into_iter().partition(|(_, path)| side(path, shard.len()) == '0');
                if !left.is_empty() { work.push((format!("{shard}0"), left, Some(state.route))); }
                if !right.is_empty() { work.push((format!("{shard}1"), right, Some(state.route))); }
            } else {
                // Recheck after reading the shard generation. Any publisher deleting an intent must advance that generation first.
                let mut ids = Vec::new();
                for (id, _) in intents.iter().take(BATCH_SIZE) {
                    if self.0.get(&id.key(pool)).await?.is_some() { ids.push(*id); }
                }
                if !ids.is_empty() {
                    state.batch = Some(Batch { ids, visible: false, second });
                    match self.0.put(&key, state.bytes()?, expected).await {
                        Ok(tag) => self.finish_batch(pool, &shard, &key, state, Condition::Matches(tag)).await?,
                        Err(RegisterError::Lost) => {
                            work.push((shard, intents, parent_route));
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                let rest = intents.into_iter().skip(BATCH_SIZE).collect::<Vec<_>>();
                if !rest.is_empty() { work.push((shard, rest, parent_route)); }
            }
        }
        Ok(())
    }

    pub(super) async fn finish_batch(
        &self, pool: &PoolId, shard: &str, key: &str, mut state: State, mut condition: Condition,
    ) -> Result<(), RegisterError> {
        let mut batch = state.batch.take().ok_or_else(corrupted)?;
        if !batch.visible {
            let items = futures::future::try_join_all(batch.ids.iter().map(|id| async move {
                self.publication(&id.key(pool)).await
            })).await?;
            if items.iter().any(Option::is_none) {
                // A competing helper can acknowledge and remove intents while this helper is reading them.
                return if self.state(key).await?.1 != condition { Ok(()) } else { Err(corrupted()) };
            }
            let mut writes = Vec::new();
            let mut changes = Vec::new();
            for (intent, _) in items.into_iter().flatten() {
                if intent.expected.is_some() { return Err(corrupted()); }
                let FeedEntry { database, key: feed_key, .. } = FeedEntry::decode(&intent.entry).ok_or_else(corrupted)?;
                changes.push((Bytes::copy_from_slice(feed_key), database.0));
                state.tail = state.tail.checked_add(1).ok_or_else(corrupted)?;
                state.record_at(shard, feed_key, batch.second);
                writes.push((state.tail, intent.entry));
            }
            futures::future::try_join_all(writes.into_iter().map(|(sequence, entry)| async move {
                self.write_entry(&entry_key(pool, shard, sequence), entry.clone()).await?;
                self.index_head(pool, shard, sequence, &entry).await
            })).await?;
            if state.split { self.mark_split(pool, shard, state.tail).await?; }
            self.mark_summary(pool, shard, state.tail, changes.iter().map(|(key, _)| key.as_ref())).await?;
            state.advance_replay_floor(shard);
            batch.visible = true;
            state.batch = Some(batch.clone());
            match self.0.put(key, state.bytes()?, condition).await {
                Ok(tag) => condition = Condition::Matches(tag),
                Err(RegisterError::Lost) => return self.advance_summary(pool, shard, state.tail).await,
                Err(error) => return Err(error),
            }
            for (feed_key, database) in changes { self.notifier().publish_key(pool, &feed_key, database, false); }
            state.batch = None;
        }
        self.advance_summary(pool, shard, state.tail).await?;
        let before = state.tail - batch.ids.len() as u64;
        let old_floor = before.saturating_sub(REPLAY_RETAINED);
        let floor = state.tail.saturating_sub(REPLAY_RETAINED);
        futures::future::try_join_all((old_floor.max(1)..=floor).map(|floor| {
            self.prune_replay_entry(pool, shard, floor)
        })).await?;
        futures::future::try_join_all(batch.ids.into_iter().map(|id| async move {
            self.0.delete(&id.key(pool)).await
        })).await?;
        match self.0.put(key, state.bytes()?, condition).await {
            Ok(_) | Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_publication_refuses_an_intent_without_a_ring_position() {
        let mut legacy = b"rtdb/headfeed-pending/v1\0".to_vec();
        legacy.extend_from_slice(Uuid::nil().as_bytes());
        legacy.push(1);
        assert!(Publication::decode(legacy.into()).is_none());
    }
}
