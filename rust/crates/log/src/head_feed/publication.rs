use futures::{StreamExt, stream};
use logkeeper_contract::DbRef;

use super::*;
use crate::scoped_head::{publication_id, with_publication};

const PUBLICATION_TAG: &[u8] = b"rtdb/headfeed-pending/v1\0";
pub const REPAIR_LANES: u8 = 16;
pub(super) const BATCH_SIZE: usize = 64;

pub fn repair_prefix(pool: &PoolId, lane: u8) -> String {
    format!("headfeed-pending/{pool}/{lane:x}/")
}

fn publication_key(pool: &PoolId, id: Uuid) -> String {
    format!("{}{id}", repair_prefix(pool, id.as_bytes()[0] >> 4))
}

struct Publication {
    previous: Option<Uuid>,
    expected: Option<Condition>,
    entry: Bytes,
}

impl Publication {
    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = PUBLICATION_TAG.to_vec();
        bytes.extend_from_slice(self.previous.unwrap_or_default().as_bytes());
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
        let previous = Uuid::from_bytes(take_num(&mut input)?);
        let [status] = take_num(&mut input)?;
        let expected = match status {
            0 => None,
            1 => Some(Condition::Absent),
            2 => Some(Condition::Matches(Tag(std::str::from_utf8(take_field(&mut input)?).ok()?.to_owned()))),
            _ => return None,
        };
        Some(Self { previous: (!previous.is_nil()).then_some(previous), expected, entry: bytes.slice_ref(input) })
    }
}

#[derive(Clone)]
pub(super) struct Batch {
    pub ids: Vec<Uuid>,
    pub visible: bool,
    pub second: u64,
}

impl HeadFeed {
    pub(crate) async fn put_head(
        &self, db: &DbRef, feed_key: &[u8], bytes: Bytes, condition: Condition, previous: Option<Uuid>,
        (kind, detail): (ChangeKind, &[u8]), second: u64,
    ) -> Result<Tag, RegisterError> {
        if feed_key.is_empty() || feed_key.len() > MAX_FEED_KEY { return Err(corrupted()); }
        if let Some(previous) = previous {
            self.certify(&publication_key(&db.pool, previous)).await?;
        }
        let id = Uuid::new_v4();
        let key = publication_key(&db.pool, id);
        let mut entry = db.db.0.to_be_bytes().to_vec();
        field(&mut entry, feed_key)?;
        entry.push(kind as u8);
        field(&mut entry, &bytes)?;
        entry.extend_from_slice(detail);
        let intent = Publication { previous, expected: Some(condition.clone()), entry: entry.into() };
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
                    _ => return match self.publication(&key).await.map_err(|_| RegisterError::Ambiguous)? {
                        Some((intent, _)) if intent.expected.is_some() => Err(RegisterError::Lost),
                        _ => Err(RegisterError::Ambiguous),
                    },
                }
            }
            Err(_) => return Err(RegisterError::Ambiguous),
        };
        self.publish_committed(&db.pool, feed_key, id, previous, second).await.map_err(|_| RegisterError::Ambiguous)?;
        Ok(tag)
    }

    async fn publish_committed(
        &self, pool: &PoolId, feed_key: &[u8], id: Uuid, mut previous: Option<Uuid>, second: u64,
    ) -> Result<(), RegisterError> {
        if !self.certify(&publication_key(pool, id)).await? { return Ok(()); }
        let path = key_path(feed_key);
        let mut intents = vec![(id, path.clone())];
        // A crash can leave a predecessor unpublished even though its successor has won the head.
        while let Some(id) = previous {
            let Some((intent, _)) = self.publication(&publication_key(pool, id)).await? else { break; };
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

    async fn ready(&self, scope: &Scope, key: &str) -> Result<Option<(Uuid, String)>, RegisterError> {
        let Some((intent, _)) = self.publication(key).await? else { return Ok(None); };
        let id = key.rsplit_once('/').and_then(|(_, id)| Uuid::parse_str(id).ok()).ok_or_else(corrupted)?;
        if key != publication_key(&scope.pool, id) { return Err(corrupted()); }
        let (db, feed_key, _, head, _) = decode_entry(&intent.entry).ok_or_else(corrupted)?;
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
            && self.0.get(&publication_key(&scope.pool, previous)).await?.is_some()
        {
            return Ok(None);
        }
        Ok(Some((id, key_path(feed_key))))
    }

    pub async fn repair(&self, scope: &Scope, keys: &[String], second: u64) -> Result<(), RegisterError> {
        let ready = stream::iter(keys.iter().map(|key| self.ready(scope, key)))
            .buffer_unordered(BATCH_SIZE).collect::<Vec<_>>().await;
        let mut by_shard = BTreeMap::<String, Vec<(Uuid, String)>>::new();
        let mut failure = None;
        for result in ready {
            match result {
                Ok(Some((id, path))) => by_shard.entry(path[..2].to_owned()).or_default().push((id, path)),
                Ok(None) => (),
                Err(error) => { failure = Some(error); }
            }
        }
        let batches = stream::iter(by_shard.into_iter().map(|(shard, intents)| self.append_batches(&scope.pool, shard, intents, second)))
            .buffer_unordered(BATCH_SIZE).collect::<Vec<_>>().await;
        for result in batches { result?; }
        failure.map_or(Ok(()), Err)
    }

    async fn append_batches(
        &self, pool: &PoolId, shard: String, intents: Vec<(Uuid, String)>, second: u64,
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
                    if self.0.get(&publication_key(pool, *id)).await?.is_some() { ids.push(*id); }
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
                self.publication(&publication_key(pool, *id)).await
            })).await?;
            if items.iter().any(Option::is_none) {
                // A competing helper can acknowledge and remove intents while this helper is reading them.
                return if self.state(key).await?.1 != condition { Ok(()) } else { Err(corrupted()) };
            }
            let mut writes = Vec::new();
            let mut changes = Vec::new();
            for (intent, _) in items.into_iter().flatten() {
                if intent.expected.is_some() { return Err(corrupted()); }
                let (database, feed_key, _, _, _) = decode_entry(&intent.entry).ok_or_else(corrupted)?;
                changes.push((Bytes::copy_from_slice(feed_key), database.0));
                state.tail = state.tail.checked_add(1).ok_or_else(corrupted)?;
                state.record_at(shard, feed_key, batch.second);
                writes.push((entry_key(pool, shard, state.tail), intent.entry));
            }
            futures::future::try_join_all(writes.into_iter().map(|(key, entry)| async move {
                self.write_entry(&key, entry).await
            })).await?;
            if state.split { self.mark_split(pool, shard, state.tail).await?; }
            batch.visible = true;
            state.batch = Some(batch.clone());
            match self.0.put(key, state.bytes()?, condition).await {
                Ok(tag) => condition = Condition::Matches(tag),
                Err(RegisterError::Lost) => return Ok(()),
                Err(error) => return Err(error),
            }
            for (feed_key, database) in changes { self.notifier().publish_key(pool, &feed_key, database, false); }
            state.batch = None;
        }
        self.mark_summary(pool, shard, state.tail).await?;
        let before = state.tail - batch.ids.len() as u64;
        let old_floor = before.saturating_sub(RETAINED);
        let floor = state.tail.saturating_sub(RETAINED);
        futures::future::try_join_all((old_floor + 1..=floor).map(|sequence| async move {
            self.0.delete(&entry_key(pool, shard, sequence)).await
        })).await?;
        futures::future::try_join_all(batch.ids.into_iter().map(|id| async move {
            self.0.delete(&publication_key(pool, id)).await
        })).await?;
        match self.0.put(key, state.bytes()?, condition).await {
            Ok(_) | Err(RegisterError::Lost) => Ok(()),
            Err(error) => Err(error),
        }
    }
}
