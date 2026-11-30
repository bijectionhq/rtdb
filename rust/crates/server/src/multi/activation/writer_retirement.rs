use std::{path::Path, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{Lsn, Page, StreamId};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    ActivationProfile, BindingKey, ConnectedShard, JournalFile, Shard, configuration,
    journal_error, shards,
};
use crate::multi::root_stream::{connect_binding, connect_reader_binding};

/// One writer-role stream in the activation profile, scoped to an exact cell.
pub struct WriterRetirementStream {
    shard: ConnectedShard,
    stream: StreamId,
}

impl WriterRetirementStream {
    pub async fn connect(
        profile: &Path,
        application: &JournalFile,
        authority: Uuid,
        connection: [u8; 32],
        cell: Uuid,
        commission: bool,
    ) -> Result<Self> {
        let profile = ActivationProfile::read(profile)?;
        profile.require_identity(authority)?;
        if cell.is_nil()
            || profile.digest() != connection
            || !profile.independent_of(&application.anchor)
        {
            return Err(configuration());
        }
        let mut shards = profile.into_shards();
        let index = shards::select(
            authority,
            &format!("~writer-retirement/{cell}"),
            shards.len(),
        );
        let Shard::Configured { binding, .. } = shards.swap_remove(index) else {
            unreachable!("an activation profile selects configured shards");
        };
        let key = BindingKey::WriterRetirement { authority, cell };
        let (journal, root) = if commission {
            connect_binding(&binding).await?
        } else {
            connect_reader_binding(&binding).await?
        };
        let stream = if commission {
            root.bind(key).await?
        } else {
            root.lookup(&key).await?.ok_or_else(configuration)?
        };
        Ok(Self {
            shard: ConnectedShard::new(journal, root),
            stream,
        })
    }

    pub async fn head(&self) -> Result<Lsn> {
        self.shard
            .journal
            .head(self.stream)
            .await
            .map_err(journal_error)
    }

    pub async fn read(&self, from: Lsn, through: Lsn, limit: usize) -> Result<Page> {
        let mut page = self
            .shard
            .journal
            .read(self.stream, from, limit, Duration::ZERO)
            .await
            .map_err(journal_error)?;
        page.records.retain(|(at, _)| *at <= through);
        for (at, record) in &page.records {
            let hash = Sha256::digest(record).into();
            self.shard
                .journal
                .verify_root_record(self.stream, *at, hash)
                .await
                .map_err(journal_error)?;
        }
        Ok(page)
    }

    pub async fn compare_append(&self, head: Lsn, bytes: Bytes) -> Result<bool> {
        self.shard
            .append_control_records(self.stream, head, vec![bytes], None)
            .await
    }
}
