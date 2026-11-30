use std::{path::Path, time::Duration};

use bytes::Bytes;
use rtdb_stream_journal::{HistoryInclusion, Lsn, Page, StreamId};
use rtdb_types::{Anomaly, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    Access, ActivationAuthority, ActivationProfile, BindingKey, ConnectedShard, JournalFile, Shard,
    configuration, journal_error, shards,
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
        let index = role_shard(authority, cell, shards.len());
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

    pub async fn proof(&self, at: Lsn, through: Lsn) -> Result<HistoryInclusion> {
        self.shard
            .journal
            .inclusion(self.stream, at, through)
            .await
            .map_err(journal_error)?
            .ok_or_else(configuration)
    }
}

impl ActivationAuthority {
    /// Validates two ordered role records against the bound stream of this cell.
    pub async fn verify_writer_retirement_records(
        &self,
        moved: (&[u8], &[u8]),
        completed: (&[u8], &[u8]),
    ) -> Result<()> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        let index = role_shard(self.identity, cell, self.shards.len());
        let shard = self.shards[index].connect(Access::Reader).await?;
        let key = BindingKey::WriterRetirement {
            authority: self.identity,
            cell,
        };
        let stream = shard.root.lookup(&key).await?.ok_or_else(configuration)?;
        let anchor = shard.journal.anchor().ok_or_else(configuration)?;
        let verify = |(record, inclusion): (&[u8], &[u8])| {
            let inclusion = HistoryInclusion::from_bytes(inclusion).map_err(|_| invalid_proof())?;
            let verified = inclusion.verify(anchor).map_err(|_| invalid_proof())?;
            let hash: [u8; 32] = Sha256::digest(record).into();
            if verified.stream != stream || verified.payload_sha256 != hash {
                return Err(invalid_proof());
            }
            Ok((verified.at, inclusion.cut()))
        };
        let (moved_at, first) = verify(moved)?;
        let (completed_at, terminal) = verify(completed)?;
        if moved_at >= completed_at
            || terminal.end() != completed_at
            || !first.same_prefix(&terminal)
        {
            return Err(invalid_proof());
        }
        Ok(())
    }
}

fn role_shard(authority: Uuid, cell: Uuid, shards: usize) -> usize {
    shards::select(authority, &format!("~writer-retirement/{cell}"), shards)
}

fn invalid_proof() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.multi/writer-retirement-proof",
        "The signed role proof does not bind the exact holding and terminal receipt",
    )
}
