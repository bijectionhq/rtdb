//! A family root's open legal-hold fence. It contains selectors, never row images.

use super::*;
use rtdb_value::error::{BusyKind, Kind};

const FORMAT: u8 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldFence {
    id: [u8; 32],
    writer_epoch: u64,
    captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    fence: HoldFence,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
enum Phase {
    Capturing { births: BTreeSet<Uuid> },
    Captured { members: BTreeSet<Uuid> },
}

impl HoldFence {
    pub fn new(
        id: [u8; 32],
        writer_epoch: u64,
        captures: BTreeSet<(Vec<u8>, BTreeSet<[u8; 32]>)>,
    ) -> Self {
        Self {
            id,
            writer_epoch,
            captures,
        }
    }

    /// The successor may settle once its keeper fence fixes the old writer's terminal outcome.
    pub async fn previous_writer(
        store: &UnitStore,
        root: Uuid,
        epoch: u64,
    ) -> Result<Option<Self>> {
        Ok(read(store, &key(root)?)
            .await?
            .map(|(record, _)| record.fence)
            .filter(|fence| fence.writer_epoch < epoch))
    }

    /// Commits the fence before any member cut is read. An identical request can resume it.
    pub async fn open(&self, store: &UnitStore, root: Uuid) -> Result<()> {
        let key = key(root)?;
        let record = Record {
            fence: self.clone(),
            phase: Phase::Capturing {
                births: BTreeSet::new(),
            },
        };
        match store.create(&key, encode(&record)?).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => match read(store, &key).await? {
                Some((held, _)) if held.fence == *self => Ok(()),
                _ => Err(fenced()),
            },
        }
    }

    /// Commits the capture boundary. Every birth admitted while it was open must be in the protected cut.
    pub async fn seal_capture(
        &self,
        store: &UnitStore,
        root: Uuid,
        members: &BTreeSet<Uuid>,
    ) -> Result<()> {
        let key = key(root)?;
        loop {
            let Some((mut held, tag)) = read(store, &key).await? else {
                return Err(fenced());
            };
            if held.fence != *self {
                return Err(fenced());
            }
            match &held.phase {
                Phase::Captured { members: captured } => {
                    return if captured.is_subset(members) {
                        Ok(())
                    } else {
                        Err(fenced())
                    };
                }
                Phase::Capturing { births } if !births.is_subset(members) => return Err(fenced()),
                Phase::Capturing { .. } => {
                    held.phase = Phase::Captured {
                        members: members.clone(),
                    }
                }
            }
            if matches!(
                store.replace(&key, &tag, encode(&held)?).await?,
                ReplaceOutcome::Replaced(_)
            ) {
                return Ok(());
            }
        }
    }

    /// Removes only this request's fence, after the mask publication or a definite refusal.
    pub async fn close(&self, store: &UnitStore, root: Uuid) -> Result<()> {
        let key = key(root)?;
        loop {
            let Some((held, tag)) = read(store, &key).await? else {
                return Ok(());
            };
            if held.fence != *self {
                return Err(fenced());
            }
            if store.delete_tagged(&key, &tag).await? {
                return Ok(());
            }
        }
    }
}

fn key(root: Uuid) -> Result<ObjectKey> {
    Ok(
        Passthrough::register_entry(Register::Lineage, &format!("{}/hold-fence", root.simple()))?
            .key()
            .clone(),
    )
}

fn encode(record: &Record) -> Result<Bytes> {
    Ok(framed(
        FORMAT,
        &serde_json::to_vec(record).map_err(|_| malformed())?,
    ))
}

async fn read(store: &UnitStore, key: &ObjectKey) -> Result<Option<(Record, Tag)>> {
    let Some((bytes, tag)) = store.get_tagged(key).await? else {
        return Ok(None);
    };
    let body = unframed(
        &bytes,
        FORMAT,
        crate::errors::LINEAGE_MANIFEST_FORMAT,
        "A family hold fence",
    )?;
    let fence = serde_json::from_slice(body).map_err(|_| malformed())?;
    Ok(Some((fence, tag)))
}

/// Registers a birth's capture obligation after its family link is visible and before publishing its head.
pub async fn admit_birth(store: &UnitStore, root: Uuid, child: Uuid) -> Result<()> {
    let key = key(root)?;
    loop {
        let Some((mut held, tag)) = read(store, &key).await? else {
            return Ok(());
        };
        match &mut held.phase {
            Phase::Captured { members } => {
                return if members.contains(&child) {
                    Ok(())
                } else {
                    Err(fenced())
                };
            }
            Phase::Capturing { births } => {
                if !births.insert(child) {
                    return Ok(());
                }
            }
        }
        if matches!(
            store.replace(&key, &tag, encode(&held)?).await?,
            ReplaceOutcome::Replaced(_)
        ) {
            return Ok(());
        }
    }
}

pub fn fenced() -> Anomaly {
    Anomaly::from_code(
        Kind::Busy(BusyKind::ErasureFenced).code(),
        "A family legal-hold fence blocks the operation",
    )
}

pub async fn require_unfenced(store: &UnitStore, root: Uuid) -> Result<()> {
    if read(store, &key(root)?).await?.is_some() {
        return Err(fenced());
    }
    Ok(())
}
