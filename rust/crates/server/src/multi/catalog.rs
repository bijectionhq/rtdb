use std::{collections::BTreeMap, sync::Arc};

use rtdb_crypt::tokens::DeploymentErasureEvidence;
use rtdb_db::{DeploymentRetirement, MultiDatabase};
use rtdb_tx::transact::{Cell, Guard, Op, Outcome, Receipt, Row, Transact, Version, Window};
use rtdb_storage::cache::BufferPool;
use rtdb_types::{
    Anomaly, AnomalyCategory, EntityId, Result, StructFields, TableRef, Timestamp, Value, rtdb_v1::Basis,
};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use uuid::Uuid;

pub(super) struct Catalog {
    database: Mutex<MultiDatabase>,
    buffers: Arc<BufferPool>,
    incarnation: Uuid,
    peer: Option<Arc<super::peer::Peer>>,
}

#[derive(Clone)]
pub(super) struct Deployment {
    pub database: Uuid,
    pub status: Status,
    pub written: Basis,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Status {
    Reserved,
    Ready,
    Retiring(Retirement),
    Erased {
        retirement: Retirement,
        confirmed: Timestamp,
    },
}

impl Status {
    pub fn ready(&self) -> bool {
        matches!(self, Self::Ready)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Retirement {
    pub terminal: u64,
    pub generation: u64,
    pub destroy_after: Timestamp,
}

impl Catalog {
    pub(super) fn new(database: MultiDatabase, buffers: Arc<BufferPool>, peer: Option<Arc<super::peer::Peer>>) -> Self {
        let incarnation = Uuid::from_bytes(database.incarnation());
        Self {
            database: Mutex::new(database),
            buffers,
            incarnation,
            peer,
        }
    }

    pub(super) async fn apply_peer_write(
        &self,
        incarnation: [u8; 16],
        request: &Transact,
    ) -> Result<Receipt> {
        let [
            Op::Put {
                table: relation,
                rows,
                ..
            },
            suffix @ ..,
        ] = request.ops.as_slice()
        else {
            return Err(invalid_catalog());
        };
        if *self.incarnation.as_bytes() != incarnation
            || relation != &table()
            || rows.len() != 1
            || !request.otherwise.is_empty()
        {
            return Err(invalid_catalog());
        }
        match suffix {
            [] => (),
            [Op::Put {
                table,
                rows: reverse,
                if_absent: true,
            }] if table == &incarnations()
                && reverse.len() == 1
                && matches!(rows[0].cells.get("database"),
                    Some(Cell::Value(Value::Uuid(uuid))) if reverse[0].id == EntityId::Uuid(*uuid))
                && matches!((&rows[0].id, reverse[0].cells.get("deployment")),
                    (EntityId::String(name), Some(Cell::Value(Value::Utf8(owner)))) if name == owner) => (),
            _ => return Err(invalid_catalog()),
        }
        self.database.lock().await.transact(request).await
    }

    pub(super) fn deployment_id(&self, name: &str) -> Uuid {
        identity(b"deployment", self.incarnation, name)
    }

    pub(super) async fn tick(
        &self,
        live: &std::collections::BTreeSet<std::net::IpAddr>,
    ) -> Result<rtdb_db::Role> {
        self.database.lock().await.tick(live).await
    }

    pub(super) async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), rtdb_db::Role::Writer(_))
    }

    pub(super) async fn watch_applied(&self) -> rtdb_db::AppliedWatch {
        self.database.lock().await.watch_applied()
    }

    pub(super) async fn next_deadline(
        &self,
        live_nodes: &std::collections::BTreeSet<std::net::IpAddr>,
    ) -> Option<std::time::Duration> {
        self.database.lock().await.next_deadline(live_nodes)
    }

    pub(super) async fn read(&self) -> Result<BTreeMap<String, Deployment>> {
        read(&mut *self.database.lock().await, &self.buffers).await
    }

    pub(super) async fn read_deployment(&self, name: &str, database: Uuid) -> Result<Deployment> {
        let entries = read(&mut *self.database.lock().await, &self.buffers).await?;
        check_identity(entries.get(name).cloned().ok_or_else(conflict)?, database)
    }

    /// Selects a stable incarnation before any provisioner opens its data stream.
    pub(super) async fn reserve(&self, name: &str, database: Uuid) -> Result<Deployment> {
        if database.is_nil() || database == self.incarnation {
            return Err(Anomaly::incorrect(
                "rtdb/multi-catalog-identity",
                "The deployment must use a distinct, nonzero incarnation",
            ));
        }
        let mut control = self.database.lock().await;
        let entries = read(&mut control, &self.buffers).await?;
        if let Some(existing) = entries.get(name) {
            return check_identity(existing.clone(), database);
        }
        if entries.values().any(|entry| entry.database == database) {
            return Err(conflict());
        }
        write(self, &mut control, name, database, Status::Reserved, Version::Absent).await?;
        let selected = read(&mut control, &self.buffers)
            .await?
            .remove(name)
            .ok_or_else(conflict)?;
        check_identity(selected, database)
    }

    /// Called only after the provisioner observes the reserved stream and its key authority.
    pub(super) async fn mark_ready(&self, name: &str, database: Uuid) -> Result<()> {
        let mut control = self.database.lock().await;
        let selected = read(&mut control, &self.buffers)
            .await?
            .remove(name)
            .ok_or_else(invalid_catalog)?;
        let selected = check_identity(selected, database)?;
        match selected.status {
            Status::Ready => return Ok(()),
            Status::Reserved => (),
            _ => return Err(closed()),
        }
        write(
            self,
            &mut control,
            name,
            database,
            Status::Ready,
            Version::Written(selected.written),
        )
        .await?;
        let ready = read(&mut control, &self.buffers)
            .await?
            .remove(name)
            .ok_or_else(invalid_catalog)?;
        if check_identity(ready, database)?.status != Status::Ready {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) async fn mark_retiring(
        &self,
        name: &str,
        event: DeploymentRetirement,
        destroy_after: Timestamp,
    ) -> Result<Deployment> {
        let mut control = self.database.lock().await;
        let selected = check_identity(find(&mut control, &self.buffers, name).await?, event.incarnation)?;
        let retirement = Retirement {
            terminal: event.terminal.0,
            generation: event.generation,
            destroy_after,
        };
        if selected.status.ready() {
            write(
                self,
                &mut control,
                name,
                selected.database,
                Status::Retiring(retirement),
                Version::Written(selected.written),
            )
            .await?;
        }
        let selected = find(&mut control, &self.buffers, name).await?;
        match selected.status {
            Status::Retiring(prior)
            | Status::Erased {
                retirement: prior, ..
            } if prior == retirement => Ok(selected),
            _ => Err(conflict()),
        }
    }

    pub(super) async fn mark_erased(
        &self,
        name: &str,
        retirement: Retirement,
        confirmed: Timestamp,
    ) -> Result<Deployment> {
        let mut control = self.database.lock().await;
        let selected = find(&mut control, &self.buffers, name).await?;
        if selected.status == Status::Retiring(retirement) {
            write(
                self,
                &mut control,
                name,
                selected.database,
                Status::Erased {
                    retirement,
                    confirmed,
                },
                Version::Written(selected.written),
            )
            .await?;
        }
        let selected = find(&mut control, &self.buffers, name).await?;
        match selected.status {
            Status::Erased {
                retirement: prior, ..
            } if prior == retirement => Ok(selected),
            _ => Err(conflict()),
        }
    }

    pub(super) async fn erasure_evidence(
        &self,
        name: &str,
        selected: Deployment,
    ) -> Result<(Vec<u8>, Timestamp)> {
        let Status::Erased {
            retirement,
            confirmed,
        } = selected.status
        else {
            return Err(conflict());
        };
        let tokens = self.database.lock().await.token_authority();
        let proof = tokens
            .seal_deployment_erasure(DeploymentErasureEvidence {
                catalog_basis: selected.written,
                deployment: selected.database,
                name_sha256: Sha256::digest(name.as_bytes()).into(),
                terminal: retirement.terminal,
                generation: retirement.generation,
                unreadable_by: confirmed,
            })
            .await?;
        Ok((proof, confirmed))
    }
}

pub(super) fn identity(kind: &[u8], namespace: Uuid, name: &str) -> Uuid {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/multi/catalog/v1\0");
    hash.update((kind.len() as u64).to_be_bytes());
    hash.update(kind);
    hash.update(namespace.as_bytes());
    hash.update(name.as_bytes());
    let digest = hash.finalize();
    let mut bytes: [u8; 16] = digest[..16].try_into().expect("128-bit UUID");
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

async fn read(control: &mut MultiDatabase, buffers: &Arc<BufferPool>) -> Result<BTreeMap<String, Deployment>> {
    // `head_at` replays the journal before it answers; the uncapped head is what is wanted.
    let applied = control.head().cut();
    control.head_at(applied).await?;
    let head = control.head();
    let generation = control.generation().ok_or_else(invalid_catalog)?;
    let images = rtdb_node::serving::current_images(&head, buffers, &table()).await?;
    control.check_generation(generation).await?;
    let mut entries = BTreeMap::new();
    for (written, cells) in images {
        let Some(Value::Utf8(name)) = cells.get("_id") else {
            return Err(invalid_catalog());
        };
        entries.insert(name.clone(), decode_deployment(written, &cells)?);
    }
    Ok(entries)
}

fn decode_deployment(written: Basis, cells: &StructFields<Value>) -> Result<Deployment> {
    let (Some(Value::Uuid(database)), Some(Value::Bool(ready))) = (cells.get("database"), cells.get("ready")) else {
        return Err(invalid_catalog());
    };
    let status = decode_status(*ready, cells)?;
    let database = Uuid::from_bytes(*database);
    Ok(Deployment { database, status, written })
}

#[cfg(test)]
#[test]
fn an_unrecognized_catalog_state_cannot_decode_as_an_ordinary_deployment() {
    let database = [1; 16];
    for (ready, expected) in [(false, Status::Reserved), (true, Status::Ready)] {
        let mut cells = StructFields::from([
            ("_id".into(), Value::Utf8("deployment".into())),
            ("database".into(), Value::Uuid(database)),
            ("ready".into(), Value::Bool(ready)),
        ]);
        assert_eq!(decode_status(ready, &cells).unwrap(), expected);
        cells.insert("unknown_stage".into(), Value::Bool(true));
        assert!(decode_status(ready, &cells).is_err());
    }
}

async fn find(control: &mut MultiDatabase, buffers: &Arc<BufferPool>, name: &str) -> Result<Deployment> {
    read(control, buffers).await?.remove(name).ok_or_else(|| {
        Anomaly::new(
            AnomalyCategory::NotFound,
            "rtdb/unknown-deployment",
            "The deployment is absent from the ordered catalog",
        )
    })
}

fn decode_status(ready: bool, cells: &StructFields<Value>) -> Result<Status> {
    let retirement = match (
        cells.get("terminal"),
        cells.get("generation"),
        cells.get("destroy_after"),
    ) {
        (None, None, None) if cells.len() == 3 && cells.get("_id").is_some() => {
            return Ok(if ready {
                Status::Ready
            } else {
                Status::Reserved
            });
        }
        (Some(Value::U64(terminal)), Some(Value::U64(generation)), Some(Value::I64(after)))
            if !ready && *terminal > 0 && *generation > 0 =>
        {
            Retirement {
                terminal: *terminal,
                generation: *generation,
                destroy_after: Timestamp(*after),
            }
        }
        _ => return Err(invalid_catalog()),
    };
    match cells.get("confirmed") {
        None => Ok(Status::Retiring(retirement)),
        Some(Value::I64(confirmed)) if *confirmed >= retirement.destroy_after.0 => {
            Ok(Status::Erased {
                retirement,
                confirmed: Timestamp(*confirmed),
            })
        }
        _ => Err(invalid_catalog()),
    }
}

async fn write(
    catalog: &Catalog,
    control: &mut MultiDatabase,
    name: &str,
    database: Uuid,
    status: Status,
    expect: Version,
) -> Result<()> {
    let id = EntityId::String(name.into());
    let mut cells = StructFields::from([
        (
            "database".into(),
            Cell::Value(Value::Uuid(*database.as_bytes())),
        ),
        ("ready".into(), Cell::Value(Value::Bool(status.ready()))),
    ]);
    let phase = match status {
        Status::Reserved => b"reserve".to_vec(),
        Status::Ready => b"ready".to_vec(),
        Status::Retiring(retirement) => {
            add_retirement(&mut cells, retirement);
            b"retiring".to_vec()
        }
        Status::Erased {
            retirement,
            confirmed,
        } => {
            add_retirement(&mut cells, retirement);
            cells.insert("confirmed".into(), Cell::Value(Value::I64(confirmed.0)));
            [b"erased".as_slice(), &confirmed.0.to_be_bytes()].concat()
        }
    };
    let mut request = Transact {
        key: identity(&phase, database, name).as_bytes().to_vec(),
        require: Vec::new(),
        window: Window::default(),
        guards: vec![Guard::Version {
            table: table(),
            id: id.clone(),
            valid_at: None,
            expect,
        }],
        ops: vec![Op::Put {
            table: table(),
            rows: vec![Row {
                id,
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells,
            }],
            if_absent: false,
        }],
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None,
    };
    if expect == Version::Absent {
        // A second name could be admitted on another peer after its catalog
        // read. Reserve both identities in the same ordered decision.
        let id = EntityId::Uuid(*database.as_bytes());
        request.key = identity(&[b"claim-incarnation/".as_slice(), &phase].concat(), database, name)
            .as_bytes()
            .to_vec();
        request.guards.push(Guard::Version {
            table: incarnations(),
            id: id.clone(),
            valid_at: None,
            expect: Version::Absent,
        });
        request.ops.push(Op::Put {
            table: incarnations(),
            rows: vec![Row {
                id,
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([(
                    "deployment".into(),
                    Cell::Value(Value::Utf8(name.into())),
                )]),
            }],
            if_absent: true,
        });
    }
    let receipt = match &catalog.peer {
        Some(peer) => match peer.forward_catalog(catalog.incarnation, &request).await? {
            Some(receipt) => receipt,
            None => control.transact(&request).await?,
        },
        None => control.transact(&request).await?,
    };
    match receipt.outcome {
        Outcome::Then | Outcome::Otherwise { .. } => Ok(()),
        Outcome::StoreDenied | Outcome::StoreWriterClosed { .. } =>
            Err(Anomaly::fault("rtdb/catalog", "A catalog transaction cannot settle a private Store decision")),
        Outcome::Refused { error } => Err(error),
    }
}

fn add_retirement(cells: &mut StructFields<Cell>, retirement: Retirement) {
    cells.insert(
        "terminal".into(),
        Cell::Value(Value::U64(retirement.terminal)),
    );
    cells.insert(
        "generation".into(),
        Cell::Value(Value::U64(retirement.generation)),
    );
    cells.insert(
        "destroy_after".into(),
        Cell::Value(Value::I64(retirement.destroy_after.0)),
    );
}

pub(super) fn closed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::NotFound,
        "rtdb/deployment-retired",
        "The deployment has permanently closed admission",
    )
}

fn table() -> TableRef {
    TableRef::new("public", "deployments")
}

fn incarnations() -> TableRef {
    TableRef::new("public", "deployment_incarnations")
}

fn check_identity(entry: Deployment, database: Uuid) -> Result<Deployment> {
    if entry.database == database {
        Ok(entry)
    } else {
        Err(conflict())
    }
}

pub(super) fn conflict() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/multi-catalog-conflict",
        "The deployment name or incarnation is already assigned",
    )
}

fn invalid_catalog() -> Anomaly {
    Anomaly::fault(
        "rtdb/multi-catalog-record",
        "The ordered deployment catalog contains an invalid record",
    )
}
