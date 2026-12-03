//! The writer on the head register: `open_writer`, `park_cold`, the cold restore and the fork root.

use rtdb_stream_journal::log::{DbId, Head, Log, Next, Versioned, WriterKey, memory::{MemoryLog, MemoryLogHandle}};

use super::*;
use crate::multi::{Won, roots::{ColdImage, ColdRoot}};

const KEY: WriterKey = WriterKey([1; 32]);

fn db() -> DbId { DbId(DATABASE) }

/// A database born `Cold { empty }` in `log`.
async fn born(log: &MemoryLog) -> (MemoryLogHandle, Versioned) {
    let handle = log.as_writer(KEY);
    let empty = ColdImage::of(&ColdRoot::Empty).unwrap();
    let head = handle.create(db(), empty.root).await.unwrap();
    (handle, head)
}

/// Wakes the database from `cold` and returns its seated writer.
async fn wake(cell: &Cell, handle: &MemoryLogHandle, cold: Versioned) -> MultiDatabase {
    let Head::Cold { root, through } = cold.head.clone() else { panic!("a wake starts from a Cold head") };
    let won = handle.seal(db(), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let Head::Hot { segment, .. } = won.head else { panic!("the wake installs a Hot head") };
    let mut database = residence(cell).await;
    database.open_writer(Won {
        log: Arc::new(handle.clone()), db: db(), version: won.version, segment, root: ColdImage { root, through }, tail: Vec::new(),
    }).await.unwrap();
    database
}

async fn residence(cell: &Cell) -> MultiDatabase {
    let log = cell.log(DATABASE).await;
    cell.storage.residence(DATABASE, log, Epoch(0), rtdb_identity::NodeKey::generate().unwrap().signer()).await.unwrap()
}

#[tokio::test]
async fn a_writer_appends_nothing_until_the_head_names_its_segment() {
    let cell = Cell::new();
    let log = MemoryLog::default();
    let (handle, cold) = born(&log).await;
    let won = handle.seal(db(), cold.version, Next::Hot { writer: KEY }).await.unwrap();
    let Head::Hot { segment, .. } = won.head else { panic!("the wake installs a Hot head") };
    let stale = Won {
        log: Arc::new(handle.clone()), db: db(), version: cold.version, segment,
        root: ColdImage::of(&ColdRoot::Empty).unwrap(), tail: Vec::new(),
    };
    let mut database = residence(&cell).await;
    assert_eq!(database.open_writer(stale.clone()).await.unwrap_err().code, "rtdb/no-writer",
        "a version the head has moved past is not this writer's CAS");

    database.open_writer(Won { version: won.version, ..stale }).await.unwrap();
    let receipt = database.transact(&put(1, 1, "awake")).await.unwrap();
    let query = handle.query(segment).await.unwrap();
    assert!(query.commit.0 >= receipt.basis.position(), "the write is in the writer's own segment");
}
