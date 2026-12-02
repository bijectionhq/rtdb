use rtdb_fold::{digest::chain_seed, history::Delivery};
use rtdb_format::envelope::{lineage::LineageBootstrap, seal_header::SealCoordinate};
use rtdb_storage::log::{LogOffset, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result,
    kernel::{Digest, Entry, Framed, Header, Incarnation, Lineage, Pos, StoredEntry},
};

pub(super) struct ExpectedFork {
    stream: Digest,
    bootstrap: LineageBootstrap,
}

impl ExpectedFork {
    pub(super) fn new(child: Incarnation, stream: Digest, lineage: Lineage) -> Result<Self> {
        if lineage.predecessor.incarnation == child {
            return Err(invalid_genesis());
        }
        Ok(Self {
            stream,
            bootstrap: LineageBootstrap {
                prev: chain_seed(child),
                lineage,
            },
        })
    }

    pub(super) fn first_delivery<V>(&self, record: &StoredLogRecord) -> Result<Delivery<V>> {
        if record.record.metadata.offset != LogOffset(0)
            || !record.authenticated.is_some_and(|frame| {
                frame.header.stream == self.stream
                    && frame.header.coordinate == SealCoordinate::Lineage
            })
            || LineageBootstrap::decode(&record.record.payload)? != Some(self.bootstrap)
        {
            return Err(invalid_genesis());
        }
        Ok(Delivery::Admitted(Framed {
            at: Pos(1),
            header: Header {
                prev: self.bootstrap.prev,
                replay_from: None,
            },
            stored: StoredEntry {
                entry: Entry::Lineage(self.bootstrap.lineage),
                digest: record.digest,
            },
        }))
    }
}

fn invalid_genesis() -> Anomaly {
    Anomaly::fault(
        "rtdb.replication/fork-genesis",
        "The first replica record does not attest the expected fork origin",
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_format::envelope::seal_header::SealHeader;
    use rtdb_storage::log::{AuthenticatedFrame, LogMetadata, LogRecord};
    use rtdb_types::{Timestamp, kernel::Cut};

    use super::*;

    #[test]
    fn db_op_fork_genesis_binds_the_first_stored_record_to_the_child_and_parent() {
        let parent = Incarnation([1; 32]);
        let child = Incarnation([2; 32]);
        let stream = [3; 32];
        let lineage = Lineage {
            predecessor: Cut {
                incarnation: parent,
                through: Pos(10),
            },
            evidence: [4; 32],
        };
        let fork = ExpectedFork::new(child, stream, lineage).unwrap();
        let first = |bootstrap: LineageBootstrap, offset, stream| StoredLogRecord {
            record: LogRecord::new(
                LogMetadata {
                    offset: LogOffset(offset),
                    timestamp: Timestamp(10),
                },
                Bytes::copy_from_slice(&bootstrap.encode()),
            ),
            digest: [5; 32],
            authenticated: Some(AuthenticatedFrame {
                header: SealHeader {
                    stream,
                    coordinate: SealCoordinate::Lineage,
                },
                generation: 1,
            }),
        };
        let record = first(fork.bootstrap, 0, stream);
        let Delivery::Admitted(frame) = fork.first_delivery::<()>(&record).unwrap() else {
            panic!("the first lineage record must be admitted");
        };
        assert_eq!(frame.at, Pos(1));
        assert_eq!(frame.header.prev, chain_seed(child));
        assert_eq!(frame.stored.entry, Entry::Lineage(lineage));
        assert_eq!(frame.stored.digest, record.digest);

        let wrong_parent_root = LineageBootstrap {
            lineage: Lineage {
                evidence: [6; 32],
                ..lineage
            },
            ..fork.bootstrap
        };
        for invalid in [
            first(fork.bootstrap, 1, stream),
            first(fork.bootstrap, 0, [7; 32]),
            first(wrong_parent_root, 0, stream),
            StoredLogRecord {
                authenticated: None,
                ..record
            },
        ] {
            assert!(fork.first_delivery::<()>(&invalid).is_err());
        }
        assert!(ExpectedFork::new(parent, stream, lineage).is_err());
    }
}
