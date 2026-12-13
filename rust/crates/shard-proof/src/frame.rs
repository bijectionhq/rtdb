//! The one admission of a placed database's signed frame for a decision (SHARD review 2 §2).
//!
//! A shard decision that reads a frame's version or committed time takes it from an [`AdmittedFrame`], whose only
//! constructor authenticates the frame under its Exact seal. An owner database's frames and a Mark judge are critical
//! placed frames, so this crate, not the base frame codec, is the authority that opens them for a decision.

use logkeeper_contract::Lsn;
use rtdb_history::certificate::{Invalid, SealedFrame};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

/// A frame authenticated under its Exact seal, with what a decision may read from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmittedFrame {
    at: Lsn,
    version: Version,
    time: Option<Timestamp>,
}

impl AdmittedFrame {
    /// The frame's log position in its database.
    pub fn at(&self) -> Lsn { self.at }

    /// The database version the frame commits.
    pub fn version(&self) -> Version { self.version }

    /// The committed time its sealed header carries, if any.
    pub fn time(&self) -> Option<Timestamp> { self.time }
}

/// Authenticates `frame` under its Exact seal and opens its decision coordinates. A frame that fails its seal or does not
/// open is refused typed (`rtdb.shard/certificate-invalid`) before any decision reads it.
pub fn admit_for_decision(frame: &SealedFrame) -> Result<AdmittedFrame> {
    let opened = frame.open().map_err(Invalid::anomaly)?;
    Ok(AdmittedFrame { at: Lsn(opened.at), version: Version(opened.version), time: opened.header.system_time() })
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{
        BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Member, NodeId, PlainBatch, PoolId, Predecessor, SegmentGenesis,
        Signer, Zone, chain_base, plain_root,
    };
    use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameOpening, FrameStream};

    use super::*;

    // Fixture guessed from `rtdb_history::certificate::tests` (`genesis`, `sealed`, `header`); unrun (VERIFY-DEBT).
    fn sealed(at: u64, version: u64, time: ContinuingTime) -> SealedFrame {
        let signer = Signer::from_seed(&[1; 32]);
        let genesis = SegmentGenesis {
            format: LOG_FORMAT,
            db: DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new(logkeeper_contract::DomainId::new("domain").unwrap(), logkeeper_contract::PoolName::new("pool").unwrap()), db: DbId(1) },
            feed_key: FeedKey::for_database(DbId(1)),
            writer: [1; 32],
            writer_node: NodeId(1),
            segment_key: signer.public_key(),
            base: Lsn(1),
            predecessor: Predecessor::Empty,
            members: (1..=3).map(|n| Member { keeper: KeeperId(n), zone: Zone::new(format!("euw1-az{n}")).unwrap() }).collect(),
            masking_base: Lsn(0),
            nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS), time_floor: 0,
        };
        let header = ContinuingHeader {
            segment: genesis.id(), idle_rounds: Vec::new(), tenancy: None, time,
            coordinates: FrameCoordinates { stream: FrameStream::Home, offset: version as i64 - at as i64, ordinal: 0 },
            digest: [version as u8; 32], placed: true, commitment: None,
        };
        let opening = FrameOpening { header: FrameHeader::Continuing(header), record_leaf: [at as u8; 32] };
        let commit = opening.commitment().unwrap();
        let root = plain_root(Lsn(at), [commit].into_iter()).unwrap();
        let chain = chain_base(genesis.id());
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(at), Lsn(at - 1), chain, chain, root, Lsn(at));
        let path = PlainBatch { seal, commits: vec![commit] }.path(Lsn(at)).unwrap();
        SealedFrame { genesis, seal, opening, path }
    }

    #[test]
    fn an_admitted_frame_opens_its_sealed_position_version_and_time() {
        let frame = sealed(4, 9, ContinuingTime::Committed(Timestamp(7)));
        let admitted = admit_for_decision(&frame).unwrap();
        assert_eq!((admitted.at(), admitted.version(), admitted.time()), (Lsn(4), Version(9), Some(Timestamp(7))));
    }

    #[test]
    fn a_frame_outside_its_seal_is_refused_before_a_decision_reads_it() {
        let mut frame = sealed(4, 9, ContinuingTime::Untimed);
        frame.opening.record_leaf = [0xee; 32];
        assert_eq!(admit_for_decision(&frame).unwrap_err().code, rtdb_history::errors::CERTIFICATE_INVALID);
    }
}
