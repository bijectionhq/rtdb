use super::*;
use super::state::Rows;
use rtdb_index::fold_meta::CustodyReleasePhase;

pub const CUSTODY_RELEASE_NAMESPACE: [u8; 32] = *b"rtdb/v1/custody-release-receipt\0";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyWriterFence {
    pub table: TableRef,
    pub id: EntityId,
    pub valid_at: Timestamp,
    pub written: Basis,
}

impl CustodyWriterFence {
    /// Whether the writer's row still carries the fenced write, at its valid time and now.
    pub fn matches(&self, state: &TransactState, set: &db_writer::ReadSet, now: Timestamp) -> Result<Lookup<bool>> {
        let reads = db_writer::Reads::new(set, state.head());
        let view = state::View { head: state.head(), cut: state.cut(), reads: &reads, pending: false };
        let result = self.check(&view, now);
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
        result.map(Lookup::Found)
    }

    /// The read [`Self::matches`] makes, in the database `lineage_keys` keys.
    pub fn read_key(&self, lineage_keys: &rtdb_types::LineageKeys) -> db_writer::ReadKey { db_writer::point(lineage_keys, &self.table, &self.id) }

    pub(super) fn check(&self, rows: &dyn Rows, now: Timestamp) -> Result<bool> {
        let current = now.max(rows.head().system_time);
        for valid_at in [self.valid_at, current] {
            if rows.row(&self.table, &self.id, valid_at)?.and_then(|row| row.written()) != Some(self.written) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn check_requirement(requirement: &Guard, rows: &dyn Rows, now: Timestamp) -> Result<bool> {
        let Guard::Version { table, id, valid_at: Some(valid_at), expect: Version::Written(written) } = requirement else {
            return Ok(false);
        };
        Self { table: table.clone(), id: id.clone(), valid_at: *valid_at, written: *written }.check(rows, now)
    }

    pub fn authenticates(&self, requirement: &Guard) -> bool {
        matches!(requirement, Guard::Version { table, id, valid_at: Some(valid_at), expect: Version::Written(written) }
            if table == &self.table && id == &self.id
                && *valid_at == self.valid_at && *written == self.written)
    }

    fn requirement(&self) -> Guard {
        Guard::Version {
            table: self.table.clone(),
            id: self.id.clone(),
            valid_at: Some(self.valid_at),
            expect: Version::Written(self.written),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedCustodyRelease {
    pub release: CustodyRelease,
    pub writer: CustodyWriterFence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedCustodyAdmission {
    pub admission: CustodyResponseAdmission,
    pub writer: CustodyWriterFence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum TrustedCustodyCommand {
    Phase(TrustedCustodyRelease),
    Admit(TrustedCustodyAdmission),
}

impl TrustedCustodyCommand {
    pub fn into_request(self) -> Result<Transact> {
        Ok(match self {
            Self::Phase(command) => command.into_request(),
            Self::Admit(command) => {
                let key = command.admission.part_key()?.to_vec();
                request(key, Op::AdmitCustodyResponse(command.admission), command.writer)
            }
        })
    }
}

impl TrustedCustodyRelease {
    pub fn into_request(self) -> Transact {
        let discriminator = match self.release.phase {
            CustodyReleasePhase::Private => 0,
            CustodyReleasePhase::Promoted => 1,
            CustodyReleasePhase::Cancelled => 2,
            CustodyReleasePhase::Disposed { .. } => 3,
        };
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/custody-response-phase\0");
        hash.update(self.release.registration.attempt());
        hash.update([discriminator]);
        request(hash.finalize().to_vec(), Op::CustodyRelease(self.release), self.writer)
    }
}

fn request(key: Vec<u8>, op: Op, writer: CustodyWriterFence) -> Transact {
    Transact {
        key,
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: vec![op],
        otherwise: Vec::new(),
        requires: vec![writer.requirement()],
        custody_request_digest: None,
        request_memory: None,
    }
}
