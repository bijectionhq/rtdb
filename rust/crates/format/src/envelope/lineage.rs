use {rtdb_value::{error::Result, coord::Version}, rtdb_budget::kernel::{Cut, Digest, DatabaseId, ForkEdge}};

use crate::RTDB_EXTENSION_LOG_HEADER;

const PREFIX: [u8; 3] = [RTDB_EXTENSION_LOG_HEADER, 0, 3];
const ENCODED_LEN: usize = PREFIX.len() + 3 * size_of::<Digest>() + size_of::<u64>();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LineageBootstrap {
    pub prev: Digest,
    pub lineage: ForkEdge,
}

impl LineageBootstrap {
    pub fn encode(self) -> [u8; ENCODED_LEN] {
        let mut bytes = [0; ENCODED_LEN];
        let mut output = bytes.as_mut_slice();
        use bytes::BufMut;

        output.put_slice(&PREFIX);
        output.put_slice(&self.prev);
        output.put_slice(&self.lineage.predecessor.database_id.0);
        output.put_u64(self.lineage.predecessor.through.0);
        output.put_slice(&self.lineage.evidence);
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Option<Self>> {
        let Some(body) = bytes.strip_prefix(&PREFIX) else {
            return Ok(None);
        };
        let invalid = || super::invalid("Invalid lineage bootstrap length");
        let (prev, body) = body.split_first_chunk().ok_or_else(invalid)?;
        let (database_id, body) = body.split_first_chunk().ok_or_else(invalid)?;
        let (through, evidence) = body.split_first_chunk().ok_or_else(invalid)?;
        Ok(Some(Self {
            prev: *prev,
            lineage: ForkEdge {
                predecessor: Cut {
                    database_id: DatabaseId(*database_id),
                    through: Version(u64::from_be_bytes(*through)),
                },
                evidence: evidence.try_into().map_err(|_| invalid())?,
            },
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_lineage_bootstrap_fixes_the_predecessor_and_evidence() {
        let bootstrap = LineageBootstrap {
            prev: [7; 32],
            lineage: ForkEdge {
                predecessor: Cut {
                    database_id: DatabaseId([4; 32]),
                    through: Version(0x0012_3456_7890_abcd),
                },
                evidence: [9; 32],
            },
        };
        let wire = bootstrap.encode();
        assert_eq!(LineageBootstrap::decode(&wire).unwrap(), Some(bootstrap));
        assert!(super::super::chained::decode_header(&wire).is_err());
        assert!(
            super::super::barrier::Barrier::decode(&wire)
                .unwrap()
                .is_none()
        );
        for end in PREFIX.len()..wire.len() {
            assert!(LineageBootstrap::decode(&wire[..end]).is_err());
        }
        let mut extended = wire.to_vec();
        extended.push(0);
        assert!(LineageBootstrap::decode(&extended).is_err());
    }
}
