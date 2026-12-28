//! Database identity on a shared cell ingress connection.

use prost::Message;
use rtdb_storage_encoding::coord::DatabaseId;
use tonic::{Request, Status, metadata::{MetadataMap, MetadataValue}};

use crate::{gateway::v1, pool_rule::{self, SoleHeaderFault}};

pub const DATABASE_TARGET_HEADER: &str = "x-rtdb-database-target-bin";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatabaseTarget {
    pub database: DatabaseId,
    /// The route generation of the last move the caller observed.
    pub told: Option<u64>,
}

pub fn target_database<T>(request: &mut Request<T>, target: DatabaseTarget) {
    let message = v1::DatabaseTarget {
        database_id: target.database.0.to_vec(),
        route_generation: target.told,
    };
    request.metadata_mut().insert_bin(DATABASE_TARGET_HEADER, MetadataValue::from_bytes(&message.encode_to_vec()));
}

/// Consume a single, unambiguous selector. The node still receives the database name of a Flight session.
pub fn take_database_target(metadata: &mut MetadataMap) -> Result<Option<DatabaseTarget>, Status> {
    let invalid = || Status::invalid_argument("Invalid target database metadata");
    let values = metadata.get_all_bin(DATABASE_TARGET_HEADER);
    let mut values = values.iter();
    let value = match pool_rule::check_sole_header(values.next(), values.next()) {
        Ok(value) => value,
        Err(SoleHeaderFault::Missing) => return Ok(None),
        Err(SoleHeaderFault::Duplicate) => return Err(invalid()),
    };
    let bytes = value.to_bytes().map_err(|_| invalid())?;
    let message = v1::DatabaseTarget::decode(bytes.clone()).map_err(|_| invalid())?;
    // Prost otherwise accepts unknown fields and silently keeps the last repeated identity.
    if message.encode_to_vec().as_slice() != bytes.as_ref() { return Err(invalid()); }
    let database = DatabaseId(crate::admission_rule::exact_bytes(&message.database_id).ok_or_else(invalid)?);
    metadata.remove_bin(DATABASE_TARGET_HEADER);
    Ok(Some(DatabaseTarget { database, told: message.route_generation }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_database_and_its_generation_are_consumed_once() {
        let mut request = Request::new(());
        for told in [None, Some(0), Some(u64::MAX)] {
            let target = DatabaseTarget { database: DatabaseId([7; 16]), told };
            target_database(&mut request, target);
            assert_eq!(take_database_target(request.metadata_mut()).unwrap(), Some(target));
            assert_eq!(take_database_target(request.metadata_mut()).unwrap(), None);
        }
    }

    #[test]
    fn malformed_or_ambiguous_database_selectors_are_refused() {
        let encoded = |width| v1::DatabaseTarget { database_id: vec![7; width], route_generation: None }.encode_to_vec();
        let refused = |metadata: &mut MetadataMap| {
            assert_eq!(take_database_target(metadata).unwrap_err().code(), tonic::Code::InvalidArgument);
            assert!(metadata.get_bin(DATABASE_TARGET_HEADER).is_some());
        };
        let mut metadata = MetadataMap::new();
        for bytes in [
            vec![], encoded(15), encoded(17), [encoded(16), encoded(16)].concat(),
            [encoded(16), vec![0x10]].concat(), [encoded(16), vec![0x18, 1]].concat(),
        ] {
            metadata.insert_bin(DATABASE_TARGET_HEADER, MetadataValue::from_bytes(&bytes));
            refused(&mut metadata);
        }
        let value = MetadataValue::from_bytes(&encoded(16));
        metadata.insert_bin(DATABASE_TARGET_HEADER, value.clone());
        metadata.append_bin(DATABASE_TARGET_HEADER, value);
        refused(&mut metadata);
    }
}
