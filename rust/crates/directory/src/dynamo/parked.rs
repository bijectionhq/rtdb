use std::num::NonZeroU64;

use prost::Message;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use crate::{CompletedApplicationCheckpoint, DeploymentRecord, Lifecycle, RecoveryStandby, RegionalPlacement, ServingResidence, StorageNamespaces, Version};

const WIRE_VERSION: u8 = 7;

#[derive(Clone, PartialEq, Message)]
struct ParkedDeployment {
    #[prost(string, tag = "1")]
    org: String,
    #[prost(uint64, optional, tag = "2")]
    install_attempt: Option<u64>,
    #[prost(uint64, tag = "3")]
    incarnation: u64,
    #[prost(sint64, tag = "4")]
    created_at_ms: i64,
    #[prost(uint32, tag = "6")]
    activation_crashes: u32,
    #[prost(bytes = "vec", tag = "7")]
    storage_namespaces: Vec<u8>,
    #[prost(bool, tag = "8")]
    quarantined: bool,
    #[prost(string, optional, tag = "9")]
    engine_pin: Option<String>,
    #[prost(message, optional, tag = "10")]
    completed_application_checkpoint: Option<PackedApplicationCheckpoint>,
    #[prost(uint64, optional, tag = "11")]
    application_checkpoint_recovery_revision: Option<u64>,
    #[prost(message, optional, tag = "12")]
    regional_placement: Option<PackedRegionalPlacement>,
    #[prost(message, optional, tag = "13")]
    recovery_standby: Option<PackedRecoveryStandby>,
    #[prost(message, optional, tag = "14")]
    serving_residences: Option<PackedServingResidences>,
}

#[derive(Clone, PartialEq, Message)]
struct PackedServingResidences {
    #[prost(message, repeated, tag = "1")]
    entries: Vec<PackedServingResidence>,
}

#[derive(Clone, PartialEq, Message)]
struct PackedServingResidence {
    #[prost(bytes = "vec", tag = "1")]
    instance: Vec<u8>,
    #[prost(string, tag = "2")]
    control_address: String,
}

#[derive(Clone, PartialEq, Message)]
struct PackedRegionalPlacement {
    #[prost(uint64, tag = "1")]
    epoch: u64,
    #[prost(bytes = "vec", tag = "2")]
    operation: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct PackedRecoveryStandby {
    #[prost(uint64, tag = "1")]
    selection: u64,
    #[prost(bytes = "vec", tag = "2")]
    operation: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct PackedApplicationCheckpoint {
    #[prost(uint64, tag = "1")]
    incarnation: u64,
    #[prost(uint64, tag = "2")]
    epoch: u64,
    #[prost(bytes = "vec", tag = "3")]
    namespaces: Vec<u8>,
}

pub(super) fn encode(record: &DeploymentRecord) -> Option<Vec<u8>> {
    let DeploymentRecord {
        id: _, name: _, org, install_attempt, regional_placement, recovery_standby, slot_generation, lifecycle, epoch: _, holder, resident_idle,
        activation_crashes, created_at_ms, placement_move, writer_handoff_pin, storage_namespaces,
        engine_pin, disposal, application_retirement_requested, completed_application_checkpoint,
        application_checkpoint_recovery_revision, serving_residences, recovery_enrollment_closed, version: _,
    } = record;
    if holder.is_some() || resident_idle.is_some() || placement_move.is_some() || writer_handoff_pin.is_some() || disposal.is_some()
        || *application_retirement_requested || *recovery_enrollment_closed || !matches!(lifecycle, Lifecycle::Live | Lifecycle::Quarantined)
    {
        return None;
    }
    let packed = ParkedDeployment {
        org: org.clone(),
        install_attempt: install_attempt.map(NonZeroU64::get),
        incarnation: *slot_generation,
        created_at_ms: *created_at_ms,
        activation_crashes: *activation_crashes,
        storage_namespaces: storage_namespaces.map_or_else(Vec::new, encode_namespaces),
        quarantined: *lifecycle == Lifecycle::Quarantined,
        engine_pin: engine_pin.clone(),
        completed_application_checkpoint: completed_application_checkpoint.map(|completed| PackedApplicationCheckpoint {
            incarnation: completed.incarnation,
            epoch: completed.epoch,
            namespaces: encode_namespaces(completed.namespaces),
        }),
        application_checkpoint_recovery_revision: *application_checkpoint_recovery_revision,
        regional_placement: regional_placement.map(|placement| PackedRegionalPlacement {
            epoch: placement.epoch.get(), operation: placement.operation.as_bytes().to_vec(),
        }),
        recovery_standby: recovery_standby.map(|standby| PackedRecoveryStandby {
            selection: standby.selection.get(), operation: standby.operation.as_bytes().to_vec(),
        }),
        serving_residences: serving_residences.as_ref().map(|residences| PackedServingResidences {
            entries: residences.iter().map(|residence| PackedServingResidence {
                instance: residence.instance.as_bytes().to_vec(),
                control_address: residence.control_address.clone(),
            }).collect(),
        }),
    };
    let mut encoded = Vec::with_capacity(1 + packed.encoded_len());
    encoded.push(WIRE_VERSION);
    packed.encode(&mut encoded).expect("a sized in-memory buffer accepts the record");
    Some(encoded)
}

fn encode_namespaces(namespaces: StorageNamespaces) -> Vec<u8> {
    let mut bytes = namespaces.objects.as_bytes().to_vec();
    bytes.extend_from_slice(&namespaces.keys);
    bytes
}

fn decode_namespaces(bytes: &[u8]) -> Result<StorageNamespaces> {
    let (objects, keys) = bytes.split_first_chunk::<16>().ok_or_else(|| invalid("Invalid object namespace identifier"))?;
    Ok(StorageNamespaces {
        objects: Uuid::from_bytes(*objects),
        keys: keys.try_into().map_err(|_| invalid("Invalid key namespace identifier"))?,
    })
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.directory/parked-record", message)
}

pub(super) fn decode(bytes: &[u8], id: &str, name: &str, epoch: u64, version: Version) -> Result<DeploymentRecord> {
    let Some((&WIRE_VERSION, body)) = bytes.split_first() else {
        return Err(invalid("Unknown parked record version"));
    };
    let packed = ParkedDeployment::decode(body).map_err(|error| invalid(error.to_string()))?;
    if packed.encode_to_vec().as_slice() != body {
        return Err(invalid("The parked deployment record is not canonical"));
    }
    let storage_namespaces = if packed.storage_namespaces.is_empty() {
        None
    } else {
        Some(decode_namespaces(&packed.storage_namespaces)?)
    };
    let completed_application_checkpoint = packed.completed_application_checkpoint.map(|completed| {
        Ok(CompletedApplicationCheckpoint {
            incarnation: completed.incarnation,
            epoch: completed.epoch,
            namespaces: decode_namespaces(&completed.namespaces)?,
        })
    }).transpose()?;
    Ok(DeploymentRecord {
        id: id.to_owned(),
        name: name.to_owned(),
        org: packed.org,
        install_attempt: packed.install_attempt.map(|attempt| NonZeroU64::new(attempt)
            .ok_or_else(|| invalid("A regional installation needs a nonzero attempt"))).transpose()?,
        regional_placement: packed.regional_placement.map(|placement| -> Result<RegionalPlacement> {
            let epoch = NonZeroU64::new(placement.epoch).ok_or_else(|| invalid("A regional placement needs a nonzero epoch"))?;
            let operation = Uuid::from_slice(&placement.operation).ok().filter(|id| !id.is_nil())
                .ok_or_else(|| invalid("A regional placement requires the operation identifier"))?;
            Ok(RegionalPlacement { epoch, operation })
        }).transpose()?,
        recovery_standby: packed.recovery_standby.map(|standby| -> Result<RecoveryStandby> {
            let selection = NonZeroU64::new(standby.selection).ok_or_else(|| invalid("A recovery standby needs a nonzero selection"))?;
            let operation = Uuid::from_slice(&standby.operation).ok().filter(|id| !id.is_nil())
                .ok_or_else(|| invalid("A recovery standby requires the operation identifier"))?;
            Ok(RecoveryStandby { selection, operation })
        }).transpose()?,
        serving_residences: packed.serving_residences.map(|residences| {
            residences.entries.into_iter().map(|residence| {
                let instance = Uuid::from_slice(&residence.instance).ok().filter(|id| !id.is_nil())
                    .ok_or_else(|| invalid("A serving residence requires its instance identifier"))?;
                Ok(ServingResidence { instance, control_address: residence.control_address })
            }).collect::<Result<Vec<_>>>()
        }).transpose()?,
        recovery_enrollment_closed: false,
        slot_generation: packed.incarnation,
        lifecycle: if packed.quarantined { Lifecycle::Quarantined } else { Lifecycle::Live },
        epoch,
        holder: None,
        resident_idle: None,
        activation_crashes: packed.activation_crashes,
        created_at_ms: packed.created_at_ms,
        placement_move: None,
        writer_handoff_pin: None,
        storage_namespaces,
        engine_pin: packed.engine_pin,
        disposal: None,
        application_retirement_requested: false,
        completed_application_checkpoint,
        application_checkpoint_recovery_revision: packed.application_checkpoint_recovery_revision,
        version,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parking_keeps_an_empty_census_distinct_from_an_unknown_one() {
        let mut record = DeploymentRecord::new("shop", "acme", 1_000);
        for census in [None, Some(Vec::new()), Some(vec![ServingResidence {
            instance: Uuid::new_v4(),
            control_address: "127.0.0.1:8080".into(),
        }])] {
            record.serving_residences = census;
            let bytes = encode(&record).unwrap();
            let restored = decode(&bytes, &record.id, &record.name, record.epoch, record.version).unwrap();
            assert_eq!(restored.serving_residences, record.serving_residences);
        }
    }

    #[test]
    fn parking_preserves_the_native_installation_and_checkpoint() {
        let mut record = DeploymentRecord::new("shop", "acme", 1_000);
        record.install_attempt = NonZeroU64::new(8);
        record.recovery_standby = Some(RecoveryStandby { selection: NonZeroU64::new(17).unwrap(), operation: Uuid::new_v4() });
        record.engine_pin = Some("rtdb-2026.11.2".into());
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [23; 32] };
        record.storage_namespaces = Some(namespaces);
        record.completed_application_checkpoint = Some(CompletedApplicationCheckpoint {
            incarnation: record.slot_generation, epoch: record.epoch, namespaces,
        });
        record.application_checkpoint_recovery_revision = Some(9);
        let mut bytes = encode(&record).unwrap();
        assert_eq!(decode(&bytes, &record.id, &record.name, record.epoch, record.version).unwrap(), record);
        for previous in 1..WIRE_VERSION {
            bytes[0] = previous;
            assert!(decode(&bytes, &record.id, &record.name, record.epoch, record.version).is_err());
        }
        bytes[0] = WIRE_VERSION;
        bytes.extend_from_slice(&[0x60, 0x01]);
        assert!(decode(&bytes, &record.id, &record.name, record.epoch, record.version).is_err());
    }
}
