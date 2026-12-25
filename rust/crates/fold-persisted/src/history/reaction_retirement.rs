//! The owner-only carrier of the firing gate's keyed source retirements.

use prost::Message;
use rtdb_domain::{admission::AuthorityPosition, names::CellName};
use rtdb_typed::{
    changes::{WriterChangeCursor, lanes::{LaneGuard, LaneRetirement}},
    submit::reaction::ReactionAddress,
};
use rtdb_value::{coord::Version, error::Result, id::TableRef, schema::{Schema, SchemaId}};
use uuid::Uuid;

use super::snapshots::{invalid, malformed, SNAPSHOT};
use crate::{proto, schemas::*};

/// The recorded configured policy revision an observation decided withdrawal under.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordedRevision {
    pub digest: [u8; 32],
    pub version: u64,
}

/// The one authority observation that justified a retirement. Replay folds it as recorded and never re-observes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetirementObservation {
    pub realm: CellName,
    pub current: AuthorityPosition,
    pub policy: Option<RecordedRevision>,
}

/// One keyed lane edit's retirement of its refused sources.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyedRetirement {
    pub address: ReactionAddress,
    pub retirement: LaneRetirement<WriterChangeCursor>,
}

/// Every keyed retirement of one refused firing, with its observation. It is written only in the frameless refused
/// entry of that firing and is the one authority for the retired sources it names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReactionRetirements {
    pub retirements: Vec<KeyedRetirement>,
    pub observation: RetirementObservation,
}

impl ReactionRetirements {
    fn valid(&self) -> bool {
        !self.retirements.is_empty() && self.retirements.iter().all(|keyed| {
            !keyed.retirement.firing.is_nil() && !keyed.retirement.sources.is_empty()
                && keyed.retirement.sources.keys().all(|cursor| cursor.receipt().is_some())
        }) && rtdb_value::rows::climbs(&self.retirements, |left, right| left.address < right.address)
    }
}

impl Schema for ReactionRetirements {
    const NAME: &'static str = REACTION_RETIREMENTS_NAME;
    const ID: SchemaId = REACTION_RETIREMENTS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if !self.valid() {
            return Err(invalid("Invalid reaction retirement"));
        }
        let retirements = self.retirements.iter().map(|keyed| {
            let row = keyed.address.row();
            let (place, reaction) = ReactionAddress::parts(&row.row_key).ok_or_else(|| invalid("Invalid reaction address"))?;
            let LaneGuard { start, layout_generation, revised_at } = keyed.retirement.lane;
            Ok(proto::reaction_retirements::Retirement {
                table_schema: row.table.schema.clone(),
                table_name: row.table.table.clone(),
                place: Some(place.to_vec()),
                reaction: reaction.as_bytes().to_vec(),
                lane_start: Some(start),
                layout_generation: Some(layout_generation.0),
                revised_at: Some(revised_at.0),
                firing: keyed.retirement.firing.as_bytes().to_vec(),
                sources: keyed.retirement.sources.iter().map(|(cursor, &hash)| proto::reaction_retirements::Source {
                    version: Some(cursor.version().0),
                    receipt: cursor.receipt().map(|receipt| receipt.to_vec()).unwrap_or_default(),
                    hash: Some(hash),
                }).collect(),
            })
        }).collect::<Result<_>>()?;
        let observation = &self.observation;
        Ok(proto::ReactionRetirements {
            retirements,
            observation: Some(proto::reaction_retirements::Observation {
                realm: observation.realm.as_str().to_owned(),
                epoch: observation.current.epoch(),
                source: observation.current.source().to_vec(),
                incarnation: observation.current.incarnation().to_vec(),
                version: Some(observation.current.version()),
                policy_digest: observation.policy.map(|policy| policy.digest.to_vec()),
                policy_version: observation.policy.map(|policy| policy.version),
            }),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::ReactionRetirements::decode(bytes).map_err(malformed)?;
        let retirements = wire.retirements.into_iter().map(|retirement| {
            let reaction = uuid(&retirement.reaction)?;
            let table = TableRef { schema: retirement.table_schema, table: retirement.table_name };
            let place = SNAPSHOT.required(retirement.place, "the place of a retirement")?;
            let address = ReactionAddress::new(table, &place, reaction).ok_or_else(|| invalid("Invalid reaction address"))?;
            let mut sources = std::collections::BTreeMap::new();
            for source in retirement.sources {
                let receipt: [u8; 32] = source.receipt.try_into().map_err(|_| invalid("Invalid retired receipt"))?;
                let version = Version(SNAPSHOT.required(source.version, "the version of a retired source")?);
                let hash = SNAPSHOT.required(source.hash, "the hash of a retired source")?;
                if sources.insert(WriterChangeCursor::event(version, receipt), hash).is_some() {
                    return Err(invalid("A retired source is named twice"));
                }
            }
            Ok(KeyedRetirement {
                address,
                retirement: LaneRetirement {
                    lane: LaneGuard {
                        start: SNAPSHOT.required(retirement.lane_start, "the start of a retired lane")?,
                        layout_generation: Version(SNAPSHOT.required(retirement.layout_generation, "the layout of a retired lane")?),
                        revised_at: Version(SNAPSHOT.required(retirement.revised_at, "the revision of a retired lane")?),
                    },
                    firing: uuid(&retirement.firing)?,
                    sources,
                },
            })
        }).collect::<Result<Vec<_>>>()?;
        let observation = wire.observation.ok_or_else(|| invalid("A retirement records its observation"))?;
        let source: [u8; 32] = observation.source.try_into().map_err(|_| invalid("Invalid observation source"))?;
        let incarnation: [u8; 16] = observation.incarnation.try_into().map_err(|_| invalid("Invalid observation incarnation"))?;
        let policy = match (observation.policy_digest, observation.policy_version) {
            (None, None) => None,
            (Some(digest), Some(version)) => Some(RecordedRevision {
                digest: digest.try_into().map_err(|_| invalid("Invalid recorded policy digest"))?,
                version,
            }),
            _ => return Err(invalid("A recorded policy revision names its digest and version")),
        };
        let version = SNAPSHOT.required(observation.version, "the version of a retirement's observation")?;
        let decoded = Self {
            retirements,
            observation: RetirementObservation {
                realm: CellName::try_from(observation.realm)?,
                current: AuthorityPosition::from_coordinates(observation.epoch, source, incarnation, version)?,
                policy,
            },
        };
        if !decoded.valid() {
            return Err(invalid("Invalid reaction retirement"));
        }
        Ok(decoded)
    }
}

fn uuid(bytes: &[u8]) -> Result<Uuid> {
    Uuid::from_slice(bytes).ok().filter(|id| !id.is_nil()).ok_or_else(|| invalid("Invalid reaction identity"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn retirements() -> ReactionRetirements {
        let address = ReactionAddress::new(TableRef { schema: "app".into(), table: "orders".into() }, b"place", Uuid::from_u128(3)).unwrap();
        ReactionRetirements {
            retirements: vec![KeyedRetirement {
                address,
                retirement: LaneRetirement {
                    lane: LaneGuard { start: 0, layout_generation: Version(2), revised_at: Version(4) },
                    firing: Uuid::from_u128(9),
                    sources: BTreeMap::from([(WriterChangeCursor::event(Version(5), [1; 32]), 7)]),
                },
            }],
            observation: RetirementObservation {
                realm: CellName::try_from("home".to_owned()).unwrap(),
                current: AuthorityPosition::from_coordinates(1, [2; 32], [3; 16], 8).unwrap(),
                policy: Some(RecordedRevision { digest: [4; 32], version: 6 }),
            },
        }
    }

    #[test]
    fn a_retirement_round_trips_with_its_recorded_observation() {
        let section = retirements();
        assert_eq!(ReactionRetirements::try_decode(&section.encode().unwrap()).unwrap(), section);
        let mut capability_only = section.clone();
        capability_only.observation.policy = None;
        assert_eq!(ReactionRetirements::try_decode(&capability_only.encode().unwrap()).unwrap(), capability_only);
    }

    #[test]
    fn a_retirement_refuses_commit_cursors_empty_sources_and_a_missing_observation() {
        let mut commit = retirements();
        commit.retirements[0].retirement.sources = BTreeMap::from([(WriterChangeCursor::commit(Version(5)), 7)]);
        assert!(commit.encode().is_err());
        let mut empty = retirements();
        empty.retirements[0].retirement.sources.clear();
        assert!(empty.encode().is_err());
        let mut wire = proto::ReactionRetirements::decode(retirements().encode().unwrap().as_slice()).unwrap();
        wire.observation = None;
        assert!(ReactionRetirements::try_decode(&wire.encode_to_vec()).is_err());
        let mut half = proto::ReactionRetirements::decode(retirements().encode().unwrap().as_slice()).unwrap();
        half.observation.as_mut().unwrap().policy_version = None;
        assert!(ReactionRetirements::try_decode(&half.encode_to_vec()).is_err());
        let mut lost = proto::ReactionRetirements::decode(retirements().encode().unwrap().as_slice()).unwrap();
        lost.retirements[0].revised_at = None;
        assert!(ReactionRetirements::try_decode(&lost.encode_to_vec()).is_err());
    }
}
