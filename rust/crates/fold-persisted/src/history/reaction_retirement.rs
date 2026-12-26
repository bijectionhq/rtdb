//! The owner-only carrier of the firing gate's keyed source retirements.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fields;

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
        let valid = self.retirements.iter().all(|keyed| {
            let lane = &keyed.retirement;
            fields::valid_lane(
                lane.firing.as_u128(), lane.sources.len(), lane.sources.keys().all(|cursor| cursor.receipt().is_some()),
            )
        });
        let ascending = rtdb_value::rows::climbs(&self.retirements, |left, right| left.address < right.address);
        fields::valid_section(self.retirements.len(), valid, ascending)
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
            let (lane_start, layout_generation, revised_at) = fields::write_lane(start, layout_generation.0, revised_at.0);
            Ok(proto::reaction_retirements::Retirement {
                table_schema: row.table.schema.clone(),
                table_name: row.table.table.clone(),
                place: Some(place.to_vec()),
                reaction: reaction.as_bytes().to_vec(),
                lane_start,
                layout_generation,
                revised_at,
                firing: keyed.retirement.firing.as_bytes().to_vec(),
                sources: keyed.retirement.sources.iter().map(|(cursor, &hash)| {
                    let receipt = cursor.receipt().ok_or_else(|| invalid("Invalid reaction retirement"))?;
                    Ok(proto::reaction_retirements::Source {
                        version: Some(cursor.version().0), receipt: receipt.to_vec(), hash: Some(hash),
                    })
                }).collect::<Result<_>>()?,
            })
        }).collect::<Result<_>>()?;
        let observation = &self.observation;
        let (policy_digest, policy_version) = fields::write_policy(
            observation.policy.map(|policy| (policy.digest.to_vec(), policy.version)),
        );
        Ok(proto::ReactionRetirements {
            retirements,
            observation: Some(proto::reaction_retirements::Observation {
                realm: observation.realm.as_str().to_owned(),
                epoch: observation.current.epoch(),
                source: observation.current.source().to_vec(),
                incarnation: observation.current.incarnation().to_vec(),
                version: Some(observation.current.version()),
                policy_digest,
                policy_version,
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
                let previous = sources.insert(WriterChangeCursor::event(version, receipt), hash);
                if !fields::first_source(previous) {
                    return Err(invalid("A retired source is named twice"));
                }
            }
            let (start, layout, revised) = fields::read_lane(
                SNAPSHOT.required(retirement.lane_start, "the start of a retired lane"),
                SNAPSHOT.required(retirement.layout_generation, "the layout of a retired lane"),
                SNAPSHOT.required(retirement.revised_at, "the revision of a retired lane"),
            )?;
            Ok(KeyedRetirement {
                address,
                retirement: LaneRetirement {
                    lane: LaneGuard { start, layout_generation: Version(layout), revised_at: Version(revised) },
                    firing: uuid(&retirement.firing)?,
                    sources,
                },
            })
        }).collect::<Result<Vec<_>>>()?;
        let observation = wire.observation.ok_or_else(|| invalid("A retirement records its observation"))?;
        let source: [u8; 32] = observation.source.try_into().map_err(|_| invalid("Invalid observation source"))?;
        let incarnation: [u8; 16] = observation.incarnation.try_into().map_err(|_| invalid("Invalid observation incarnation"))?;
        let policy = match fields::read_policy(observation.policy_digest, observation.policy_version) {
            Ok(None) => None,
            Ok(Some((digest, version))) => Some(RecordedRevision {
                digest: digest.try_into().map_err(|_| invalid("Invalid recorded policy digest"))?,
                version,
            }),
            Err(()) => return Err(invalid("A recorded policy revision names its digest and version")),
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
    Uuid::from_slice(bytes).ok().filter(|id| fields::named(id.as_u128())).ok_or_else(|| invalid("Invalid reaction identity"))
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
    fn a_repeated_source_refuses_even_if_its_hash_has_not_changed() {
        let bytes = retirements().encode().unwrap();
        let mut wire = proto::ReactionRetirements::decode(bytes.as_slice()).unwrap();
        let sources = &mut wire.retirements[0].sources;
        let mut repeat = sources[0].clone();
        sources.push(repeat.clone());
        assert!(ReactionRetirements::try_decode(&wire.encode_to_vec()).is_err());
        repeat.hash = repeat.hash.map(|hash| !hash);
        *wire.retirements[0].sources.last_mut().unwrap() = repeat;
        assert!(ReactionRetirements::try_decode(&wire.encode_to_vec()).is_err());
    }

    #[test]
    fn zero_is_a_recorded_revision_and_a_lane_keeps_both_coordinates() {
        let mut section = retirements();
        section.observation.policy = Some(RecordedRevision { digest: [0; 32], version: 0 });
        section.retirements[0].retirement.lane.layout_generation = Version(u64::MAX);
        let bytes = section.encode().unwrap();
        assert_eq!(ReactionRetirements::try_decode(&bytes).unwrap(), section);
        let mut wire = proto::ReactionRetirements::decode(bytes.as_slice()).unwrap();
        wire.observation.as_mut().unwrap().policy_digest = None;
        assert!(ReactionRetirements::try_decode(&wire.encode_to_vec()).is_err());
        wire.observation.as_mut().unwrap().policy_digest = Some(vec![0; 31]);
        assert!(ReactionRetirements::try_decode(&wire.encode_to_vec()).is_err());
        let repeated = section.retirements[0].clone();
        section.retirements.push(repeated);
        assert!(section.encode().is_err());
        section.retirements.truncate(1);
        section.retirements[0].retirement.firing = Uuid::nil();
        assert!(section.encode().is_err());
        section.retirements.clear();
        assert!(section.encode().is_err());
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
