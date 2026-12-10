use serde::{Deserialize, Serialize};

use crate::{Cursor, OwnedBinding, SourceRegister};

/// A parked database's probe input, captured from one committed source register.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDemand {
    binding: OwnedBinding,
    cursor: Option<Cursor>,
}

impl SourceDemand {
    pub fn from_register(register: &SourceRegister, database: [u8; 16]) -> Option<Self> {
        Some(Self {
            binding: register.running_binding(database)?.clone(),
            cursor: register.cursor.clone(),
        })
    }

    pub fn binding(&self) -> &OwnedBinding {
        &self.binding
    }

    pub fn cursor(&self) -> Option<&Cursor> {
        self.cursor.as_ref()
    }

    pub fn upstream_key(&self) -> String {
        self.binding.upstream.as_ref().map_or_else(
            || format!("opening:{}", self.binding.bound_at),
            crate::UpstreamId::dedupe_key,
        )
    }

    /// Equal covers keep the older binding and the lower position in every lane of that binding.
    pub fn join(self, other: Self) -> Self {
        if self.binding != other.binding {
            let left = (self.binding.bound_at, &self.binding);
            let right = (other.binding.bound_at, &other.binding);
            return if left < right { self } else { other };
        }
        let cursor = match (self.cursor, other.cursor) {
            (Some(a), Some(b)) if a.upstream == b.upstream => {
                let lanes = a.lanes.into_iter().filter_map(|(lane, through)| {
                    b.lanes.get(&lane).map(|other| (lane, through.min(*other)))
                }).collect();
                Some(Cursor::new(a.upstream, lanes))
            }
            (a, b) => a.min(b),
        };
        Self { binding: self.binding, cursor }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CredentialRef, Lane, LaneCursor, MapperSpec, Mark, SourceFoldContext, SourceKindId, SourceSection, UpstreamId};

    #[test]
    fn equal_covers_keep_the_lower_cursor_in_each_lane() {
        let database_id = [1; 16];
        let upstream = UpstreamId::kafka("cluster", "topic").unwrap();
        let mut register = SourceRegister::default().apply_section(&SourceSection::Bind {
            kind: SourceKindId::Kafka,
            settings: vec![],
            credential: CredentialRef::new("source").unwrap(),
            decode_env: Default::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: Default::default(),
            cursor: None,
            frontier: None,
            upstream: Some(upstream.clone()),
            from_start: false,
        }, SourceFoldContext { database_id, record_position: 1 }).unwrap();
        let p0 = Lane::Partition(0);
        let p1 = Lane::Partition(1);
        let through = |at| LaneCursor::Through(Mark::stream(at));
        register.cursor = Some(Cursor::new(upstream.clone(), [(p0, through(4)), (p1, through(8))].into()));
        let a = SourceDemand::from_register(&register, database_id).unwrap();
        register.cursor = Some(Cursor::new(upstream.clone(), [(p0, through(9)), (p1, through(3))].into()));
        let b = SourceDemand::from_register(&register, database_id).unwrap();
        let merged = a.clone().join(b.clone());
        assert_eq!(merged, b.join(a));
        assert_eq!(merged.cursor(), Some(&Cursor::new(upstream, [(p0, through(4)), (p1, through(3))].into())));
    }
}
