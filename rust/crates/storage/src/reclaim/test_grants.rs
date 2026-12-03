//! A destruction grant for tests: the kernel installs, allocates, releases and grants `generation` with no edges.

use rtdb_crypt::{DestructionGrant, ServiceGeneration};

use super::kernel::{
    EdgeSet, Edges, Name, Position, SourcePosition, SourceWatermarks, Src, State, grant, install, release_allocation,
};

struct Empty(std::collections::BTreeMap<Src, SourcePosition>);

impl SourceWatermarks for Empty {
    fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> { None }
}

impl Edges for Empty {
    fn catalog(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn replica(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn source(&self, _: &Src, _: std::ops::RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
    fn source_heads(&self) -> Option<&std::collections::BTreeMap<Src, SourcePosition>> { Some(&self.0) }
}

/// A grant that condemns `generation`.
pub fn condemn(generation: ServiceGeneration) -> DestructionGrant {
    let producer = rtdb_types::kernel::Incarnation([99; 32]);
    let name = Name::Key(generation);
    let initial = install(&State::new(generation.domain), 1).unwrap();
    let allocated = initial.allocate_key(initial.require_installed(1).unwrap(), producer, generation.domain, generation.generation)
        .unwrap();
    let released = release_allocation(&allocated, producer, &name).unwrap();
    let (committed, grants) = grant(released.require_installed(1).unwrap(), &Empty(Default::default()), &[name]);
    DestructionGrant::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
}
