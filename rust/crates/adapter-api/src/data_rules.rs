include!(concat!(env!("OUT_DIR"), "/rtdb.v1.tables.rs"));

impl Cut {
    /// The cut that this message names, for every reader. A cut that lost its position names nothing.
    pub fn told(&self) -> Result<rtdb_wire::told::cut::Named, rtdb_wire::told::field::Refused> {
        rtdb_wire::told::cut::said(rtdb_wire::told::cut::NamedForm {
            database: &self.database_id, position: self.position, time_micros: self.time_micros,
        })
    }
}

impl Answer {
    fn primary_footprint(&self) -> Option<&ReadFootprint> {
        use answer::{Answer as Wire, section_page::Fragment};
        match self.answer.as_ref() {
            Some(Wire::Rows(rows) | Wire::Ranked(rows)) => rows.footprint.as_ref(),
            Some(Wire::Nearest(nearest)) => nearest.footprint.as_ref(),
            Some(Wire::Fused(fused)) => fused.footprint.as_ref(),
            Some(Wire::Joined(joined)) => joined.left.as_ref().and_then(|side| side.footprint.as_ref()),
            Some(Wire::SectionPage(page)) => match &page.fragment {
                Some(Fragment::Rows(rows)) => rows.footprint.as_ref(),
                Some(Fragment::Count(_) | Fragment::Groups(_)) | None => None,
            },
            Some(Wire::Count(_) | Wire::Groups(_) | Wire::Total(_) | Wire::Described(_)) | None => None,
        }
    }

    /// Every footprint of this answer, including the summary, each fusion component and both sides of a join.
    pub fn stated_footprints(&self) -> impl Iterator<Item = &ReadFootprint> {
        use answer::Answer as Wire;
        let (components, sides) = match &self.answer {
            Some(Wire::Fused(fused)) => (fused.components.as_slice(), &[][..]),
            Some(Wire::Joined(joined)) => (&[][..], joined.right.as_slice()),
            _ => (&[][..], &[][..]),
        };
        self.summary_footprint.iter().chain(self.primary_footprint())
            .chain(components.iter().filter_map(|component| component.footprint.as_ref()))
            .chain(sides.iter().filter_map(|side| side.footprint.as_ref()))
    }

    /// The request determines whether the response can carry evidence to present later.
    pub fn agrees_on_witness(&self, unwitnessed: bool) -> bool {
        use read_footprint::Dependency;
        use rtdb_wire::admission_rule::{FootprintEvidence, permits_footprint, permits_record};

        permits_record(unwitnessed, carries_record(self))
            && self.stated_footprints().all(|footprint| {
                let dependency = footprint.dependency.as_ref().map(|arm| match arm {
                    Dependency::Derived(_) => FootprintEvidence::Derived,
                    Dependency::PartitionWide(_) => FootprintEvidence::PartitionWide,
                    Dependency::Unwitnessed(_) => FootprintEvidence::Unwitnessed,
                });
                permits_footprint(unwitnessed, dependency)
            })
    }
}

/// Whether the answer holds anything that a guard or a watch could present, apart from its footprints.
pub(crate) fn carries_record(wire: &Answer) -> bool {
    let fused = match wire.answer.as_ref() {
        Some(answer::Answer::Fused(fused)) => fused.components.as_slice(),
        _ => &[],
    };
    use rtdb_wire::admission_rule::has_record;
    let lengths = |witness: Option<&QueryWitness>, contributors| match witness {
        Some(witness) => (witness.token.len(), witness.recipe.len(), contributors),
        None => (0, 0, contributors),
    };
    let answer = lengths(wire.witness.as_ref(), wire.count_contributors.is_some());
    let components = fused.iter().map(|component| lengths(component.witness.as_ref(), false));
    std::iter::once(answer).chain(components).any(|(bytes, recipe, contributors)| has_record(bytes, recipe, contributors))
}
