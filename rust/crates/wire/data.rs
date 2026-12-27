include!(concat!(env!("OUT_DIR"), "/rtdb.data.v1.rs"));

/// A hold's id tells that a person is under a hold, so a reply logged whole prints none.
impl std::fmt::Debug for held_losses::Loss {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loss").field("kind", &self.kind).field("versions", &self.versions).finish_non_exhaustive()
    }
}

impl Cut {
    /// The cut that this message names, for every reader. A cut that lost its position names nothing.
    pub fn told(&self) -> Result<rtdb_wire::told::cut::Named, rtdb_wire::told::field::Refused> {
        rtdb_wire::told::cut::said(rtdb_wire::told::cut::NamedForm {
            database: &self.database_id, position: self.position, time_micros: self.time_micros,
        })
    }
}

/// What a message says of the custody of the keys that its rows are sealed under.
pub mod custody {
    use rtdb_value::erase_observation::{Sent, agrees};
    use super::{EdepEvidence, edep_evidence};

    pub fn sent(evidence: Option<&EdepEvidence>) -> Sent {
        match evidence.map(|evidence| evidence.observation.as_ref()) {
            None => Sent::Nothing,
            Some(None) => Sent::Unnamed,
            Some(Some(edep_evidence::Observation::Base(version))) => Sent::Version(*version),
            Some(Some(edep_evidence::Observation::NoneThrough(looked))) => Sent::NoneThrough(*looked),
        }
    }

    /// Each footprint of a page states the page's own dependency. A relay keeps the page's alone, so a footprint that states
    /// another one would lose it there.
    pub fn check_footprints(page: &super::ReadPage) -> Result<(), &'static str> {
        let observation = sent(page.edep_evidence.as_ref());
        for footprint in page.answers.iter().flat_map(super::Answer::stated_footprints) {
            if !agrees(observation, sent(footprint.edep_evidence.as_ref())) {
                return Err("A footprint states another custody dependency than its page");
            }
        }
        Ok(())
    }
}

impl Answer {
    /// Every footprint of this answer, including the summary, each fusion component and both sides of a join.
    pub fn stated_footprints(&self) -> impl Iterator<Item = &ReadFootprint> {
        use answer::{Answer as Wire, section_page::Fragment};
        let mut components = &[][..];
        let mut sides = &[][..];
        let primary = match self.answer.as_ref() {
            Some(Wire::Rows(rows) | Wire::Ranked(rows)) => rows.footprint.as_ref(),
            Some(Wire::Nearest(nearest)) => nearest.footprint.as_ref(),
            Some(Wire::Fused(fused)) => {
                components = fused.components.as_slice();
                fused.footprint.as_ref()
            }
            Some(Wire::Joined(joined)) => {
                sides = joined.right.as_slice();
                joined.left.as_ref().and_then(|side| side.footprint.as_ref())
            }
            Some(Wire::SectionPage(page)) => match &page.fragment {
                Some(Fragment::Rows(rows)) => rows.footprint.as_ref(),
                Some(Fragment::Count(_) | Fragment::Groups(_)) | None => None,
            },
            Some(Wire::Count(_) | Wire::Groups(_) | Wire::Total(_) | Wire::Described(_) | Wire::EmptyRange(_)
                | Wire::FamilySubjects(_) | Wire::FirstExpiry(_)) | None => None,
        };
        self.summary_footprint.iter().chain(primary)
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
                    Dependency::PlaceWide(_) => FootprintEvidence::PlaceWide,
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
    let answer = (wire.recorded_answer.len(), wire.answer_recipe.len(), wire.count_contributors.is_some());
    let components = fused.iter().map(|component| (component.recorded_answer.len(), component.answer_recipe.len(), false));
    std::iter::once(answer).chain(components).any(|(bytes, recipe, contributors)| has_record(bytes, recipe, contributors))
}
