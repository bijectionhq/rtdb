//! Custody dependency observations use the same opening as their admitted cut.

use rtdb_value::error::{Anomaly, Result};

use rtdb_value::custody_observation::{Flaw, looked_to, observed};
use crate::data::v1::custody::{check_footprints, sent};
use super::certificate::{CERTIFICATE_INVALID, unsupported_extension};
use crate::data::v1::{self as wire, CutCertificate, EdepEvidence, cut_certificate, edep_evidence};

pub use rtdb_value::custody_observation as observation;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edep_opening_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edep_step;
pub use edep_step::Opening;

impl Opening {
    pub fn from_placed(placed: bool) -> Self {
        edep_step::opening_of(placed)
    }

    pub fn of(cut: &CutCertificate) -> Result<Self> {
        match &cut.opening {
            Some(cut_certificate::Opening::SingleLog(_)) => Ok(Self::SingleLog),
            None => Err(invalid("The custody dependency's cut has no opening")),
        }
    }
}

/// Opens the dependency of a page at `cut`, after the caller has bound its cut and selection to the reply. `None` is the
/// server's word that it observed no version up to the cut. A page without a dependency is refused.
pub fn admit(
    evidence: Option<&EdepEvidence>, opening: Option<Opening>, cut: u64,
) -> Result<Option<(Opening, u64)>> {
    let version = observed(sent(evidence), cut).map_err(flawed)?;
    if !edep_step::opened(opening) {
        return Err(invalid("The custody dependency disagrees with its cut opening"));
    }
    Ok(edep_step::seen(version))
}

fn flawed(flaw: Flaw) -> Anomaly {
    invalid(match flaw {
        Flaw::NotSent => "The page carries no custody dependency",
        Flaw::Unnamed => "The custody dependency has no observation",
        Flaw::LookedShort => "The custody dependency was looked for only below the page's cut",
        Flaw::NoCut => "The page names no cut for its custody dependency",
    })
}

/// Opens the dependency of a refusal. A refusal may come before any cut was read, so one without a dependency says nothing.
pub fn admit_refused(
    evidence: Option<&EdepEvidence>, opening: Option<Opening>,
) -> Result<Option<(Opening, u64)>> {
    let Some(cut) = edep_step::refusal_cut(evidence.is_some()) else { return Ok(None) };
    admit(evidence, opening, cut)
}

impl wire::Refusal {
    /// Admits the refusal's dependency evidence and all examined registry owners before use.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        let observation = admit_refused(self.edep_evidence.as_ref(), None)?;
        for owner in &self.registry_owners {
            owner.told_owner()?;
            owner.admitted_edep()?;
        }
        Ok(observation)
    }
}

impl wire::refusal::RegistryOwnerEvidence {
    /// The owner that this evidence is about. One that was lost is never owner 0.
    pub fn told_owner(&self) -> Result<u32> {
        edep_opening_step::named_owner(self.owner).map_err(|_| invalid("The registry evidence names no owner"))
    }

    /// Admits the observation of a placed registry owner.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        admit_refused(self.edep_evidence.as_ref(), Some(Opening::CriticalPlaced))
    }
}

macro_rules! admit_coordinate_evidence {
    ($($carrier:ty => |$reply:ident| $cut:expr),+ $(,)?) => {$(
        impl $carrier {
            /// Admits the dependency at the reported coordinate, whose opening is carried by the observation.
            pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
                let $reply = self;
                admit(self.edep_evidence.as_ref(), None, $cut)
            }
        }
    )+};
}

admit_coordinate_evidence!(
    wire::WitnessInvalidated => |reply| position(reply.observed.as_ref())?,
    wire::PlaceCensusReply => |reply| position(reply.cut.as_ref())?,
    wire::PlanJoinOrderAnswer => |reply| position(reply.cut.as_ref())?,
    wire::FamilyMemberPageReply => |reply| looked_to(reply.ceiling, false).map_err(flawed)?,
    wire::OwnerCounterPage => |reply| position(reply.through.as_ref())?,
);

/// The position that a reply's cut names. A reply that names none is refused.
fn position(cut: Option<&wire::Cut>) -> Result<u64> { looked_to(named(cut)?, false).map_err(flawed) }

/// The position of a cut that the message has. A cut without its position is refused, also where the message needs none.
fn named(cut: Option<&wire::Cut>) -> Result<Option<u64>> {
    cut.map(|cut| super::certificate::told_cut(cut).map(|cut| cut.position)).transpose()
}

/// The position that a page's cut names. Only a page of a family's subjects spans databases and names none.
fn page_position(page: &wire::ReadPage) -> Result<u64> {
    let spans = edep_step::spans_databases(
        page.answers.len(),
        page.answers.iter().all(|answer| matches!(answer.answer, Some(wire::answer::Answer::FamilySubjects(_)))),
    );
    looked_to(named(page.cut.as_ref())?, spans).map_err(flawed)
}

/// Opens the dependency of a read page and of every footprint in it.
pub fn admit_page(page: &wire::ReadPage, opening: Option<Opening>) -> Result<Option<(Opening, u64)>> {
    let admitted = admit(page.edep_evidence.as_ref(), opening, page_position(page)?)?;
    check_footprints(page).map_err(invalid)?;
    Ok(admitted)
}

/// Renders the version observed by the cut's authenticated runtime. The caller looked up to and including `looked`, so
/// `None` is an observation too, and the evidence is always present.
pub fn encode(
    dependency: Option<u64>, opening: Opening, looked: u64,
) -> Result<Option<EdepEvidence>> {
    use edep_evidence::Observation;
    use edep_opening_step::Observed;

    if !edep_step::has_wire_form(opening) { return Err(unsupported_extension()); }
    let observation = match edep_opening_step::stated(dependency, looked) {
        Observed::Base(version) => Observation::Base(version),
        Observed::NoneThrough(position) => Observation::NoneThrough(position),
    };
    Ok(Some(EdepEvidence { observation: Some(observation) }))
}

/// Renders what a refused read had observed. A refusal that observed no version carries nothing.
pub fn encode_refused(dependency: Option<u64>, opening: Opening) -> Result<Option<EdepEvidence>> {
    let Some(cut) = edep_step::refusal_cut(dependency.is_some()) else { return Ok(None) };
    encode(dependency, opening, cut)
}

impl wire::ReadPage {
    /// Admit custody before a consumer drops any part of the page, including on an uncertified read.
    /// This does not verify a certificate or bind the reply to its request.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        let certificate = self.evidence.as_ref().and_then(|evidence| evidence.certificate.as_ref());
        admit_page(self, certificate.map(Opening::of).transpose()?)
    }
}

impl wire::RowChangePage {
    /// A page and its owner's completeness observation can refer to different cuts. Each must cover its own
    /// cut, and a consumer of both waits for the newest observed version of the same single log.
    pub fn admitted_edep(&self) -> Result<Option<(Opening, u64)>> {
        let owner = self.owner_complete_through.as_ref();
        let certificate = edep_opening_step::certificate_of(
            self.certificate.as_ref(), owner.map(|progress| progress.certificate.as_ref()),
        ).map_err(|_| invalid("A change page with owner progress carries its certificate only on that progress"))?;
        let opening = certificate.map(Opening::of).transpose()?;
        let page = admit(self.edep_evidence.as_ref(), opening, position(self.through.as_ref())?)?;
        let report = owner.map(|o| (o.owner, o.version, o.edep_evidence.as_ref()));
        let Some((cut, evidence)) = edep_opening_step::owner_progress(report)
            .map_err(|_| invalid("Change progress names no owner"))? else { return Ok(page) };
        let progress = admit(evidence, opening, cut)?;
        edep_step::newest(page, progress).map_err(|_| invalid("Change page and owner progress name different logs"))
    }
}

pub(super) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(CERTIFICATE_INVALID, message)
}


#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn public_carriers_encode_the_reserved_scalar_cutover_numbers() {
        use crate::{cell::v1 as cell, data::v1 as data};
        macro_rules! stamped {
            ($package:ident, $ty:ident, $expected:expr) => {{
                let request = $package::$ty { custody_edep: Some(0), ..Default::default() };
                assert_eq!(request.encode_to_vec(), $expected);
                assert_eq!($package::$ty::decode($expected.as_slice()).unwrap().custody_edep, Some(0));
                assert!($package::$ty::default().encode_to_vec().is_empty());
            }};
        }
        stamped!(data, SubmitRequest, [0xd8, 1, 0]);
        stamped!(data, PublishRequest, [0x70, 0]);
        stamped!(cell, CreateRequest, [0x68, 0]);
        stamped!(cell, ForkRequest, [0x80, 1, 0]);
        stamped!(cell, RestoreRequest, [0x40, 0]);

        let base = encode(Some(0), Opening::SingleLog, 0).unwrap();
        macro_rules! observed {
            ($module:ident, $ty:ident, $key:expr) => {{
                let value = $module::$ty { edep_evidence: base.clone(), ..Default::default() };
                let bytes = [$key.as_slice(), &[2, 8, 0]].concat();
                assert_eq!(value.encode_to_vec(), bytes);
                assert_eq!($module::$ty::decode(bytes.as_slice()).unwrap().edep_evidence, base);
                assert!($module::$ty::default().encode_to_vec().is_empty());
            }};
        }
        observed!(data, ReadPage, [0x82, 1]);
        observed!(data, ReadFootprint, [0x5a]);
        observed!(data, RowChangePage, [0x8a, 1]);
        observed!(data, WitnessInvalidated, [0x2a]);
        observed!(data, OwnerCompleteThrough, [0x52]);
        observed!(data, Refusal, [0xea, 8]);
        use data::refusal;
        observed!(refusal, RegistryOwnerEvidence, [0x22]);
        observed!(data, PlaceCensusReply, [0x42]);
        observed!(data, FamilyMemberPageReply, [0x52]);
        observed!(data, OwnerCounterPage, [0x52]);
    }

    #[test]
    fn zero_none_and_absence_are_three_answers_and_each_requires_its_cut_arm() {
        let zero = encode(Some(0), Opening::SingleLog, 7).unwrap().unwrap();
        let none = encode(None, Opening::SingleLog, 7).unwrap().unwrap();
        assert_eq!(zero.encode_to_vec(), [8, 0]);
        assert_eq!(none.encode_to_vec(), [24, 7]);
        assert_eq!(EdepEvidence::decode([24, 7].as_slice()).unwrap(), none);
        assert_eq!(admit(Some(&zero), Some(Opening::SingleLog), 7).unwrap(), Some((Opening::SingleLog, 0)));
        assert_eq!(admit(Some(&none), Some(Opening::SingleLog), 7).unwrap(), None);
        for (evidence, opening, cut) in [
            (None, Some(Opening::SingleLog), 0),
            (Some(&EdepEvidence::default()), None, 0),
            (Some(&none), Some(Opening::SingleLog), 8),
            (Some(&none), Some(Opening::CriticalPlaced), 7),
            (Some(&zero), Some(Opening::CriticalPlaced), 7),
        ] {
            assert_eq!(admit(evidence, opening, cut).unwrap_err().code, CERTIFICATE_INVALID);
        }
        for dependency in [None, Some(0)] {
            let refusal = encode(dependency, Opening::CriticalPlaced, 7).unwrap_err();
            assert_eq!(refusal.code, super::super::certificate::UNSUPPORTED_CUT_EXTENSION);
        }
    }

    #[test]
    fn a_refusal_without_a_dependency_says_nothing() {
        assert_eq!(encode_refused(None, Opening::SingleLog).unwrap(), None);
        assert_eq!(encode_refused(None, Opening::CriticalPlaced).unwrap(), None);
        assert_eq!(admit_refused(None, Some(Opening::CriticalPlaced)).unwrap(), None);
        assert!(encode_refused(Some(0), Opening::CriticalPlaced).is_err());
        assert_eq!(admit_refused(None, Some(Opening::SingleLog)).unwrap(), None);
        let zero = encode_refused(Some(0), Opening::SingleLog).unwrap();
        assert_eq!(admit_refused(zero.as_ref(), None).unwrap(), Some((Opening::SingleLog, 0)));
        assert_eq!(admit_refused(Some(&EdepEvidence::default()), None).unwrap_err().code, CERTIFICATE_INVALID);
    }

    #[test]
    fn a_footprint_that_states_another_dependency_refuses_its_page() {
        let sent = |dependency| encode(dependency, Opening::SingleLog, 7).unwrap();
        let page = |edep_evidence| wire::ReadPage {
            cut: Some(wire::Cut { database_id: vec![0; 16].into(), position: Some(7), ..Default::default() }), edep_evidence: sent(Some(3)),
            answers: vec![wire::Answer { summary_footprint: Some(wire::ReadFootprint { edep_evidence, ..Default::default() }), ..Default::default() }],
            ..Default::default()
        };
        assert_eq!(admit_page(&page(sent(Some(3))), None).unwrap(), Some((Opening::SingleLog, 3)));
        for other in [None, sent(None), sent(Some(4))] {
            assert_eq!(admit_page(&page(other), None).unwrap_err().code, CERTIFICATE_INVALID);
        }
    }

    #[test]
    fn a_negative_observation_has_one_exact_horizon() {
        let mut page = wire::ReadPage {
            cut: Some(wire::Cut { database_id: vec![0; 16].into(), position: Some(7), ..Default::default() }),
            edep_evidence: encode(None, Opening::SingleLog, 7).unwrap(),
            answers: vec![wire::Answer {
                summary_footprint: Some(wire::ReadFootprint {
                    edep_evidence: encode(None, Opening::SingleLog, 8).unwrap(), ..Default::default()
                }), ..Default::default()
            }],
            ..Default::default()
        };
        assert!(admit_page(&page, None).is_err());
        page.edep_evidence = encode(None, Opening::SingleLog, 8).unwrap();
        assert_eq!(admit_page(&page, None).unwrap(), None);
    }

    #[test]
    fn missing_progress_and_an_unnamed_owner_are_distinct_from_owner_zero() {
        let mut page = wire::RowChangePage {
            through: Some(wire::Cut { database_id: vec![1; 16].into(), position: Some(5), ..Default::default() }),
            edep_evidence: encode(None, Opening::SingleLog, 5).unwrap(),
            ..Default::default()
        };
        assert_eq!(page.admitted_edep().unwrap(), None);
        page.owner_complete_through = Some(wire::OwnerCompleteThrough {
            version: 3, edep_evidence: encode(Some(0), Opening::SingleLog, 3).unwrap(),
            ..Default::default()
        });
        assert_eq!(page.admitted_edep().unwrap_err().code, CERTIFICATE_INVALID);
        page.owner_complete_through.as_mut().unwrap().owner = Some(0);
        assert_eq!(page.admitted_edep().unwrap(), Some((Opening::SingleLog, 0)));
        let mut registry = wire::refusal::RegistryOwnerEvidence::default();
        assert_eq!(registry.told_owner().unwrap_err().code, CERTIFICATE_INVALID);
        registry.owner = Some(u32::MAX);
        assert_eq!(registry.told_owner().unwrap(), u32::MAX);
    }

    #[test]
    fn change_progress_has_its_own_cut_and_can_advance_the_dependency() {
        let mut page = wire::RowChangePage {
            through: Some(wire::Cut { database_id: vec![1; 16].into(), position: Some(7), ..Default::default() }),
            edep_evidence: encode(Some(0), Opening::SingleLog, 7).unwrap(),
            owner_complete_through: Some(wire::OwnerCompleteThrough {
                owner: Some(0), version: 9, edep_evidence: encode(None, Opening::SingleLog, 8).unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(page.admitted_edep().is_err());
        page.owner_complete_through.as_mut().unwrap().edep_evidence = encode(None, Opening::SingleLog, 9).unwrap();
        assert_eq!(page.admitted_edep().unwrap(), Some((Opening::SingleLog, 0)));
        page.owner_complete_through.as_mut().unwrap().edep_evidence = encode(Some(5), Opening::SingleLog, 9).unwrap();
        assert_eq!(page.admitted_edep().unwrap(), Some((Opening::SingleLog, 5)));
        page.edep_evidence = encode(Some(u64::MAX), Opening::SingleLog, 7).unwrap();
        assert_eq!(page.admitted_edep().unwrap(), Some((Opening::SingleLog, u64::MAX)));
        page.certificate = Some(CutCertificate {
            opening: Some(cut_certificate::Opening::SingleLog(Default::default())), ..Default::default()
        });
        assert!(page.admitted_edep().is_err());
        page.owner_complete_through.as_mut().unwrap().certificate = page.certificate.take();
        assert_eq!(page.admitted_edep().unwrap(), Some((Opening::SingleLog, u64::MAX)));
        page.through = None;
        assert!(page.admitted_edep().is_err());
    }

    #[test]
    fn only_a_page_of_family_subjects_names_no_cut() {
        use wire::answer::{Answer, FamilySubjectPage, Rows};
        let page = |answers: Vec<Answer>| wire::ReadPage {
            edep_evidence: encode(None, Opening::SingleLog, 0).unwrap(),
            answers: answers.into_iter().map(|answer| wire::Answer { answer: Some(answer), ..Default::default() }).collect(),
            ..Default::default()
        };
        let subjects = || Answer::FamilySubjects(FamilySubjectPage::default());
        assert_eq!(admit_page(&page(vec![subjects()]), None).unwrap(), None);
        for answers in [vec![], vec![Answer::Rows(Rows::default())], vec![subjects(), Answer::Rows(Rows::default())]] {
            assert_eq!(admit_page(&page(answers), None).unwrap_err().code, CERTIFICATE_INVALID);
        }
        let census = wire::PlaceCensusReply { edep_evidence: encode(None, Opening::SingleLog, 0).unwrap(), ..Default::default() };
        assert_eq!(census.admitted_edep().unwrap_err().code, CERTIFICATE_INVALID);
    }
}
