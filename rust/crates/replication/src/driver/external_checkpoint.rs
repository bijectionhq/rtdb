use std::collections::BTreeMap;

use rtdb_fold::intake::Watermarks;
use rtdb_format::envelope::intake::{ExternalResume, ExternalResumeCheckpoint};
use rtdb_types::{Anomaly, Result, kernel::Src};

#[derive(Default)]
pub(super) struct ExternalResumes(BTreeMap<String, ExternalResume>);

impl ExternalResumes {
    pub(super) fn restore(bytes: &[u8], intake: &Watermarks) -> Result<Self> {
        let resumes = Self(
            ExternalResumeCheckpoint::decode(bytes)?
                .into_entries()
                .into_iter()
                .map(|resume| (resume.source().to_owned(), resume))
                .collect(),
        );
        resumes.require_watermarks(intake)?;
        Ok(resumes)
    }

    pub(super) fn checkpoint(&self, intake: &Watermarks) -> Result<Vec<u8>> {
        self.require_watermarks(intake)?;
        Ok(ExternalResumeCheckpoint::new(self.0.values().cloned().collect())?.encode())
    }

    pub(super) fn observe(&mut self, resume: ExternalResume) {
        if self
            .0
            .get(resume.source())
            .is_none_or(|old| old.coordinate() < resume.coordinate())
        {
            self.0.insert(resume.source().to_owned(), resume);
        }
    }

    pub(super) fn get(&self, source: &str) -> Option<&ExternalResume> {
        self.0.get(source)
    }

    pub(super) fn require_watermarks(&self, intake: &Watermarks) -> Result<()> {
        let external = intake
            .iter()
            .filter_map(|(source, coordinate)| match source {
                Src::External(source) => Some((source.as_str(), *coordinate)),
                Src::Source => None,
            });
        let resumes = self
            .0
            .values()
            .map(|resume| (resume.source(), resume.coordinate()));
        if external.eq(resumes) {
            Ok(())
        } else {
            Err(Anomaly::fault(
                "rtdb.replication/external-resume-mismatch",
                "External resume tokens must describe the installed intake watermarks",
            ))
        }
    }
}
