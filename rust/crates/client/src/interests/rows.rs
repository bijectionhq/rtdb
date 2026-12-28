//! Whole commits across selections, and a snapshot when history cannot bridge the cursor.
use std::{collections::BTreeMap, sync::Arc};

use futures::{FutureExt, future::select_all};
use rtdb_client_api::{
    AdapterRow, Anomaly, Ask, ChangeEvent, CursorEnd, Cut, ReadAt, ReadRequest, Version,
    changes::{ChangeAction, ChangeGroup, whole::coalesce}, interest::{ChangeProjection, Selection},
    query::{Answer, Projection, Query, Shape},
};

use super::{Followed, FollowedPage, Follower, InterestHub, interests_step as step};
use crate::answers::{invalid, malformed};

struct Leg {
    reader: Follower,
    // At most one page per selection, including across a cancelled wait for another leg.
    pending: Option<FollowedPage>,
}

/// A single durable cursor across overlapping selections.
pub struct MultiFollower {
    legs: Vec<Leg>,
    after: Version,
}

impl InterestHub {
    pub fn follow_many(&self, selections: impl IntoIterator<Item = Selection>, after: Version) -> Result<MultiFollower, Anomaly> {
        let legs: Vec<_> = selections.into_iter().map(|selection| Leg { reader: self.follow(selection, after), pending: None }).collect();
        if !step::selections_admitted(legs.len(), false) { return Err(invalid("A follower needs at least one selection")); }
        Ok(MultiFollower { legs, after })
    }

    /// The first answer replaces all rows. Subsequent commits carry full images.
    pub fn watch_rows(&self, selections: Vec<Selection>) -> Result<RowWatch, Anomaly> {
        let partial = selections.iter().any(|s| s.projection != ChangeProjection::Full);
        if !step::selections_admitted(selections.len(), partial) {
            return Err(invalid("A row watch requires full-image selections"));
        }
        Ok(RowWatch { hub: self.clone(), selections, following: None })
    }
}

impl MultiFollower {
    pub fn covered_through(&self) -> Version { self.after }

    pub fn resume(&mut self, at: Version) {
        self.after = at;
        for leg in &mut self.legs {
            leg.pending = None;
            leg.reader.resume(at);
        }
    }

    fn end(&mut self, end: CursorEnd) -> Followed {
        if let CursorEnd::Restored(marker) = end { self.resume(marker.at); }
        Followed::Ended(end)
    }

    async fn wait_first(&mut self) -> Result<Option<CursorEnd>, Anomaly> {
        let (answer, index, rest) = select_all(self.legs.iter_mut().map(|leg| leg.reader.next().boxed())).await;
        drop(rest);
        match answer? {
            Followed::Ended(end) => Ok(Some(end)),
            Followed::Page(page) => {
                self.legs.get_mut(index).ok_or_else(malformed)?.pending = Some(page);
                Ok(None)
            }
        }
    }

    fn first_pending(&self) -> Option<(u64, Cut)> {
        self.legs.iter().filter_map(|leg| leg.pending.as_ref().map(|page| position(page.through)))
            .reduce(step::earlier_page)
    }

    pub async fn next(&mut self) -> Result<Followed, Anomaly> {
        loop {
            let Some(mut through) = self.first_pending() else {
                if let Some(end) = self.wait_first().await? { return Ok(self.end(end)); }
                continue;
            };
            for leg in &mut self.legs {
                if leg.pending.is_some() { continue; }
                match leg.reader.through(Version(through.0)).await? {
                    None => {}
                    Some(Followed::Ended(end)) => return Ok(self.end(end)),
                    Some(Followed::Page(page)) => {
                        through = step::earlier_page(through, position(page.through));
                        leg.pending = Some(page);
                    }
                }
            }
            return Ok(self.drain_through(through.1));
        }
    }

    fn drain_through(&mut self, through: Cut) -> Followed {
        self.after = through.basis.version();
        let mut commits = BTreeMap::<Version, Vec<_>>::new();
        for (index, leg) in self.legs.iter_mut().enumerate() {
            let Some(page) = &mut leg.pending else { continue };
            let count = page.commits.partition_point(|commit| step::complete_commit(commit.at.0, self.after.0));
            for commit in page.commits.drain(..count) {
                commits.entry(commit.at).or_default().extend(commit.events.iter().cloned().map(|event| {
                    let id = match &event {
                        ChangeEvent::Row { change, .. } => change.id.as_slice(),
                        ChangeEvent::ErasedRange { id, .. } => id.as_slice(),
                        ChangeEvent::Unnamed { .. } => &[],
                    };
                    (index as u64, rtdb_storage_encoding::hash::ValueHash::hash_bytes_64(id, 0), event)
                }));
            }
            if page.commits.is_empty() { leg.pending = None; }
        }
        let commits = commits.into_iter().map(|(at, events)| Arc::new(ChangeGroup { at, events: coalesce(events) })).collect();
        Followed::Page(FollowedPage { through, commits })
    }
}

fn position(cut: Cut) -> (u64, Cut) {
    (cut.basis.version().0, cut)
}

#[derive(Clone, Debug, PartialEq)]
pub enum RowUpdate {
    /// One set of rows per input selection, in order, all at the same cut.
    Snapshot { at: Cut, rows: Vec<Vec<AdapterRow>> },
    Changes(FollowedPage),
}

pub struct RowWatch {
    hub: InterestHub,
    selections: Vec<Selection>,
    following: Option<MultiFollower>,
}

impl RowWatch {
    /// Resume after a snapshot or batch the consumer has durably saved.
    pub fn resume(&mut self, after: Version) -> Result<(), Anomaly> {
        self.following = Some(self.hub.follow_many(self.selections.iter().cloned(), after)?);
        Ok(())
    }

    pub fn cursor(&self) -> Option<Version> { self.following.as_ref().map(MultiFollower::covered_through) }

    pub async fn next(&mut self) -> Result<RowUpdate, Anomaly> {
        if let Some(reader) = &mut self.following {
            match reader.next().await? {
                Followed::Page(page) if !requires_snapshot(&page) => return Ok(RowUpdate::Changes(page)),
                Followed::Page(_) | Followed::Ended(_) => self.following = None,
            }
        }
        let mut cut = None;
        let mut rows = Vec::new();
        for selection in &self.selections {
            rows.push(self.snapshot(selection, &mut cut).await?);
        }
        let at = cut.ok_or_else(malformed)?;
        self.resume(at.basis.version())?;
        Ok(RowUpdate::Snapshot { at, rows })
    }

    async fn snapshot(&self, selection: &Selection, cut: &mut Option<Cut>) -> Result<Vec<AdapterRow>, Anomaly> {
        let mut ask = Ask::from(Query {
            predicate: selection.predicate(),
            shape: Shape::Rows { project: Projection::All, order: Vec::new(), limit: 4096, after: None },
            staged: Default::default(), section_after: None,
        });
        let mut result = Vec::new();
        loop {
            let at = cut.as_ref().map_or(ReadAt::Head, |cut| ReadAt::Exact(cut.basis.version()));
            let request = ReadRequest { at, asks: vec![ask.clone()], ..Default::default() };
            let mut page = self.hub.0.source.read(&request).await?;
            let local = page.cut.basis.database == self.hub.0.source.id();
            if !step::snapshot_page(local, cut.is_none_or(|at| at == page.cut), page.answers.len()) {
                return Err(malformed());
            }
            cut.get_or_insert(page.cut);
            let answer = page.answers.pop().ok_or_else(malformed)?;
            if !step::snapshot_answer(answer.def.table == selection.table, answer.observation.is_some()) {
                return Err(malformed());
            }
            if !append_rows(&mut ask, &mut result, answer.answer)? { return Ok(result); }
        }
    }
}

fn append_rows(
    ask: &mut Ask, result: &mut Vec<AdapterRow>, answer: Answer<AdapterRow, rtdb_client_api::Continuation, ()>,
) -> Result<bool, Anomaly> {
    match answer {
        Answer::Rows { rows, resume } => {
            result.extend(rows);
            let Some(resume) = resume else { return Ok(false) };
            let Shape::Rows { after, .. } = &mut ask.query.shape else { return Err(malformed()) };
            let repeated = after.as_ref() == Some(&resume);
            *after = Some(step::snapshot_resume(resume, repeated).ok_or_else(malformed)?);
            ask.after = None;
        }
        Answer::SectionRows { rows, resume } => {
            let repeated = ask.after.as_ref() == Some(&resume);
            ask.after = Some(step::snapshot_resume(resume, repeated).ok_or_else(malformed)?);
            result.extend(rows);
        }
        _ => return Err(malformed()),
    }
    Ok(true)
}

fn requires_snapshot(page: &FollowedPage) -> bool {
    use step::Image;
    page.commits.iter().flat_map(|group| &group.events).any(|event| step::rebuild_rows(match event {
        ChangeEvent::Unnamed { .. } => Image::Unnamed,
        ChangeEvent::Row { change, .. } => match &change.action {
            ChangeAction::Schema => Image::Schema,
            ChangeAction::Touched => Image::Touched,
            ChangeAction::Put(_) | ChangeAction::Delete | ChangeAction::Erased
            | ChangeAction::ErasedAddress | ChangeAction::InstantSeries(_) => Image::Row,
        },
        ChangeEvent::ErasedRange { .. } => Image::Range,
    }))
}
