//! Whole commits across selections, and a snapshot when history cannot bridge the cursor.
use std::{collections::BTreeMap, sync::Arc};

use futures::{FutureExt, future::select_all};
use rtdb_client_api::{
    AdapterRow, Anomaly, Ask, ChangeEvent, CursorEnd, Cut, ReadAt, ReadRequest, Version,
    changes::{ChangeAction, ChangeGroup, whole::coalesce}, interest::{ChangeProjection, Selection},
    query::{Answer, Projection, Query, Shape},
};

use super::{Followed, FollowedPage, Follower, InterestHub};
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
        if legs.is_empty() { return Err(invalid("A follower needs at least one selection")); }
        Ok(MultiFollower { legs, after })
    }

    /// The first answer replaces all rows. Subsequent commits carry full images.
    pub fn watch_rows(&self, selections: Vec<Selection>) -> Result<RowWatch, Anomaly> {
        if selections.is_empty() || selections.iter().any(|s| s.projection != ChangeProjection::Full) {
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

    pub async fn next(&mut self) -> Result<Followed, Anomaly> {
        loop {
            let first = self.legs.iter().filter_map(|leg| leg.pending.as_ref().map(|page| page.through))
                .min_by_key(|cut| cut.basis.version());
            let Some(mut through) = first else {
                let (answer, index, rest) = select_all(self.legs.iter_mut().map(|leg| leg.reader.next().boxed())).await;
                drop(rest);
                match answer? {
                    Followed::Ended(end) => return Ok(self.end(end)),
                    Followed::Page(page) => self.legs.get_mut(index).ok_or_else(malformed)?.pending = Some(page),
                }
                continue;
            };
            for leg in &mut self.legs {
                if leg.pending.is_some() { continue; }
                match leg.reader.through(through.basis.version()).await? {
                    None => {}
                    Some(Followed::Ended(end)) => return Ok(self.end(end)),
                    Some(Followed::Page(page)) => {
                        if page.through.basis.version() < through.basis.version() { through = page.through; }
                        leg.pending = Some(page);
                    }
                }
            }
            self.after = through.basis.version();
            let mut commits = BTreeMap::<Version, Vec<_>>::new();
            for (index, leg) in self.legs.iter_mut().enumerate() {
                let Some(page) = &mut leg.pending else { continue };
                let count = page.commits.partition_point(|commit| commit.at <= self.after);
                for commit in page.commits.drain(..count) {
                    commits.entry(commit.at).or_default().extend(commit.events.iter().cloned().map(|event| {
                        let id = match &event {
                            ChangeEvent::Row { change, .. } => change.id.as_slice(),
                            ChangeEvent::ErasedRange { id, .. } => id.as_slice(),
                            ChangeEvent::Unnamed { .. } => &[],
                        };
                        (index as u64, rtdb_value::hash::ValueHash::hash_bytes_64(id, 0), event)
                    }));
                }
                if page.commits.is_empty() { leg.pending = None; }
            }
            let commits = commits.into_iter().map(|(at, events)| Arc::new(ChangeGroup { at, events: coalesce(events) })).collect();
            return Ok(Followed::Page(FollowedPage { through, commits }));
        }
    }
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
            if page.cut.basis.database != self.hub.0.source.id() || *cut.get_or_insert(page.cut) != page.cut || page.answers.len() != 1 {
                return Err(malformed());
            }
            let answer = page.answers.pop().ok_or_else(malformed)?;
            if answer.def.table != selection.table || answer.observation.is_some() { return Err(malformed()); }
            match answer.answer {
                Answer::Rows { rows, resume } => {
                    result.extend(rows);
                    let Some(resume) = resume else { return Ok(result) };
                    let Shape::Rows { after, .. } = &mut ask.query.shape else { return Err(malformed()) };
                    if after.as_ref() == Some(&resume) { return Err(malformed()); }
                    *after = Some(resume);
                    ask.after = None;
                }
                Answer::SectionRows { rows, resume } => {
                    if ask.after.as_ref() == Some(&resume) { return Err(malformed()); }
                    result.extend(rows);
                    ask.after = Some(resume);
                }
                _ => return Err(malformed()),
            }
        }
    }
}

fn requires_snapshot(page: &FollowedPage) -> bool {
    page.commits.iter().flat_map(|group| &group.events).any(|event| match event {
        ChangeEvent::Unnamed { .. } => true,
        ChangeEvent::Row { change, .. } => matches!(change.action, ChangeAction::Schema | ChangeAction::Touched),
        ChangeEvent::ErasedRange { .. } => false,
    })
}
