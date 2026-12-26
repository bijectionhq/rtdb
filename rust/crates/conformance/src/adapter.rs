//! Runner for a disposable database on a real RTDB adapter server.

mod due_scope;
mod erased_address;
mod family;
mod planning;
mod read_limits;
mod work;
mod submit;

use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use rtdb_adapter_api::{
    CellClient, DataClient,
    cell::v1 as cell,
    data::v1::{self as wire, refusal::Reason},
    typed,
};
use rtdb_typed::{
    erase::binding::{MemberSubjectPosition, SubjectPage},
    filter::Predicate,
    interest::Selection,
    model::{Defined, TableName},
    place_census::{Next, Start},
    query::{Answer, Query},
    submit::GlobalRef,
};
use rtdb_value::{
    coord::{DatabaseId, Version},
    place::{place_key_range, split_key},
    timestamp::Timestamp,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status, metadata::AsciiMetadataValue, transport::Channel};
use uuid::Uuid;

use crate::{Batch, CensusPage, Change, Database, Decision, Due, Interest, InterestEvents, ReactionDue, ReactionLane, Read, ReadAnswer, Result, Runner, SealedWindow};
use rtdb_typed::changes::lanes::LaneCount;

#[derive(Clone)]
pub struct Target {
    pub name: String,
    pub id: [u8; 16],
    pub writer_epoch: Option<u64>,
}

#[derive(Clone, Default)]
pub struct Metadata {
    pub authorization: Option<AsciiMetadataValue>,
    pub capability_chain: Option<AsciiMetadataValue>,
}

pub struct Adapter {
    route: family::Route,
    data: DataClient<Channel>,
    cell: CellClient<Channel>,
    metadata: Metadata,
    target: Target,
    child: Option<Target>,
    scope: Uuid,
    features: AsciiMetadataValue,
    definitions: BTreeMap<TableName, Defined>,
    receipts: BTreeMap<u64, (wire::Cut, wire::SealEvidence)>,
}

impl Adapter {
    pub const ROW_DUE_WAIT: Duration = Duration::from_secs(30);

    pub fn new(
        channel: Channel,
        target: Target,
        metadata: Metadata,
        features: &[&str],
    ) -> Result<Self> {
        Ok(Self {
            route: family::Route::Direct,
            data: DataClient::new(channel.clone()),
            cell: CellClient::new(channel),
            metadata,
            target,
            child: None,
            scope: Uuid::new_v4(),
            features: features.join(",").parse()?,
            definitions: BTreeMap::new(),
            receipts: BTreeMap::new(),
        })
    }

    pub async fn require_revision(&mut self, expected: &str) -> Result<()> {
        let request = self.request(wire::Empty {});
        let actual = self.data.capabilities(request).await?.into_inner().revision;
        if actual != expected {
            return Err(
                format!("expected deployed RTDB revision {expected}, got {actual:?}").into(),
            );
        }
        Ok(())
    }

    pub async fn serving_epoch(&mut self, expected: &str) -> Result<u64> {
        self.current_serving_epoch(Some(expected)).await
    }

    async fn current_serving_epoch(&mut self, expected: Option<&str>) -> Result<u64> {
        let request = self.request(cell::ServingScopeRequest {
            database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch,
        });
        let reply = self.cell.serving_scope(request).await?.into_inner();
        let Some(cell::serving_scope_reply::Outcome::Scope(scope)) = reply.outcome else {
            return Err("adapter refused the Atlas fixture's serving scope".into());
        };
        let reference = scope
            .r#ref
            .ok_or("adapter omitted the fixture's serving reference")?;
        if reply.database_id.as_ref() != self.target.id
            || reference.database_id.as_ref() != self.target.id
            || expected.is_some_and(|pool| scope.pool != pool)
        {
            return Err(
                "adapter serves a different database or pool than Atlas commissioned".into(),
            );
        }
        Ok(reference.writer_epoch)
    }

    /// Follow one interest from `after` until its feed is complete through `through`, then unregister it.
    /// Unregistering fences the stream, so an invalidation due at the bound is delivered before the acknowledgement.
    fn open(&self, after: u64, positioned: bool, cursor_pin: Option<u64>) -> wire::ChangesOpen {
        wire::ChangesOpen {
            database_id: Bytes::copy_from_slice(&self.target.id),
            after,
            limit_groups: 32,
            require_seal_evidence: false,
            database: self.target.name.clone(),
            event_pages: positioned.then(wire::ChangePageOptions::default),
            cursor_pin_id: cursor_pin,
            cursor_account: cursor_pin.map(|_| wire::PinAccount {
                holder: Bytes::from_static(b"conformance-cursors"), quota: Some(4),
            }),
            owner_scope: None,
            until: Some(wire::changes_open::Until::of(None)),
            pin_id: None,
            holds_nothing: false,
        }
    }

    async fn feed(
        &mut self, after: u64, through: u64, target: wire::interest::Target, positioned: bool, cursor_pin: Option<u64>,
    ) -> Result<InterestEvents> {
        use wire::{changes_command::Command, changes_reply::Outcome};
        use rtdb_typed::interest::ChangeProjection;
        let registration = match &target {
            wire::interest::Target::Selection(selection) => match typed::change_selection(selection)? {
                typed::ChangeSelection::Rows(rows) => Some(rows),
                typed::ChangeSelection::Indexed(_) => None,
            },
            _ => None,
        };
        let projection = match &target {
            wire::interest::Target::Selection(selection) => typed::change_projection(selection)?,
            wire::interest::Target::KeyedRows(rows) if rows.ids_only => ChangeProjection::Ids,
            _ => ChangeProjection::Full,
        };
        let (send, receive) = tokio::sync::mpsc::channel(3);
        send.send(wire::ChangesCommand { command: Some(Command::Open(self.open(after, positioned, cursor_pin))) }).await?;
        send.send(typed::changes::register_authority(1, wire::InterestAuthority {
            capability_chain: self.metadata.capability_chain.as_ref().map_or_else(Bytes::new, |value| {
                Bytes::copy_from_slice(value.as_encoded_bytes())
            }),
            writer_epoch: self.target.writer_epoch,
        })).await?;
        send.send(wire::ChangesCommand {
            command: Some(Command::RegisterInterest(wire::RegisterInterest {
                interest: Some(wire::Interest { id: Some(1), target: Some(target) }),
                authority_handle: Some(1),
            })),
        }).await?;
        let request = self.request(ReceiverStream::new(receive));
        let mut feed = self.data.changes(request).await?.into_inner();
        let mut observed = InterestEvents::default();
        let mut unregistered = false;
        loop {
            let reply = feed.message().await?.ok_or("adapter changes ended before its bound")?;
            match reply.outcome.ok_or("missing changes outcome")? {
                Outcome::AuthorityRegistered(registered) if registered.handle == 1 => {}
                Outcome::Registered(registered) if registered.id == 1 && registered.after == after => {}
                Outcome::Ended(ended) if ended.id == 1 => {}
                Outcome::CursorPinned(pinned) if cursor_pin.is_some()
                    && pinned.cursor.as_ref().is_some_and(|cursor| cursor.position == Some(after)) => {}
                Outcome::FloorsAdvanced(_) | Outcome::RetainedFloorAdvanced(_) => {}
                Outcome::WitnessInvalidated(invalidated) if invalidated.id == 1 && observed.invalidated.is_none() => {
                    let cut = invalidated.observed.ok_or("an invalidation lacks its observed cut")?.told().map_err(|refused| refused.to_string())?;
                    observed.invalidated = Some(cut.position);
                }
                Outcome::Unregistered(1) if unregistered => return Ok(observed),
                Outcome::Page(page) if !unregistered => {
                    let end = page.through.as_ref().ok_or("changes page lacks its bound")?.told().map_err(|refused| refused.to_string())?.position;
                    for range in &page.range_completeness {
                        if range.interest != 1 {
                            return Err("range completeness names another interest".into());
                        }
                        let start = range.range.as_ref().ok_or("range completeness lacks its range")?.start.to_vec();
                        let delivered = observed.ranges.entry(start).or_default();
                        *delivered = (*delivered).max(range.complete_through.min(through));
                    }
                    for group in typed::changes::from_wire(&page, &self.definitions, |id| (id == 1).then_some(&projection))?.into_iter().filter(|group| group.at.0 <= through) {
                        for event in group.events {
                            if event.interest != 1 {
                                return Err("unexpected changes interest".into());
                            }
                            let matched = match &registration {
                                Some(selection) => event.check_transition(
                                    selection, rtdb_value::coord::Cut::new(self.target.id, group.at.0),
                                )?.map(|value| value.matched),
                                None if event.transition.is_none() => None,
                                None => return Err("unexpected change transition".into()),
                            };
                            let change = match event.change {
                                typed::changes::HostedChange::Row(change) => Change {
                                    matched, place: change.place, id: change.id, before: change.before, action: change.action,
                                },
                                typed::changes::HostedChange::ErasedAddress { .. } => Change {
                                    matched, place: Vec::new(), id: Vec::new(), before: Vec::new(),
                                    action: rtdb_typed::changes::ChangeAction::ErasedAddress,
                                },
                                other => return Err(format!("unexpected change {other:?}").into()),
                            };
                            observed.events.push((group.at.0, change));
                        }
                    }
                    if end >= through && page.through_event.is_none() {
                        unregistered = true;
                        send.send(wire::ChangesCommand { command: Some(Command::Unregister(1)) }).await?;
                    }
                }
                Outcome::Page(_) => {}
                other => return Err(format!("unexpected changes outcome {other:?}").into()),
            }
        }
    }

    /// Pending dues of one key range, polled until any appear or the due wait passes.
    async fn pending_dues(
        &mut self, table: &TableName, start: Vec<u8>, end: Option<Vec<u8>>, through: Timestamp,
    ) -> Result<Vec<wire::RowDueEvent>> {
        use wire::pending_row_dues_reply::Outcome;
        self.wait_until(through).await?;
        let mut query = wire::PendingRowDuesRequest {
            database_id: Bytes::copy_from_slice(&self.target.id),
            range: Some(wire::KeyRange { table: Some(typed::table_to_wire(table)), start: start.into(), end: end.map(Into::into) }),
            continuation: None,
            limit: 1,
            writer_epoch: self.target.writer_epoch,
            ..Default::default()
        };
        let until = tokio::time::Instant::now() + Self::ROW_DUE_WAIT;
        let mut dues = Vec::new();
        loop {
            let request = self.request(query.clone());
            let reply = self.data.pending_row_dues(request).await?.into_inner();
            let Some(Outcome::Page(page)) = reply.outcome else {
                return Err(format!("unexpected due reply {reply:?}").into());
            };
            use wire::pending_row_dues_page::Remainder;
            use rtdb_typed::pending::PendingCut;
            let position = page.through.as_ref().map(|cut| {
                if cut.database_id.as_ref() != self.target.id.as_slice() { return Err("foreign pending cut"); }
                cut.position.ok_or("missing pending position")
            }).transpose()?;
            let opening = PendingCut::classify(
                position, |at| *at, page.inherited.is_some(), page.terminal,
                page.last_restore.is_some() || page.inherited_restore.is_some(), !page.dues.is_empty(),
            ).ok_or("contradictory pending evidence")?;
            let exact = matches!(opening, PendingCut::Exact(_));
            if page.sealed.is_some() != exact || page.frame.is_some() != exact {
                return Err("wrong pending frame or seal for cut".into());
            }
            if page.dues.len() > 1 { return Err("pending page exceeded its limit".into()); }
            let clipped = matches!(&page.remainder, Some(Remainder::Continuation(_)));
            if page.remainder.is_none() || (clipped && page.dues.is_empty()) {
                return Err("pending page omitted its frontier".into());
            }
            dues.extend(page.dues);
            if clipped {
                let next = page.watermark.ok_or("missing pending watermark")?;
                if next.is_empty() || query.watermark.as_ref() == Some(&next) {
                    return Err("pending watermark did not advance".into());
                }
                query.watermark = Some(next);
                continue;
            }
            if !dues.is_empty() || tokio::time::Instant::now() >= until {
                return Ok(dues);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        self.route.target(&mut request);
        let headers = request.metadata_mut();
        if let Some(authorization) = &self.metadata.authorization {
            headers.insert("authorization", authorization.clone());
        }
        if let Some(chain) = &self.metadata.capability_chain {
            headers.insert("x-rtdb-capability-chain", chain.clone());
        }
        if !self.features.is_empty() {
            headers.insert("x-rtdb-require", self.features.clone());
        }
        request
    }
}

impl Runner for Adapter {
    async fn place_census(&mut self, table: &TableName, start: Start, limit: NonZeroUsize, hold: Option<u64>) -> Result<CensusPage> {
        use wire::{place_census_reply, place_census_request};

        let epoch = match self.target.writer_epoch {
            Some(epoch) => epoch,
            None => self.current_serving_epoch(None).await?,
        };
        let request = self.request(wire::PlaceCensusRequest {
            database: self.target.name.clone(), database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: Some(epoch), table: Some(typed::table_to_wire(table)),
            limit: u32::try_from(limit.get())?,
            start: match start {
                Start::Head => None,
                Start::At(at) => Some(place_census_request::Start::At(at)),
                Start::Resume(token) => Some(place_census_request::Start::Continuation(token.into())),
            },
            pin_id: hold,
        });
        let reply = self.data.place_census(request).await?.into_inner();
        let cut = reply.cut.ok_or("census omitted its cut")?.told().map_err(|refused| refused.to_string())?;
        if cut.database != self.target.id {
            return Err("census named another database".into());
        }
        let next = match (reply.next, reply.range_witness, hold) {
            (Some(place_census_reply::Next::Continuation(token)), None, None) => Next::Continuation(token.to_vec()),
            (Some(place_census_reply::Next::Witness(token)), None, None) => Next::Witness(token.to_vec()),
            (Some(place_census_reply::Next::Continuation(token)), Some(witness), Some(_)) => {
                Next::HeldRange { continuation: Some(token.to_vec()), witness: witness.to_vec() }
            }
            (None, Some(witness), Some(_)) => Next::HeldRange { continuation: None, witness: witness.to_vec() },
            _ => return Err("the census page does not match its hold".into()),
        };
        Ok(CensusPage { position: cut.position, places: reply.places.into_iter().map(|place| place.to_vec()).collect(), next })
    }

    async fn submit(&mut self, batch: &Batch) -> Result<Decision> {
        self.submit_batch(batch).await
    }

    async fn submit_on(&mut self, database: Database, batch: &Batch) -> Result<Decision> {
        match database {
            Database::Parent => self.submit_batch(batch).await,
            Database::Fork => Err("fork submit requires a disposable database outside the shared fixture".into()),
        }
    }

    fn database_id(&self, database: Database) -> Result<DatabaseId> {
        let target = match database {
            Database::Parent => &self.target,
            Database::Fork => self.child.as_ref().ok_or("adapter fork was not attached")?,
        };
        Ok(DatabaseId(target.id))
    }

    fn binding_cell(&self, _place: &[u8], _subject: &[u8; 32]) -> Result<u64> {
        Err("binding cell lookup requires the embedded engine".into())
    }

    async fn family_subject_member_page(
        &mut self,
        _database: Database,
        _routes: &Predicate,
        _subject: [u8; 32],
        _ceiling: Option<u64>,
        _limit: u32,
        _position: Option<MemberSubjectPosition>,
    ) -> Result<SubjectPage> {
        Err("family subject member page requires the embedded engine".into())
    }

    async fn pin_feed(&mut self, pin: u64, after: u64, until: Timestamp) -> Result<()> {
        use wire::pin_feed_reply::Outcome;

        let request = self.request(wire::PinFeedRequest {
            database_id: Bytes::copy_from_slice(&self.target.id), pin_id: Some(pin), after: Some(after),
            until_micros: Some(until.0), database: self.target.name.clone(),
            pin_class: rtdb_history::history_pin::PinClass::Read.number(), settlement: None, account: None,
        });
        let reply = self.data.pin_feed(request).await?.into_inner();
        match reply.outcome {
            Some(Outcome::Recorded(cut)) if cut.database_id.as_ref() == self.target.id => Ok(()),
            other => Err(format!("unexpected feed pin outcome {other:?}").into()),
        }
    }

    async fn reaction_layout(&mut self, reaction: Uuid) -> Result<(Version, LaneCount)> {
        let request = self.request(wire::LookupReactionLayoutRequest {
            database: self.target.name.clone(), database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch, id: Bytes::copy_from_slice(reaction.as_bytes()),
        });
        let reply = self.data.lookup_reaction_layout(request).await?.into_inner();
        if reply.cut.as_ref().is_none_or(|cut| cut.database_id.as_ref() != self.target.id) || reply.witness.is_empty() {
            return Err("the layout names another database or lacks its witness".into());
        }
        let generation = reply.layout_generation.filter(|at| *at != 0).ok_or("the layout lacks its generation")?;
        Ok((Version(generation), typed::changes::keyed::lane_count(reply.lane_count)?))
    }

    async fn reaction_dues(&mut self, table: &TableName, reaction: Uuid, through: Timestamp) -> Result<Vec<ReactionDue>> {
        use rtdb_typed::submit::reaction::ReactionAddress;

        let start = ReactionAddress::lane_prefix(reaction);
        let end = crate::prefix_end(&start);
        let dues = self.pending_dues(table, start, end, through).await?;
        dues.into_iter().map(|due| {
            let address = due.address.ok_or("missing due address")?;
            if typed::table(address.table.as_ref())? != *table || address.purpose != rtdb_history::row_deadline::REACTION_PURPOSE {
                return Err("the due is not this table's reaction".into());
            }
            Ok(ReactionDue { row_key: address.row_key.to_vec(), event: Uuid::from_slice(&due.event_id)? })
        }).collect()
    }

    async fn reaction_debt(&mut self, table: &TableName, reaction: Uuid, place: &[u8]) -> Result<crate::ReactionDebt> {
        use wire::reaction_debt_reply::Outcome;

        let request = self.request(wire::ReactionDebtRequest {
            database_id: Bytes::copy_from_slice(&self.target.id), table: Some(typed::table_to_wire(table)),
            reaction_id: Bytes::copy_from_slice(reaction.as_bytes()), place: Bytes::copy_from_slice(place),
        });
        match self.data.reaction_debt(request).await?.into_inner().outcome {
            Some(Outcome::Observation(debt)) if debt.through.as_ref().is_some_and(|cut| cut.database_id.as_ref() == self.target.id) => {
                let (Some(armed), Some(fired)) = (debt.armed, debt.fired) else {
                    return Err(format!("a reaction debt observation states both counts: {debt:?}").into());
                };
                Ok(crate::ReactionDebt { armed, fired, earliest_armed_at_micros: debt.earliest_armed_at_micros })
            }
            other => Err(format!("unexpected reaction debt outcome {other:?}").into()),
        }
    }

    async fn reaction_lane(&mut self, table: &TableName, due: &ReactionDue) -> Result<ReactionLane> {
        let request = self.request(wire::LookupReactionLaneRequest {
            database: self.target.name.clone(), database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch,
            address: Some(wire::RowDeadlineAddress {
                table: Some(typed::table_to_wire(table)), row_key: Bytes::copy_from_slice(&due.row_key),
                purpose: rtdb_history::row_deadline::REACTION_PURPOSE.into(),
            }),
            event_id: Bytes::copy_from_slice(due.event.as_bytes()),
            host: None,
        });
        let reply = self.data.lookup_reaction_lane(request).await?.into_inner();
        let guard = reply.guard.ok_or("the lane lookup lacks its guard")?;
        let guard = rtdb_typed::changes::lanes::LaneGuard {
            start: guard.start.ok_or("the lane guard lacks its start")?,
            layout_generation: Version(guard.layout_generation.ok_or("the lane guard lacks its layout generation")?),
            revised_at: Version(guard.revised_at.ok_or("the lane guard lacks its revision")?),
        };
        let range = typed::changes::keyed::hash_range(reply.lane_range.as_ref())?;
        Ok(ReactionLane {
            key: typed::changes::keyed::key_selector(reply.key.as_ref())?, guard, range: (range.start(), range.end()),
        })
    }

    async fn seal(&mut self) -> Result<()> {
        Err("a terminal seal needs a disposable database outside the shared fixture".into())
    }

    async fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> Result<SealedWindow> {
        use wire::sealed_changes_reply::Outcome;

        let request = self.request(wire::SealedChangesRequest {
            database_id: Bytes::copy_from_slice(&self.target.id), after, limit_groups: 32,
            interests: vec![wire::Interest { id: Some(1), target: Some(wire::interest::Target::Selection(typed::selection_to_wire(selection))) }],
            until: Some(wire::sealed_changes_request::Until::Terminal(wire::Empty {})), ..Default::default()
        });
        let reply = self.data.sealed_changes(request).await?.into_inner();
        let keys = |page: Option<&wire::RowChangePage>| -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            let page = page.ok_or("a sealed window lacks its page")?;
            let mut keys = Vec::new();
            for group in typed::changes::from_wire(page, &self.definitions, |id| (id == 1).then_some(&selection.projection))? {
                for event in group.events {
                    let typed::changes::HostedChange::Row(change) = event.change else { return Err("unexpected non-row sealed change".into()) };
                    keys.push((change.place, change.id));
                }
            }
            Ok(keys)
        };
        match reply.outcome.ok_or("missing sealed changes outcome")? {
            Outcome::IndexedPage(page) => Ok(SealedWindow { keys: keys(page.page.as_ref())?, registry_changed_at: None }),
            Outcome::RegistryChanged(changed) => {
                let pin = changed.registry_pin.and_then(|pin| pin.cut).ok_or("a registry change lacks its pin")?.told().map_err(|refused| refused.to_string())?;
                Ok(SealedWindow {
                    keys: keys(changed.prefix.as_ref().and_then(|prefix| prefix.page.as_ref()))?,
                    registry_changed_at: Some(pin.position),
                })
            }
            other => Err(format!("unexpected sealed changes outcome {other:?}").into()),
        }
    }

    async fn release_feed_pin(&mut self, pin: u64) -> Result<()> {
        use wire::release_feed_pin_reply::Outcome;

        let request = self.request(wire::ReleaseFeedPinRequest {
            database_id: Bytes::copy_from_slice(&self.target.id), pin_id: Some(pin), database: self.target.name.clone(),
        });
        match self.data.release_feed_pin(request).await?.into_inner().outcome {
            Some(Outcome::Released(_)) => Ok(()),
            other => Err(format!("unexpected feed pin release outcome {other:?}").into()),
        }
    }

    async fn read(&mut self, database: Database, at: Option<u64>, query: &Query) -> Result<Read> {
        let target = match database {
            Database::Parent => &self.target,
            Database::Fork => self.child.as_ref().ok_or("adapter fork was not attached")?,
        };
        let request = self.request(wire::ReadRequest {
            database: target.name.clone(),
            identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&target.id))),
            writer_epoch: target.writer_epoch,
            selector: at.map(rtdb_adapter_api::data::v1::read_request::Selector::At),
            queries: vec![typed::query_to_wire(query, None)?],
            require_cut_evidence: false,
            signed_cut: None,

            wait_millis: 10_000,
            report_work: false,
            require_audit_proof: false,
            expect_epochs: None,
            max_page_bytes: None,
            // The harness presents answers it observes as guards and held interests: every read is transactional.
            record_answers: true,
            unwitnessed: false,
        });
        let mut stream = match self.data.read(request).await {
            Ok(reply) => reply.into_inner(),
            Err(status) => return refused_read(status_reason(&status)?, query, at),
        };
        let reply = match stream.message().await {
            Ok(reply) => reply.ok_or("empty adapter read stream")?,
            Err(status) => return refused_read(status_reason(&status)?, query, at),
        };
        if reply.database_id.as_ref() != target.id {
            return Err("adapter read names another database".into());
        }
        let page = match reply.outcome.ok_or("missing adapter read outcome")? {
            wire::read_reply::Outcome::Page(page) => page,
            wire::read_reply::Outcome::Refusal(refusal) => {
                return refused_read(
                    refusal.reason.ok_or("read refusal lacks its reason")?,
                    query,
                    at,
                );
            }
        };
        if !page.complete || stream.message().await?.is_some() {
            return Err("expected one complete adapter read page".into());
        }
        let cut = page.cut.ok_or("read page lacks its cut")?.told().map_err(|refused| refused.to_string())?;
        let [answer]: [_; 1] = page
            .answers
            .try_into()
            .map_err(|_| "expected one read answer")?;
        let def = match answer.answer.as_ref() {
            Some(wire::answer::Answer::Described(described)) => typed::described(described)?.def,
            _ => {
                let wire_def = page
                    .definitions
                    .iter()
                    .find(|def| {
                        def.table.as_ref().is_some_and(|table| {
                            table.schema == query.predicate.table.schema
                                && table.name == query.predicate.table.name
                        })
                    })
                    .ok_or("missing read table definition")?;
                typed::definition(wire_def)?.def
            }
        };
        let decoded = typed::answer(&def, &answer)?;
        let answer = match decoded.answer {
            Answer::Rows { rows, resume: None } => {
                ReadAnswer::Rows(rows.into_iter().map(|(row, _)| row).collect())
            }
            Answer::Ranked(page) if page.resume.is_none() => {
                ReadAnswer::Ranked(page.rows.into_iter().map(|((row, _), _)| row).collect())
            }
            Answer::Nearest { page, .. } if page.resume.is_none() => {
                ReadAnswer::Nearest(page.rows.into_iter().map(|((row, _), _)| row).collect())
            }
            Answer::Fused { page, .. } if page.resume.is_none() => {
                ReadAnswer::Fused(page.rows.into_iter().map(|(hit, _)| hit.row.0).collect())
            }
            Answer::Count(value) => ReadAnswer::Count(value),
            Answer::Groups(groups) => ReadAnswer::Groups(groups),
            Answer::Total { count, sums } => ReadAnswer::Total { count, sums },
            Answer::Described(description) => ReadAnswer::Described(description),
            Answer::EmptyRange { first_occupied } => ReadAnswer::EmptyRange { first_occupied },
            Answer::FirstExpiry(first) => ReadAnswer::FirstExpiry(first),
            other => return Err(format!("unexpected adapter read answer {other:?}").into()),
        };
        Ok(Read {
            position: cut.position,
            answer,
            witness: decoded.section_footprint.and_then(|footprint| footprint.derived).map(|seal| seal.to_vec()),
            recorded_answer: decoded.recorded_answer.map(|seal| rtdb_typed::recorded_answer::AnswerObservation {
                sealed: seal.to_vec(), recipe: decoded.answer_recipe.to_vec(),
            }),
            count_contributors: decoded.count_contributors,
        })
    }

    async fn changes(
        &mut self,
        after: u64,
        through: u64,
        selection: &Selection,
    ) -> Result<Vec<Change>> {
        let target = wire::interest::Target::Selection(typed::selection_to_wire(selection));
        let observed = self.feed(after, through, target, false, None).await?;
        if observed.invalidated.is_some() {
            return Err("an ordinary selection was invalidated".into());
        }
        Ok(observed.events.into_iter().map(|(_, change)| change).collect())
    }

    async fn interest_events(&mut self, after: u64, through: u64, interest: &Interest) -> Result<InterestEvents> {
        let target = match interest {
            Interest::Selection(selection) => wire::interest::Target::Selection(typed::selection_to_wire(selection)),
            Interest::HeldAnswer { sealed, recipe: None } => wire::interest::Target::HeldAnswer(Bytes::copy_from_slice(sealed)),
            Interest::HeldAnswer { sealed, recipe: Some(recipe) } => {
                wire::interest::Target::HeldAnswerWithRecipe(wire::interest::HeldAnswerWithRecipe {
                    handle: Bytes::copy_from_slice(sealed), answer_recipe: Bytes::copy_from_slice(recipe),
                })
            }
        };
        self.feed(after, through, target, true, None).await
    }

    async fn enroll_cursor(&mut self, pin: u64, after: u64) -> Result<()> {
        use wire::{changes_command::Command, changes_reply::Outcome};
        let (send, receive) = tokio::sync::mpsc::channel(1);
        send.send(wire::ChangesCommand { command: Some(Command::Open(self.open(after, false, Some(pin)))) }).await?;
        let request = self.request(ReceiverStream::new(receive));
        let mut feed = self.data.changes(request).await?.into_inner();
        match feed.message().await?.and_then(|reply| reply.outcome) {
            Some(Outcome::CursorPinned(pinned))
                if pinned.cursor.as_ref().is_some_and(|cursor| cursor.position == Some(after) && cursor.event.is_none()) => Ok(()),
            other => Err(format!("expected the enrolled cursor pin, received {other:?}").into()),
        }
    }

    async fn pinned_changes(&mut self, pin: u64, after: u64, through: u64, selection: &Selection) -> Result<Vec<Change>> {
        let target = wire::interest::Target::Selection(typed::selection_to_wire(selection));
        let observed = self.feed(after, through, target, false, Some(pin)).await?;
        Ok(observed.events.into_iter().map(|(_, change)| change).collect())
    }

    async fn global_changes(
        &mut self, keys: &std::collections::BTreeSet<Vec<u8>>, resume: Option<rtdb_typed::submit::global_changes::Cursor>,
    ) -> Result<rtdb_typed::submit::global_changes::Page> {
        use rtdb_typed::submit::global_changes::{Change, Cursor, Page};

        let body = wire::SubscribeGlobalChangesRequest {
            database: self.target.name.clone(), database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch, keys: keys.iter().map(|key| Bytes::copy_from_slice(key)).collect(),
            resume: resume.map(|cursor| wire::GlobalChangesCursor {
                position: cursor.position.0, incarnation: cursor.incarnation.bytes().to_vec().into(),
            }),
        };
        let request = self.request(body);
        let mut pages = self.data.subscribe_global_changes(request).await?.into_inner();
        let page = pages.message().await?.ok_or("named global subscription has no first page")?;
        let cursor = page.cursor.ok_or("named global page has no cursor")?;
        let incarnation = typed::fences::incarnation(&cursor.incarnation)?;
        if incarnation.database.0 != self.target.id {
            return Err("named global cursor carries another database's incarnation".into());
        }
        Ok(Page {
            cursor: Cursor { position: Version(cursor.position), incarnation },
            changes: page.changes.into_iter().map(|change| Change {
                key: change.key.to_vec(), generation: Version(change.generation),
            }).collect(),
        })
    }

    async fn global_generations(&mut self, at: u64, records: &[GlobalRef]) -> Result<Vec<(GlobalRef, Option<Version>)>> {
        let request = self.request(wire::ReadGlobalGenerationsRequest {
            database: self.target.name.clone(), database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch, at: Some(at),
            records: records.iter().map(typed::global_ref_to_wire).collect::<std::result::Result<_, _>>()?,
        });
        let reply = self.data.read_global_generations(request).await?.into_inner();
        let cut = reply.cut.ok_or("global generations response omitted its cut")?;
        if cut.position != Some(at) || cut.database_id.as_ref() != self.target.id {
            return Err("global generations response names another cut".into());
        }
        reply.entries.into_iter().map(|entry| {
            let record = typed::global_ref_from_wire(&entry.record.ok_or("global generations entry omitted its record")?)?;
            Ok((record, entry.generation.map(Version)))
        }).collect()
    }

    async fn dues(
        &mut self,
        table: &TableName,
        place: &[u8],
        through: Timestamp,
    ) -> Result<Vec<Due>> {
        let (start, end) = place_key_range(place).ok_or("invalid due range place")?;
        self.pending_dues(table, start, end, through).await?.into_iter().map(|due| {
            let address = due.address.ok_or("missing due address")?;
            if typed::table(address.table.as_ref())? != *table {
                return Err("due names another table".into());
            }
            let (place, id) = split_key(&address.row_key).ok_or("invalid due key")?;
            Ok(Due { place: place.to_vec(), id: id.to_vec(), role: address.purpose })
        }).collect()
    }

    async fn await_coverage(&mut self, query: &Query, until: Timestamp) -> Result<()> {
        loop {
            let read = self.read(Database::Parent, None, query).await?;
            let ReadAnswer::Described(description) = read.answer else {
                return Err("expected Describe".into());
            };
            let [stage] = description.staged.as_slice() else {
                return Err("expected one live stage".into());
            };
            if stage.coverage.complete() {
                return Ok(());
            }
            if now() >= until {
                return Err(format!(
                    "stage never reached complete coverage: {:?}",
                    stage.coverage
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn wait_until(&mut self, time: Timestamp) -> Result<()> {
        let remaining = time.0.saturating_sub(now().0);
        if let Ok(remaining) = u64::try_from(remaining) {
            tokio::time::sleep(Duration::from_micros(remaining)).await;
        }
        Ok(())
    }

    async fn raise_floor(&mut self, through: u64) -> Result<rtdb_history::history_pin::RaisedFloor<u64>> {
        let request = self.request(wire::RaiseFloorRequest {
            database: self.target.name.clone(),
            database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch,
            floor: Some(through),
        });
        let reply = self.data.raise_floor(request).await?.into_inner();
        let Some(wire::raise_floor_reply::Outcome::Raised(raised)) = reply.outcome else {
            return Err(format!("floor raise was refused: {reply:?}").into());
        };
        let answer = rtdb_adapter_api::evidence::floors::admit_raise(&self.target.id, through, &raised)?;
        Ok(rtdb_history::history_pin::RaisedFloor { floor: answer.floor.position, clamp: answer.clamp })
    }

    async fn fork(&mut self, at: u64) -> Result<()> {
        let (cut, seal) = self
            .receipts
            .get(&at)
            .cloned()
            .ok_or("fork requires an exact receipt")?;
        let id = Uuid::new_v4();
        let name = format!("conformance-{}", id.simple());
        let mut key = (now().0 / 1000 - 1_000).to_be_bytes().to_vec();
        key.extend_from_slice(id.as_bytes());
        key.extend_from_slice(&[0; 8]);
        let key = Bytes::from(key);
        let request = self.request(cell::ForkRequest {
            purpose: cell::ForkPurpose::Branch.into(),
            custody_edep: None,
            statement: None,
            bound_to: Some(cell::fork_request::BoundTo::ParentsAudience(wire::Empty {})),
            retry_key: key.clone(),
            mode: cell::LifecycleMode::Order as i32,
            parent_cut: Some(cut.clone()),
            parent_seal: Some(seal),
            child_database_id: Bytes::copy_from_slice(id.as_bytes()),
            feed_key: Bytes::new(),
            inherits: Some(cell::fork_request::Inherits::EveryRow(wire::Empty {})),
        });
        let reply = self.cell.fork(request).await?.into_inner();
        if !matches!(reply.outcome, Some(cell::fork_reply::Outcome::Forked(_))) {
            return Err(format!("fork was refused: {reply:?}").into());
        }
        let request = self.request(cell::AttachRequest {
            child_database_id: Bytes::copy_from_slice(id.as_bytes()),
            parent_cut: Some(cut),
            feed_key: Bytes::new(),
            fork_retry_key: key,
            name: Some(name.clone()),
            tenant_disposition: None,
            fresh_tenant_disposition: None,
            fresh_publication_consent: None,
        });
        let reply = self.cell.attach(request).await?.into_inner();
        if !matches!(
            reply.outcome,
            Some(cell::attach_reply::Outcome::Attached(_))
        ) {
            return Err(format!("fork attach was refused: {reply:?}").into());
        }
        self.child = Some(Target {
            name,
            id: *id.as_bytes(),
            writer_epoch: None,
        });
        Ok(())
    }
}

fn refused_read(reason: Reason, query: &Query, at: Option<u64>) -> Result<Read> {
    let answer = match reason {
        Reason::UnknownTable(reason)
            if typed::table(reason.table.as_ref())? == query.predicate.table =>
        {
            ReadAnswer::UnknownTable
        }
        Reason::InvalidPredicate(_) => ReadAnswer::InvalidQuery,
        other => return Err(format!("unexpected read refusal {other:?}").into()),
    };
    Ok(Read {
        position: at.unwrap_or(0),
        answer,
        witness: None,
        recorded_answer: None,
        count_contributors: None,
    })
}

fn status_reason(status: &Status) -> Result<Reason> {
    rtdb_adapter_api::status::decode_refusal(status)?
        .and_then(|details| details.reason)
        .ok_or_else(|| status.clone().into())
}

pub fn now() -> Timestamp {
    let since_epoch = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("system clock");
    Timestamp(i64::try_from(since_epoch.as_micros()).expect("system time fits in microseconds"))
}

impl crate::HostedCase {
    pub async fn run(self, adapter: &mut Adapter, pool: &str) -> Result<()> {
        match self {
            Self::OwnerCounter => adapter.owner_counter_contract(pool).await,
            Self::ReadRequestBytes => adapter.read_request_bytes().await,
            Self::ByteBudgetedSelectors => adapter.byte_budgeted_selectors().await,
            Self::DueScope => adapter.due_scope().await,
            Self::ErasedAddress => adapter.erased_address().await,
            Self::RefusalQueryWork => adapter.refusal_query_work().await,
            Self::RefusalSubmitWork => adapter.refusal_submit_work().await,
            Self::AnswerRecipeBudget => adapter.shared_answer_recipe_budget().await,
            Self::OrderedUnitBindingProposals => adapter.ordered_proposals().await,
            Self::UnitBindingLineage => adapter.binding_lineage().await,
            Self::UnitBindingAdoption => adapter.binding_adoption().await,
            Self::FamilySubjectHits => adapter.family_subject_hits().await,
            Self::FamilyMemberRelay => adapter.family_member_relay().await,
            Self::PlanJoinOrder => adapter.plan_join_order().await,
            Self::UnwitnessedRead => adapter.unwitnessed_read().await,
        }
    }
}

impl Adapter {
    /// R126 fold and sweep over the revision-bound Atlas fixture.
    async fn owner_counter_contract(&mut self, pool: &str) -> Result<()> {
        use rtdb_adapter_api::evidence::certificate::exact_applied_frame;
        use rtdb_typed::{
            owner_counter::{Add, Key},
            submit::Mutation,
        };
        use submit::SubmitTerminal;
        use wire::submit_reply::Outcome;

        let epoch = self.serving_epoch(pool).await?;
        if epoch == 0 {
            return Err("The fixture moved before the owner counter case".into());
        }
        let end = now().0 + 5_000_000;
        let close = end + 1_000_000;
        let scope = self.scope.as_bytes().to_vec();
        let counter = Mutation::AddOwnerCounter(Add {
            key: Key {
                window_end_micros: end,
                scope: scope.clone(),
            },
            close_at_micros: close,
            amount: 7,
        });
        let batch = Batch {
            at: now(),
            retry: 1,
            guards: Vec::new(),
            ops: vec![counter],
            alternative: None,
            within: None,
            generation_lease: None,
        };
        let position = match (
            self.submit_batch(&batch).await?,
            self.submit_batch(&batch).await?,
        ) {
            (Decision::Applied(first), Decision::Applied(retry))
                if first.position == retry.position =>
            {
                first.position
            }
            _ => return Err("The owner counter append did not replay the same decision".into()),
        };
        let delay = u64::try_from(close.saturating_sub(now().0).max(0))?;
        tokio::time::sleep(Duration::from_micros(delay) + Duration::from_secs(2)).await;
        let sweep = wire::OwnerCounterPageRequest {
            database: self.target.name.clone(),
            database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: epoch,
            owner: Some(0),
            continuation: Bytes::new(),
            due_through_micros: Some(close),
        };
        let (counter, incarnation, owner_epoch) = self
            .sweep_owner_counter(sweep.clone(), &scope, position, None, None)
            .await?
            .ok_or("The sweep did not find the committed owner counter")?;
        let address = wire::OwnerCounterAddress {
            database_id: sweep.database_id.clone(),
            owner: sweep.owner,
            epoch: owner_epoch,
            window_end_micros: end,
            scope: scope.clone().into(),
            // The caller learns its own actor from the page, which only an unrestricted reader receives.
            actor: counter.address.as_ref().map(|address| address.actor.clone()).unwrap_or_default(),
        };
        if counter.address.as_ref() != Some(&address)
            || counter.revision != position
            || counter.attempt != 0
            || counter.amount.as_ref() != 7u128.to_be_bytes()
        {
            return Err(
                "The sweep did not return the exact closed counter from the committed append"
                    .into(),
            );
        }

        let wrong = counter
            .revision
            .checked_add(1)
            .ok_or("Owner counter revision exhausted")?;
        let mut retired = None;
        for (revision, retry) in [(wrong, 200), (counter.revision, 201)] {
            let retry_key = [scope.as_slice(), &[retry]].concat();
            let request = wire::SubmitRequest {
                database: self.target.name.clone(),
                database_id: Bytes::copy_from_slice(&self.target.id),
                bound: Some(wire::submit_request::Bound::of(Some(epoch))),
                retry_identity: Some(wire::RetryKey {
                    kind: Some(wire::retry_key::Kind::Perpetual(retry_key.into())),
                }),
                incarnation: Some(wire::submit_request::Incarnation::of(Some(incarnation.clone()))),
                mutations: vec![wire::Mutation {
                    bound_debits: Vec::new(),
                    op: Some(wire::mutation::Op::SettleOwnerCounter(
                        wire::OwnerCounterSettlement {
                            address: Some(address.clone()),
                            revision,
                            serving_owner: Some(0),
                            outcome: Some(wire::owner_counter_settlement::Outcome::Retire(
                                wire::Empty {},
                            )),
                        },
                    )),
                }],
                within: Some(wire::HistoryWindow::open()), ..Default::default()
            };
            let (reply, decided) = match self.submit_terminal(request).await? {
                SubmitTerminal::Reply(reply, decided) => (reply, decided),
                SubmitTerminal::RefusalStatus(status) => return Err(status.into()),
            };
            match reply.outcome {
                Some(Outcome::Applied(applied)) if revision == counter.revision => {
                    let opening = exact_applied_frame(&applied, self.target.id)?;
                    let settled = opening.version;
                    if opening.owner != address.owner
                        || settled <= counter.revision
                        || decided.is_some_and(|progress| progress != settled)
                    {
                        return Err(
                            "Owner counter settlement did not advance to its recorded cut".into(),
                        );
                    }
                    retired = Some(settled);
                }
                Some(Outcome::Refusal(refusal))
                    if revision == wrong
                        && decided.is_none()
                        && refusal.effect() == wire::refusal::Effect::NotApplied
                        && refusal.recorded_cut.is_none()
                        && matches!(refusal.reason, Some(Reason::InvalidRequest(_))) => {}
                outcome => {
                    return Err(
                        format!("Unexpected owner counter settlement outcome: {outcome:?}").into(),
                    );
                }
            }
        }
        let retired = retired.ok_or("Missing exact owner counter retirement evidence")?;
        let sweep = wire::OwnerCounterPageRequest {
            due_through_micros: Some(i64::MAX),
            ..sweep
        };
        if self
            .sweep_owner_counter(sweep, &scope, retired, Some(incarnation), Some(owner_epoch))
            .await?
            .is_some()
        {
            return Err("The exact settlement left the owner counter pending".into());
        }
        Ok(())
    }

    async fn sweep_owner_counter(
        &mut self,
        mut sweep: wire::OwnerCounterPageRequest,
        scope: &[u8],
        through: u64,
        mut incarnation: Option<Bytes>,
        mut owner_epoch: Option<u64>,
    ) -> Result<Option<(wire::owner_counter_page::Counter, Bytes, u64)>> {
        loop {
            let request = self.request(sweep.clone());
            let page = self.data.owner_counter_page(request).await?.into_inner();
            let cut = page
                .through
                .ok_or("The owner counter sweep omitted its cut")?
                .told().map_err(|refused| refused.to_string())?;
            if cut.database.as_slice() != sweep.database_id.as_ref()
                || cut.position < through
                || page.incarnation.is_empty()
                || page.owner_epoch == 0
                || owner_epoch.is_some_and(|epoch| epoch != page.owner_epoch)
                || incarnation
                    .as_ref()
                    .is_some_and(|expected| *expected != page.incarnation)
            {
                return Err("The owner counter sweep did not cover its cut and incarnation".into());
            }
            if page.deferred {
                return Err("The owner counter sweep contains deferred addresses".into());
            }
            if page.counters.len() > rtdb_typed::owner_counter::PAGE_SIZE {
                return Err("The owner counter sweep exceeded its page size".into());
            }
            let mut matching = None;
            for row in page.counters {
                let address = typed::owner_counter::address_from_wire(
                    row.address
                        .as_ref()
                        .ok_or("The owner counter sweep omitted a row's address")?,
                )?;
                if address.tenure.database.0 != self.target.id
                    || row.revision == 0
                    || row.revision > cut.position
                    || row.amount.len() != 16
                {
                    return Err("The owner counter sweep returned an invalid row".into());
                }
                if address.key.scope.as_slice() == scope && matching.replace(row).is_some() {
                    return Err("The owner counter sweep repeated the fixture counter".into());
                }
            }
            if let Some(counter) = matching {
                return Ok(Some((counter, page.incarnation, page.owner_epoch)));
            }
            if page.continuation.is_empty() {
                return Ok(None);
            }
            if page.continuation == sweep.continuation {
                return Err("The owner counter sweep did not advance".into());
            }
            incarnation = Some(page.incarnation);
            owner_epoch = Some(page.owner_epoch);
            sweep.continuation = page.continuation;
        }
    }
}
