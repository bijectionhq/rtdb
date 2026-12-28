//! Runner for a disposable database on a real RTDB adapter server.

mod erased_address;
mod family;
mod read_limits;
mod rules;
mod work;
mod submit;

use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use rtdb_adapter_api::{
    AdminClient, RtdbClient,
    v1::tables::{self as wire, Reason},
    typed,
};
use rtdb_client_api::filter::byte_match::same_bytes;
use rtdb_client_api::{interest::{ChangeProjection, Selection}, model::{Defined, TableName}, query::{Answer, Query}};
use rtdb_client_api::DatabaseId;
use rtdb_value::timestamp::Timestamp;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Status, metadata::AsciiMetadataValue, transport::Channel};
use uuid::Uuid;

use rtdb_conformance::{Batch, Change, Database, Decision, Interest, InterestEvents, Read, ReadAnswer, Result, Runner, SealedWindow};

#[derive(Clone)]
pub struct Target {
    pub name: String,
    pub id: [u8; 16],
    pub writer_epoch: Option<u64>,
}

#[derive(Clone, Default)]
pub struct Metadata {
    pub authorization: Option<AsciiMetadataValue>,
}

pub struct Adapter {
    local: Option<Box<Adapter>>,
    data: RtdbClient<Channel>,
    admin: AdminClient<Channel>,
    metadata: Metadata,
    target: Target,
    child: Option<Target>,
    scope: Uuid,
    features: AsciiMetadataValue,
    definitions: BTreeMap<TableName, Defined>,
    receipts: BTreeMap<u64, (wire::Cut, wire::SealEvidence)>,
}

type WireAnswer = Answer<rtdb_client_api::AdapterRow, typed::SealedSectionCursor, Bytes>;

impl Adapter {
    pub fn new(
        channel: Channel,
        target: Target,
        metadata: Metadata,
        features: &[&str],
    ) -> Result<Self> {
        Ok(Self {
            local: None,
            data: RtdbClient::new(channel.clone()),
            admin: AdminClient::new(channel),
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
        let request = self.request(rtdb_adapter_api::v1::CapabilitiesRequest {});
        let actual = self.data.capabilities(request).await?.into_inner().revision;
        if !same_bytes(actual.as_bytes(), expected.as_bytes()) {
            return Err(
                format!("expected deployed RTDB revision {expected}, got {actual:?}").into(),
            );
        }
        Ok(())
    }

    pub async fn require_serving(&mut self) -> Result<()> {
        use rtdb_wire::admin::v1::{DatabaseStatusRequest, database_status::State};
        let request = self.request(DatabaseStatusRequest { database_id: self.target.id.to_vec() });
        let status = self.admin.database_status(request).await?.into_inner();
        if status.database_id != self.target.id || status.state() != State::Serving {
            return Err("the commissioned database is not serving".into());
        }
        Ok(())
    }

    fn open(&self, after: u64, positioned: bool) -> wire::ChangesOpen {
        wire::ChangesOpen {
            database_id: Bytes::copy_from_slice(&self.target.id),
            after,
            limit_groups: 32,
            require_seal_evidence: false,
            database: self.target.name.clone(),
            event_pages: positioned.then(wire::ChangePageOptions::default),
            owner_scope: None,
            until: Some(wire::changes_open::Until::of(None)),
        }
    }

    fn registration(target: &wire::interest::Target) -> Result<(Option<Selection>, ChangeProjection)> {
        use wire::interest::Target;
        Ok(match target {
            Target::Selection(selection) => {
                let rows = match typed::change_selection(selection)? {
                    typed::ChangeSelection::Rows(rows) => Some(rows),
                    typed::ChangeSelection::Indexed(_) => None,
                };
                (rows, typed::change_projection(selection)?)
            }
            Target::KeyedRows(rows) => (None, rules::implicit_projection(Some(rows.ids_only))),
            Target::LatestRows(_) | Target::Witnessed(_) | Target::HeldAnswer(_) =>
                (None, rules::implicit_projection(None)),
        })
    }

    fn notice(outcome: rtdb_adapter_api::v1::changes_frame::Outcome) -> rules::Notice<wire::RowChangePage, Option<wire::Cut>> {
        use rules::Notice;
        use rtdb_adapter_api::v1::changes_frame::Outcome;
        match outcome {
            Outcome::AuthorityRegistered(entry) => Notice::Authority(entry.handle),
            Outcome::Registered(entry) => Notice::Registered(entry.id, entry.after),
            Outcome::Ended(entry) => Notice::Ended(entry.id),
            Outcome::FloorsAdvanced(_) | Outcome::RetainedFloorAdvanced(_) => Notice::Floors,
            Outcome::WitnessInvalidated(entry) => Notice::Invalidated(entry.id, entry.observed),
            Outcome::Unregistered(id) => Notice::Unregistered(id),
            Outcome::Page(page) => Notice::Page(page),
            _ => Notice::Unexpected,
        }
    }

    async fn subscribe(&mut self, after: u64, target: wire::interest::Target, positioned: bool)
        -> Result<(tokio::sync::mpsc::Sender<rtdb_adapter_api::v1::ChangesRequest>, tonic::Streaming<rtdb_adapter_api::v1::ChangesFrame>)> {
        use rtdb_adapter_api::v1::changes_request::Command;
        let (send, receive) = tokio::sync::mpsc::channel(3);
        send.send(rtdb_adapter_api::v1::ChangesRequest { command: Some(Command::Open(self.open(after, positioned))) }).await?;
        send.send(typed::changes::register_authority(1, wire::InterestAuthority {
            writer_epoch: self.target.writer_epoch,
        })).await?;
        send.send(rtdb_adapter_api::v1::ChangesRequest {
            command: Some(Command::RegisterInterest(wire::RegisterInterest {
                interest: Some(wire::Interest { id: Some(1), target: Some(target) }),
                authority_handle: Some(1),
            })),
        }).await?;
        let request = self.request(ReceiverStream::new(receive));
        let feed = self.data.changes(request).await?.into_inner();
        Ok((send, feed))
    }

    /// Follow one interest from `after` until its feed is complete through `through`, then unregister it.
    /// Unregistering fences the stream, so an invalidation due at the bound is delivered before the acknowledgement.
    async fn feed(
        &mut self, after: u64, through: u64, target: wire::interest::Target, positioned: bool,
    ) -> Result<InterestEvents> {
        use rules::Action;
        let (registration, projection) = Self::registration(&target)?;
        let (send, mut feed) = self.subscribe(after, target, positioned).await?;
        let mut observed = InterestEvents::default();
        let mut retiring = false;
        loop {
            let reply = feed.message().await?.ok_or("adapter changes ended before its bound")?;
            let notice = Self::notice(reply.outcome.ok_or("missing changes outcome")?);
            match rules::follow(notice, after, retiring, observed.invalidated.is_some()) {
                Action::Ignore => {}
                Action::Record(cut) => {
                    let cut = cut.ok_or("an invalidation lacks its observed cut")?.told().map_err(|refused| refused.to_string())?;
                    observed.invalidated = Some(cut.position);
                }
                Action::Finish => return Ok(observed),
                Action::Deliver(page) => {
                    retiring = self.deliver(&page, through, registration.as_ref(), &projection, &mut observed)?;
                    if retiring {
                        send.send(rtdb_adapter_api::v1::ChangesRequest { command: Some(rtdb_adapter_api::v1::changes_request::Command::Unregister(1)) }).await?;
                    }
                }
                Action::Reject => return Err("unexpected changes outcome".into()),
            }
        }
    }

    fn deliver(&self, page: &wire::RowChangePage, through: u64, registration: Option<&Selection>,
        projection: &ChangeProjection, observed: &mut InterestEvents) -> Result<bool> {
        let end = page.through.as_ref().ok_or("changes page lacks its bound")?.told().map_err(|refused| refused.to_string())?.position;
        for range in &page.range_completeness {
            if !rules::registered_interest(range.interest) {
                return Err("range completeness names another interest".into());
            }
            let start = range.range.as_ref().ok_or("range completeness lacks its range")?.start.to_vec();
            let delivered = observed.ranges.entry(start).or_default();
            *delivered = rules::range_progress(*delivered, range.complete_through, through);
        }
        let groups = typed::changes::from_wire(page, &self.definitions, |id| rules::projection_for(id, projection))?;
        for group in groups.into_iter().filter(|group| rules::in_window(group.at.0, through)) {
            for event in group.events {
                let change = self.change(event, group.at.0, registration)?;
                observed.events.push((group.at.0, change));
            }
        }
        Ok(rules::reached(end, through, page.through_event.is_some()))
    }

    fn change(&self, event: typed::changes::InterestChange, at: u64, registration: Option<&Selection>) -> Result<Change> {
        if !rules::registered_interest(event.interest) { return Err("unexpected changes interest".into()); }
        let matched = match rules::transition_for(registration, event.transition.is_some()) {
            rules::Transition::Check(selection) => event.check_transition(selection, rtdb_storage_encoding::coord::Cut::new(self.target.id, at))?
                .map(|value| value.matched),
            rules::Transition::Absent => None,
            rules::Transition::Reject => return Err("unexpected change transition".into()),
        };
        match event.change {
            typed::changes::HostedChange::Row(change) => Ok(Change {
                matched, place: change.place, id: change.id, before: change.before, action: change.action,
            }),
            typed::changes::HostedChange::ErasedAddress { .. } => Ok(Change {
                matched, place: Vec::new(), id: Vec::new(), before: Vec::new(),
                action: rtdb_client_api::changes::ChangeAction::ErasedAddress,
            }),
            other => Err(format!("unexpected change {other:?}").into()),
        }
    }

    fn sealed_keys(&self, page: Option<&wire::RowChangePage>, selection: &Selection) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let page = page.ok_or("a sealed window lacks its page")?;
        let mut keys = Vec::new();
        for group in typed::changes::from_wire(page, &self.definitions, |id| rules::projection_for(id, &selection.projection))? {
            for event in group.events {
                let typed::changes::HostedChange::Row(change) = event.change else { return Err("unexpected non-row sealed change".into()) };
                keys.push((change.place, change.id));
            }
        }
        Ok(keys)
    }

    async fn receive_read(&mut self, request: Request<rtdb_adapter_api::v1::QueryRequest>, database: [u8; 16],
        query: &Query, at: Option<u64>) -> Result<Read> {
        let mut stream = match self.data.read(request).await {
            Ok(reply) => reply.into_inner(),
            Err(status) => return refused_read(status_reason(&status)?, query, at),
        };
        let reply = match stream.message().await {
            Ok(reply) => reply.ok_or("empty adapter read stream")?,
            Err(status) => return refused_read(status_reason(&status)?, query, at),
        };
        if !same_bytes(&reply.database_id, &database) {
            return Err("adapter read names another database".into());
        }
        Self::read_outcome(reply, stream, query, at).await
    }

    async fn read_outcome(reply: rtdb_adapter_api::v1::QueryFrame, mut stream: tonic::Streaming<rtdb_adapter_api::v1::QueryFrame>,
        query: &Query, at: Option<u64>) -> Result<Read> {
        let page = match reply.outcome.ok_or("missing adapter read outcome")? {
            rtdb_adapter_api::v1::query_frame::Outcome::Lookup(_) | rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(_) | rtdb_adapter_api::v1::query_frame::Outcome::Trailer(_) => return Err("unexpected query frame".into()),
            rtdb_adapter_api::v1::query_frame::Outcome::Page(page) => page,
            rtdb_adapter_api::v1::query_frame::Outcome::Refusal(refusal) => {
                return refused_read(
                    refusal.reason().ok_or("read refusal lacks its reason")?,
                    query,
                    at,
                );
            }
        };
        let extra = page.complete && stream.message().await?.is_some();
        if !rules::single_page(page.complete, extra) {
            return Err("expected one complete adapter read page".into());
        }
        Self::decode_page(page, query)
    }

    fn decode_page(page: wire::ReadPage, query: &Query) -> Result<Read> {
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
                            rules::same_table(table.schema == query.predicate.table.schema,
                                table.name == query.predicate.table.name)
                        })
                    })
                    .ok_or("missing read table definition")?;
                typed::definition(wire_def)?.def
            }
        };
        let decoded = typed::answer(&def, &answer)?;
        let answer = Self::project_answer(decoded.answer)?;
        Ok(Read {
            position: cut.position,
            answer,
            witness: decoded.section_footprint.and_then(|footprint| footprint.derived).map(|seal| seal.to_vec()),
            recorded_answer: decoded.recorded_answer.map(|seal| rtdb_client_api::AnswerObservation {
                sealed: seal.to_vec(), recipe: decoded.answer_recipe.to_vec(),
            }),
            count_contributors: decoded.count_contributors.map(contributors),
        })
    }

    fn project_answer(answer: WireAnswer) -> Result<ReadAnswer> {
        Ok(match answer {
            Answer::Count(value) => ReadAnswer::Count(value),
            Answer::Groups(groups) => ReadAnswer::Groups(groups),
            Answer::Total { count, sums } => ReadAnswer::Total { count, sums },
            Answer::Described(description) => ReadAnswer::Described(description),
            other => Self::project_rows(other)?,
        })
    }

    fn project_rows(answer: WireAnswer) -> Result<ReadAnswer> {
        use rules::CompleteRows;
        let page = rules::complete_rows(answer)
            .map_err(|other| format!("unexpected adapter read answer {other:?}"))?;
        Ok(match page {
            CompleteRows::Rows(rows) => ReadAnswer::Rows(rows.into_iter().map(|(row, _)| row).collect()),
            CompleteRows::Ranked(rows) => ReadAnswer::Ranked(rows.into_iter().map(|((row, _), _)| row).collect()),
            CompleteRows::Nearest(rows) => ReadAnswer::Nearest(rows.into_iter().map(|((row, _), _)| row).collect()),
            CompleteRows::Fused(rows) => ReadAnswer::Fused(rows.into_iter().map(|(hit, _)| hit.row.0).collect()),
        })
    }

    fn request<T>(&self, body: T) -> Request<T> {
        self.request_for(&self.target, body)
    }

    fn request_for<T>(&self, target: &Target, body: T) -> Request<T> {
        use rtdb_wire::grpc::database::{DatabaseTarget, target_database};
        let mut request = Request::new(body);
        target_database(&mut request, DatabaseTarget { database: DatabaseId(target.id), told: None });
        let headers = request.metadata_mut();
        if let Some(authorization) = &self.metadata.authorization {
            headers.insert("authorization", authorization.clone());
        }
        if !self.features.is_empty() {
            headers.insert("x-rtdb-require", self.features.clone());
        }
        request
    }
}

fn contributors(page: rtdb_typed_model::count_contributors::Page) -> rtdb_conformance::ContributorPage {
    rtdb_conformance::ContributorPage {
        more: page.next.is_some(),
        rows: page.contributors.into_iter().map(|item| {
            let row = rtdb_client_api::model::Row {
                id: item.id, place: item.place, units: item.units, valid: item.valid, columns: item.columns, expires: None,
            };
            (row, item.occurrence.map(|occurrence| occurrence.position))
        }).collect(),
    }
}

impl Runner for Adapter {
    fn total_frame(live_at: Timestamp, moving_valid_time: bool) -> rtdb_client_api::query::Shape {
        rtdb_client_api::query::Shape::Total {
            index: "total".into(), group: vec![], frame: Some(rtdb_index::total::TotalFrame { live_at, moving_valid_time }),
        }
    }

    fn contributor_request(
        held: rtdb_client_api::AnswerObservation, columns: std::collections::BTreeSet<String>,
        after: Option<rtdb_conformance::ContributorCursor>,
    ) -> rtdb_client_api::query::Shape {
        use rtdb_typed_model::count_contributors::{Position, Request};
        rtdb_client_api::query::Shape::CountContributors(Request {
            handle: held.sealed, answer_recipe: held.recipe, columns,
            after: after.map(|cursor| Position { key: cursor.key, valid_from: cursor.valid_from, delivered: cursor.delivered }),
        })
    }

    async fn submit(&mut self, batch: &Batch) -> Result<Decision> {
        self.submit_batch(batch).await
    }

    async fn seal(&mut self) -> Result<()> {
        Err("a terminal seal needs a disposable database outside the shared fixture".into())
    }

    async fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> Result<SealedWindow> {
        use rtdb_adapter_api::v1::changes_frame::Outcome;

        let range = wire::SealedRange {
            until: Some(wire::sealed_range::Until::Terminal(wire::Empty {})),
            interests: vec![wire::Interest { id: Some(1), target: Some(wire::interest::Target::Selection(typed::selection_to_wire(selection))) }],
            ..Default::default()
        };
        let open = wire::ChangesOpen {
            database_id: Bytes::copy_from_slice(&self.target.id), after, limit_groups: 32,
            until: Some(wire::changes_open::Until::Sealed(range)), ..Default::default()
        };
        let request = self.request(futures::stream::iter([rtdb_adapter_api::v1::ChangesRequest {
            command: Some(rtdb_adapter_api::v1::changes_request::Command::Open(open)),
        }]));
        let reply = self.data.changes(request).await?.into_inner().message().await?.ok_or("a sealed range gave no page")?;
        match reply.outcome.ok_or("missing sealed changes outcome")? {
            Outcome::IndexedPage(page) => Ok(SealedWindow { keys: self.sealed_keys(page.page.as_ref(), selection)?, registry_changed_at: None }),
            Outcome::RegistryChanged(changed) => {
                let pin = changed.registry_pin.and_then(|pin| pin.cut).ok_or("a registry change lacks its pin")?.told().map_err(|refused| refused.to_string())?;
                Ok(SealedWindow {
                    keys: self.sealed_keys(changed.prefix.as_ref().and_then(|prefix| prefix.page.as_ref()), selection)?,
                    registry_changed_at: Some(pin.position),
                })
            }
            other => Err(format!("unexpected sealed changes outcome {other:?}").into()),
        }
    }

    async fn read(&mut self, database: Database, at: Option<u64>, query: &Query) -> Result<Read> {
        let target = rules::target_for(database, &self.target, self.child.as_ref())
            .ok_or("adapter fork was not attached")?;
        let request = self.request_for(target, rtdb_adapter_api::v1::QueryRequest {
            database: target.name.clone(),
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(Bytes::copy_from_slice(&target.id))),
            writer_epoch: target.writer_epoch,
            selector: at.map(rtdb_adapter_api::v1::query_request::Selector::At),
            queries: vec![typed::query_to_wire(query, None)?],
            require_cut_evidence: false,
            signed_cut: None,

            wait_millis: 10_000,
            report_work: false,
            require_audit_proof: false,
            lookup: None,
            expect_versions: None,
            max_page_bytes: None,
            // The harness presents answers it observes as guards and held interests: every read is transactional.
            record_answers: true,
            unwitnessed: false,
            join: None,
            ..Default::default()
        });
        let database = target.id;
        self.receive_read(request, database, query, at).await
    }

    async fn changes(
        &mut self,
        after: u64,
        through: u64,
        selection: &Selection,
    ) -> Result<Vec<Change>> {
        let target = wire::interest::Target::Selection(typed::selection_to_wire(selection));
        let observed = self.feed(after, through, target, false).await?;
        let events = rules::ordinary_events(observed.events, observed.invalidated)
            .ok_or("an ordinary selection was invalidated")?;
        Ok(events.into_iter().map(|(_, change)| change).collect())
    }

    async fn interest_events(&mut self, after: u64, through: u64, interest: &Interest) -> Result<InterestEvents> {
        let target = match interest {
            Interest::Selection(selection) => wire::interest::Target::Selection(typed::selection_to_wire(selection)),
            Interest::HeldAnswer { sealed } => wire::interest::Target::HeldAnswer(Bytes::copy_from_slice(sealed)),
        };
        self.feed(after, through, target, true).await
    }

    async fn await_coverage(&mut self, query: &Query, until: Timestamp) -> Result<()> {
        loop {
            let read = self.read(Database::Parent, None, query).await?;
            let ReadAnswer::Described(description) = read.answer else {
                return Err("expected Describe".into());
            };
            match rules::coverage(description.staged.len(), now().0, until.0) {
                rules::Coverage::Ready => return Ok(()),
                rules::Coverage::Expired => return Err("index did not activate before the deadline".into()),
                rules::Coverage::Wait => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
    }

    async fn wait_until(&mut self, time: Timestamp) -> Result<()> {
        if let Some(remaining) = rules::delay(time.0, now().0) {
            tokio::time::sleep(Duration::from_micros(remaining)).await;
        }
        Ok(())
    }

    async fn raise_floor(&mut self, through: u64) -> Result<rtdb_client_api::RaisedFloor<rtdb_client_api::Cut>> {
        let request = self.request(wire::AdvanceRetentionFloorRequest {
            database: self.target.name.clone(),
            database_id: Bytes::copy_from_slice(&self.target.id),
            floor: Some(through),
        });
        let reply = self.admin.advance_retention_floor(request).await?.into_inner();
        let Some(wire::advance_retention_floor_reply::Outcome::Raised(raised)) = reply.outcome else {
            return Err(format!("floor raise was refused: {reply:?}").into());
        };
        let answer = rtdb_adapter_api::evidence::floors::admit_raise(&self.target.id, through, &raised)?;
        let floor = rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(answer.floor.database, answer.floor.position),
            system_time: Timestamp(answer.floor.time_micros.ok_or("missing retained time")?),
        };
        Ok(rtdb_history::history_pin::RaisedFloor { floor, clamp: answer.clamp }.into())
    }

    async fn fork(&mut self, at: u64) -> Result<()> {
        let (cut, _) = self
            .receipts
            .get(&at)
            .cloned()
            .ok_or("fork requires an exact receipt")?;
        let id = Uuid::new_v4();
        let name = format!("conformance-{}", id.simple());
        let millis = rules::fork_retry_millis(now().0).expect("system time since the Unix epoch");
        let key = rules::fork_retry_key(millis.to_be_bytes(), id.as_bytes());
        let request = self.request(rtdb_wire::admin::v1::ForkDatabaseRequest {
            retry_key: key,
            parent_database_id: cut.database_id.to_vec(),
            at: Some(at),
            name: name.clone(),
            database_id: id.as_bytes().to_vec(),
        });
        self.admin.fork_database(request).await?;
        self.child = Some(Target {
            name,
            id: *id.as_bytes(),
            writer_epoch: None,
        });
        Ok(())
    }
}

fn refused_read(reason: Reason, query: &Query, at: Option<u64>) -> Result<Read> {
    use rules::ReadFailure;
    let failure = match &reason {
        Reason::UnknownTable(unknown) =>
            ReadFailure::UnknownTable(typed::table(unknown.table.as_ref())? == query.predicate.table),
        Reason::InvalidPredicate(_) => ReadFailure::InvalidPredicate,
        _ => ReadFailure::Unexpected,
    };
    let (answer, position) = rules::refused_answer(failure, at)
        .ok_or_else(|| format!("unexpected read refusal {reason:?}"))?;
    Ok(Read {
        position,
        answer,
        witness: None,
        recorded_answer: None,
        count_contributors: None,
    })
}

fn status_reason(status: &Status) -> Result<Reason> {
    rtdb_adapter_api::status::decode_refusal(status)?
        .and_then(|details| details.reason())
        .ok_or_else(|| status.clone().into())
}

pub fn now() -> Timestamp {
    let since_epoch = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("system clock");
    Timestamp(i64::try_from(since_epoch.as_micros()).expect("system time fits in microseconds"))
}

impl Adapter {
    pub async fn run(&mut self, case: rtdb_conformance::HostedCase) -> Result<()> {
        use rtdb_conformance::hosted::{Probe, SubmitProbe};
        match case.probe() {
            Probe::Read(read) => self.run_read(read).await,
            Probe::Submit(SubmitProbe::RefusalWork) => self.refusal_submit_work().await,
            Probe::Submit(SubmitProbe::RecipeBudget) => self.shared_answer_recipe_budget().await,
            Probe::ErasedAddress => self.erased_address().await,
            Probe::FamilyScopeKeys => self.family_scope_keys().await,
        }
    }
}

impl Adapter {
    async fn run_read(&mut self, probe: rtdb_conformance::hosted::ReadProbe) -> Result<()> {
        use rtdb_conformance::hosted::ReadProbe;
        match probe {
            ReadProbe::RequestBytes => self.read_request_bytes().await,
            ReadProbe::Selectors => self.byte_budgeted_selectors().await,
            ReadProbe::RefusalWork => self.refusal_query_work().await,
            ReadProbe::Unwitnessed => self.unwitnessed_read().await,
            ReadProbe::Join => self.join().await,
        }
    }
}
