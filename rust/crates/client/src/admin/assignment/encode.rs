use super::{Assignment, Audience, Cause, Filter, Fork, Inherit, Mode, Publication, Purpose, Selector, Terminal};
use crate::{CellTrustAnchors, EvidenceVerifier, api::Anomaly};
use bytes::Bytes;
use rtdb_adapter_api::{cell::v1::{self as cell, assignment_request::Order}, data::v1 as data};

fn audience(group: &Audience) -> cell::CapabilityAudience {
    cell::CapabilityAudience { keys: group.0.iter().map(|member| cell::AdmittedKey {
        key: Some(cell::CapabilityKey { cell: member.cell.to_string(), key_digest: member.digest.to_vec().into() }),
        erase: member.erase, export: member.export,
    }).collect() }
}

fn entry(filter: &Filter) -> cell::ForkFilterEntry {
    use cell::{fork_filter_entry::Ids, id_range::End, selector::Kind};
    let kind = match &filter.selector {
        Selector::Family(family) => Kind::Family(family.clone().into()),
        Selector::Places(places) => Kind::Places(cell::selector::Places { places: places.iter().cloned().map(Into::into).collect() }),
    };
    let ids = match &filter.ids {
        None => Ids::EveryId(data::Empty {}),
        Some((start, end)) => Ids::Range(cell::IdRange {
            start: start.clone().map(Into::into),
            end: Some(match end {
                None => End::Unbounded(data::Empty {}),
                Some(before) => End::Before(before.clone().into()),
            }),
        }),
    };
    cell::ForkFilterEntry {
        table: Some(data::Table { schema: filter.schema.clone(), name: filter.table.clone() }),
        selector: Some(cell::Selector { kind: Some(kind) }), ids: Some(ids),
    }
}

fn fork(f: &Fork, mode: Mode, anchors: &CellTrustAnchors) -> Result<cell::ForkRequest, Anomaly> {
    use cell::fork_request::{BoundTo, Inherits};
    let (_, page) = EvidenceVerifier::new(anchors.clone()).verified_page(f.parent, f.version, &f.proof)?;
    let mode = match mode {
        Mode::Order => cell::ForkMode::Order,
        Mode::Replay => cell::ForkMode::ReplayOnly,
        Mode::ResolveExpiry => cell::ForkMode::ResolveForkExpiry,
    };
    let purpose = match f.purpose { Purpose::Branch => cell::ForkPurpose::Branch, Purpose::Continue => cell::ForkPurpose::Continue };
    let inherits = match &f.inherit {
        Inherit::EveryRow => Inherits::EveryRow(data::Empty {}),
        Inherit::Filter(filters) => Inherits::Filter(cell::ForkFilter { entries: filters.iter().map(entry).collect() }),
    };
    let bound_to = match f.audience {
        None => BoundTo::ParentsAudience(data::Empty {}),
        Some(digest) => BoundTo::Audience(digest.to_vec().into()),
    };
    Ok(cell::ForkRequest {
        retry_key: f.key.to_vec().into(), mode: mode.into(), parent_cut: page.cut,
        parent_seal: page.evidence.and_then(|e| e.sealed), child_database_id: f.child.0.to_vec().into(),
        feed_key: f.feed_key.clone().into(), custody_edep: f.custody_edep, inherits: Some(inherits),
        statement: f.statement.map(|s| s.to_vec().into()), bound_to: Some(bound_to), purpose: purpose.into(),
    })
}

fn attach(fork: cell::ForkRequest, name: Option<String>, publication: Publication<'_>) -> cell::AttachRequest {
    cell::AttachRequest {
        child_database_id: fork.child_database_id, fork_retry_key: fork.retry_key, name, feed_key: fork.feed_key,
        parent_cut: fork.parent_cut,
        audience: match publication {
            Publication::Preparer => None,
            Publication::Restricted(group) => Some(audience(group)),
        },
    }
}

fn terminal(t: &Terminal) -> cell::SealTerminalRequest {
    let database_id = Bytes::copy_from_slice(&t.database.0);
    let cause = match &t.cause {
        Cause::Successor(id) => cell::seal_terminal_request::Cause::SuccessorDatabaseId(id.0.to_vec().into()),
        Cause::Split { source, children } => cell::seal_terminal_request::Cause::Split(cell::TerminalSplit {
            source: Some(data::Cut {
                database_id: database_id.clone(), position: Some(source.version.0), time_micros: source.time.map(|v| v.0),
            }),
            children: children.iter().map(|(id, digest)| cell::SplitChild {
                database_id: id.0.to_vec().into(), filter_digest: digest.to_vec().into(),
            }).collect(),
        }),
    };
    cell::SealTerminalRequest {
        expected_head: Some(data::NamedCut {
            database_id: database_id.clone(), position: Some(t.expected.version.0), time_micros: t.expected.time.map(|v| v.0),
        }),
        database_id, cause: Some(cause), capture_digest: t.capture_digest.to_vec().into(),
        retry_key: Bytes::copy_from_slice(t.key.as_bytes()), retain_for: Some(t.retain_for),
        mode: if t.replay { cell::LifecycleMode::ReplayOnly } else { cell::LifecycleMode::Order }.into(),
    }
}

pub(super) fn order(assignment: Assignment<'_>, anchors: &CellTrustAnchors) -> Result<Order, Anomaly> {
    Ok(match assignment {
        Assignment::Create(c) => Order::Create(cell::CreateRequest {
            name: c.database.name.clone(), retry_key: Bytes::copy_from_slice(c.key.as_bytes()), window_micros: c.window_micros,
            database_id: c.database.database.0.to_vec().into(), feed_key: c.feed_key.clone().into(),
            lineage_policy: if c.immutable { cell::LineagePolicy::Immutable } else { cell::LineagePolicy::Mutable }.into(),
            pool_class: c.pool_class.clone(), custody_edep: c.custody_edep, audience: c.audience.as_ref().map(audience),
            stale_work_bound_micros: c.stale_work_bound_micros, statement: c.database.statement.to_vec().into(), standalone: c.standalone,
        }),
        Assignment::Fork(f, mode) => Order::Fork(fork(f, mode, anchors)?),
        Assignment::Discard(f) => Order::DiscardFork(fork(f, Mode::Order, anchors)?),
        Assignment::Attach { fork: f, name, publication } => Order::Attach(attach(fork(f, Mode::Order, anchors)?, name, publication)),
        Assignment::Seal(t) => Order::SealTerminal(terminal(t)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CellName, admin::assignment::AdmittedKey};

    #[test]
    fn attach_encodes_only_the_requested_audience() {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let key = || AdmittedKey { cell: cell.clone(), digest: [3; 32], erase: true, export: false };
        assert!(Audience::new(vec![key(), key()]).is_err());
        let group = Audience::new(vec![key()]).unwrap();
        let request = attach(cell::ForkRequest {
            retry_key: vec![1; 32].into(), child_database_id: vec![2; 16].into(),
            parent_cut: Some(data::Cut { database_id: vec![3; 16].into(), position: Some(5), time_micros: Some(6) }),
            ..Default::default()
        }, None, Publication::Restricted(&group));
        assert_eq!(request.audience, Some(audience(&group)));
        assert!(attach(Default::default(), None, Publication::Preparer).audience.is_none());
    }
}
