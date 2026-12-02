//! Cell administration: creating, moving, rebalancing and deleting deployments, and confirming dead members (`CreateDeployment`, `IntendMove`, `Rebalance`, `BeginDeletion`, `EraseAndProve`, `ExpireLease`).

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{Cas, DeploymentRecord, Directory, Lifecycle, MemberId, MemberPool, MemberRecord, MemberRole, MemberState, PlacementMove, effective_holder, now_ms};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

use crate::control::{self, ControlKey, MoveTicket, Request, Response};
use crate::deployment::live_holdings;
use crate::holder_handoff_evidence::{HoldingHandoff, HoldingHandoffRequest, HoldingMove};

mod holder;
pub use holder::{HolderObservation, observe_holder};
pub(crate) use holder::observe_holder_record;
mod holder_handoff;
mod funding;
pub use funding::commission_application_funding;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(35);
const CONCURRENT_SUSPICION_PROBES: usize = 16;

pub(crate) fn installation_record(id: uuid::Uuid, name: &str, org: &str) -> Result<DeploymentRecord> {
    if id.is_nil() || !valid_installation_name(name) || !valid_installation_name(org) {
        return Err(Anomaly::incorrect("rtdb.multi/install-identity", "Invalid deployment installation identity"));
    }
    let mut installation = DeploymentRecord::new(name, org, now_ms());
    installation.id = id.to_string();
    Ok(installation)
}

fn valid_installation_name(part: &str) -> bool {
    !part.is_empty() && part.len() <= 128 && part != "." && part != ".."
        && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

async fn members(directory: &dyn Directory) -> Result<BTreeMap<MemberId, MemberRecord>> {
    Ok(directory.members().await?.into_iter().map(|member| (member.id.clone(), member)).collect())
}

async fn record(directory: &dyn Directory, name: &str) -> Result<DeploymentRecord> {
    directory.deployment_by_name(name).await?.ok_or_else(|| Anomaly::incorrect("rtdb.multi/unknown-deployment", format!("No deployment is named {name}")))
}

/// Applies `change` to the current record, replacing it conditionally if it changed.
async fn update(directory: &dyn Directory, name: &str, change: impl Fn(&mut DeploymentRecord) -> Result<()>) -> Result<DeploymentRecord> {
    for _ in 0..8 {
        let current = record(directory, name).await?;
        let mut next = current.clone();
        change(&mut next)?;
        if next == current { return Ok(current); }
        if let Cas::Applied(stored) = directory.replace_deployment(next, current.version).await.into_cas()? { return Ok(stored); }
    }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/update-contended", format!("{name} kept changing while being updated")))
}

fn control_address(members: &BTreeMap<MemberId, MemberRecord>, member: &MemberId) -> Result<String> {
    members.get(member).and_then(|member| member.control_address.clone()).ok_or_else(|| Anomaly::incorrect("rtdb.multi/no-control", format!("Member {member} has no control address")))
}

async fn expect(address: &str, request: Request, control: &ControlKey) -> Result<Response> {
    match control::call(address, &request, CONTROL_TIMEOUT, control).await? {
        Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
        response => Ok(response),
    }
}

/// Makes sure the deployment is held, activating it on the first node of its affinity order if not, and returns its holder.
pub async fn ensure_held(directory: &dyn Directory, name: &str, control: &ControlKey) -> Result<MemberId> {
    ensure_held_with_clock(directory, name, control, &Default::default()).await
}

pub(crate) async fn ensure_held_with_clock(
    directory: &dyn Directory, name: &str, control: &ControlKey, clock: &crate::lease::PlacementClock,
) -> Result<MemberId> {
    let current = record(directory, name).await?;
    let members = members(directory).await?;
    let now = clock.now_ms();
    let holder = effective_holder(&current, &members, now);
    if let Some(holder) = holder && !current.is_resident_idle() { return Ok(holder.clone()); }
    let resident = holder.and_then(|id| members.get(id));

    let mut last = None;
    let ranked = ranked_placement_members(&current, &members, now);
    for node in resident.into_iter().chain(ranked.into_iter().filter(|node| resident.is_none_or(|resident| node.id != resident.id))) {
        let Some(address) = &node.control_address else { continue };
        match expect(address, Request::Activate { name: name.to_owned() }, control).await {
            Ok(Response::Held { .. }) => return Ok(node.id.clone()),
            Ok(Response::Redirect { holder, .. }) => return Ok(MemberId(holder)),
            Ok(_) => {}
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "No node can hold this deployment")))
}

fn ranked_placement_members<'a>(record: &DeploymentRecord, members: &'a BTreeMap<MemberId, MemberRecord>, now: i64) -> Vec<&'a MemberRecord> {
    let nodes: Vec<_> = members.values().filter(|member| record.may_place_on(member, now)).collect();
    rtdb_affinity::rank(&record.storage_identity(), &nodes, |member| member.id.as_str()).into_iter().copied().collect()
}

/// Ask the original installation's holder to publish through its source and
/// retain the directory cut from that same residence.
/// Reserves the next claim for `target` during the handoff.
pub async fn move_deployment(directory: &dyn Directory, name: &str, target: &MemberId, control: &ControlKey) -> Result<()> {
    move_from_holding(directory, name, target, None, control).await
}

pub(crate) async fn move_from_holding(directory: &dyn Directory, name: &str, target: &MemberId,
                                      source: Option<(&MemberId, u64)>, control: &ControlKey) -> Result<()> {
    move_placement(directory, name, target, source, None, None, control).await.map(|_| ())
}

/// Move only the installation named by an actual holder observation.
/// The source identity and epoch are checked inside the reservation CAS.
pub async fn move_observed_holder(
    directory: &dyn Directory,
    original: &HolderObservation,
    target: &MemberId,
    control: &ControlKey,
) -> Result<HolderObservation> {
    let changed = || Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-source-changed",
        "The commissioned writer or its database placement changed");
    if original.authority.is_nil() || original.incarnation == 0 || original.epoch == 0
        || original.directory_version == 0 || original.member_version == 0
        || original.observed_at_ms <= 0 || original.lease_expires_at_ms <= original.observed_at_ms
        || &original.holder == target
    {
        return Err(changed());
    }
    let name = directory.deployment(&original.authority.to_string()).await?
        .ok_or_else(changed)?.name;
    let settled_epoch = move_placement(
        directory, &name, target, Some((&original.holder, original.epoch)), Some(original), None, control,
    ).await?;
    let successor = observe_holder(directory, original.authority, original.incarnation).await?;
    if &successor.holder != target
        || !holder_handoff::exact_holder_handoff(original.epoch, settled_epoch, successor.epoch)
        || successor.directory_version <= original.directory_version
        || successor.engine_version != original.engine_version
    {
        return Err(changed());
    }
    Ok(successor)
}

/// Retain and verify one exact occupied writer's handoff. A retry can prove
/// the same successor from the retained release after its first reply is lost.
pub async fn move_owned_holding(directory: &dyn Directory, request: &HoldingHandoffRequest, control: &ControlKey) -> Result<HoldingHandoff> {
    use crate::holder_handoff_evidence::{conflict, confirmation_message, same_pool};
    let secret = control.0.as_ref();
    let original = &request.original;
    let holding = HoldingMove::new(request.operation, original, &request.target)?;
    let current = directory.deployment(&holding.installation.to_string()).await?.filter(|current| holding.owns_installation(current))
        .ok_or_else(conflict)?;
    let source = directory.member(&holding.source).await?.ok_or_else(conflict)?;
    let target = directory.member(&holding.target).await?.ok_or_else(conflict)?;
    if !same_pool(&source, &target) || target.engine_version != original.engine_version || !target.is_live(now_ms()) {
        return Err(conflict());
    }
    let name = current.name.clone();
    if !holding.confirms_target(&current) {
        let epoch = move_placement(directory, &name, &holding.target, Some((&holding.source, holding.source_epoch)),
            Some(original), Some(&holding), control).await?;
        if holding.source_epoch.checked_add(2) != Some(epoch) { return Err(conflict()); }
    }
    let address = target.control_address.ok_or_else(conflict)?;
    let challenge = uuid::Uuid::new_v4();
    let response = expect(&address, Request::ConfirmHoldingHandoff { name, holding: holding.clone(), challenge }, control).await?;
    let Response::HoldingConfirmed { release, proof } = response else { return Err(conflict()); };
    if release.hold != holding.hold() || !release.cut.valid() || release.writer_epoch.0 == 0
        || !secret.verify_route(&confirmation_message(&holding, challenge, &release), &proof)
    {
        return Err(conflict());
    }
    let (successor, current) = observe_holder_record(directory, holding.installation, holding.incarnation).await?;
    if !holding.confirms_target(&current) || current.writer_handoff_pin.as_ref() != Some(&holding.pin()?)
        || successor.directory_version <= original.directory_version
        || successor.engine_version != original.engine_version
    {
        return Err(conflict());
    }
    Ok(HoldingHandoff { holding, release, successor })
}

pub async fn confirm_repaired_holding(directory: &dyn Directory, installation: uuid::Uuid, replacement: &MemberId, placement_epoch: u64,
                                    proof: &crate::writer_retirement::completion::HoldingRepairProof,
                                    control: &ControlKey) -> Result<rtdb_directory::WriterHandoffPin> {
    use crate::holder_handoff_evidence::{conflict, repair_confirmation_message};
    let secret = control.0.as_ref();
    let id = installation.to_string();
    let current = directory.deployment(&id).await?.filter(|record| record.epoch == placement_epoch && record.holder.as_ref() == Some(replacement))
        .ok_or_else(conflict)?;
    let member = directory.member(replacement).await?.filter(|member| member.may_receive_placements(now_ms())).ok_or_else(conflict)?;
    let address = member.control_address.ok_or_else(conflict)?;
    let challenge = uuid::Uuid::new_v4();
    let reply = expect(&address, Request::ConfirmRepairedHolding { name: current.name, epoch: placement_epoch, proof: proof.clone(), challenge }, control).await?;
    let Response::HoldingRepinned { pin, proof } = reply else { return Err(conflict()); };
    if pin.target != *replacement || pin.target_epoch != placement_epoch
        || !secret.verify_route(&repair_confirmation_message(challenge, &pin), &proof)
        || !directory.deployment(&id).await?.is_some_and(|record| record.slot_generation == current.slot_generation
            && record.has_current_writer_handoff_pin() && record.writer_handoff_pin.as_ref() == Some(&pin))
    {
        return Err(conflict());
    }
    Ok(pin)
}

pub async fn settle_owned_holding(directory: &dyn Directory, installation: uuid::Uuid,
                                  proof: &crate::writer_retirement::completion::HoldingCompletionProof,
                                  control: &ControlKey) -> Result<()> {
    use crate::holder_handoff_evidence::conflict;
    if installation.is_nil() { return Err(conflict()); }
    let id = installation.to_string();
    let current = directory.deployment(&id).await?.ok_or_else(conflict)?;
    let members = members(directory).await?;
    let now = now_ms();
    let routes = match effective_holder(&current, &members, now) {
        Some(holder) => vec![&members[holder]],
        None => ranked_placement_members(&current, &members, now),
    };
    let mut last = None;
    for member in routes {
        if !current.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces)) { continue; }
        let Some(address) = &member.control_address else { continue };
        let answer = expect(address, Request::SettleOwnedHolding { name: current.name.clone(), proof: proof.clone() }, control).await;
        match answer {
            Ok(Response::Done) if directory.deployment(&id).await?.is_some_and(|observed| {
                observed.slot_generation == current.slot_generation && observed.writer_handoff_pin.is_none()
            }) => return Ok(()),
            Err(error) => last = Some(error),
            Ok(_) => (),
        }
    }
    Err(last.unwrap_or_else(conflict))
}

async fn move_placement(directory: &dyn Directory, name: &str, target: &MemberId,
                        source: Option<(&MemberId, u64)>, observed: Option<&HolderObservation>,
                        certified: Option<&HoldingMove>, control: &ControlKey) -> Result<u64> {
    move_with_ticket(directory, name, target, source, observed, certified, None, control).await
}

pub(crate) async fn move_protected(
    directory: &dyn Directory, record: &DeploymentRecord, target: &MemberId, operation: uuid::Uuid, control: &ControlKey,
) -> Result<u64> {
    move_with_ticket(directory, &record.name, target, None, None, None, Some((record, operation)), control).await
}

async fn move_with_ticket(
    directory: &dyn Directory, name: &str, target: &MemberId, source: Option<(&MemberId, u64)>,
    observed: Option<&HolderObservation>, certified: Option<&HoldingMove>,
    protected: Option<(&DeploymentRecord, uuid::Uuid)>, control: &ControlKey,
) -> Result<u64> {
    let members = if let Some(observed) = observed {
        let mut selected = BTreeMap::new();
        for id in [&observed.holder, target] {
            if let Some(record) = directory.member(id).await? {
                selected.insert(record.id.clone(), record);
            }
        }
        selected
    } else {
        members(directory).await?
    };
    let address = control_address(&members, target)?;
    let reservation = PlacementMove {
        request: protected.map(|(_, operation)| operation)
            .or_else(|| certified.map(|holding| holding.operation)).unwrap_or_else(uuid::Uuid::new_v4),
        target: target.clone(),
        expires_at_ms: now_ms().saturating_add((3 * CONTROL_TIMEOUT).as_millis() as i64),
    };
    let intended = update(directory, name, |record| {
        let now = now_ms();
        let holder = effective_holder(record, &members, now);
        if protected.is_some_and(|(previous, _)| record.id != previous.id || record.slot_generation != previous.slot_generation
            || record.epoch != previous.epoch || record.holder != previous.holder)
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-source-changed", "The protected source changed"));
        }
        if source.is_some_and(|(member, epoch)| record.epoch != epoch || holder != Some(member))
            && !certified.is_some_and(|holding| holding.authorizes_resume(record))
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-source-changed", format!("{name} has already changed holders")));
        }
        if observed.is_some_and(|observed| {
            record.id != observed.authority.to_string()
                || record.slot_generation != observed.incarnation
                || record.version < observed.directory_version
                || [&observed.holder, target].into_iter().any(|member| {
                    members.get(member).is_none_or(|member| member.engine_version != observed.engine_version)
                })
        }) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-source-changed",
                "The observed installation or commissioned engine no longer matches"));
        }
        if !members.get(target).is_some_and(|member| record.may_place_on(member, now)) {
            return Err(Anomaly::incorrect("rtdb.multi/not-placeable", format!("{target} may not take placements of {name}")));
        }
        if holder == Some(target) { return Ok(()); }
        if holder.is_some() && record.has_current_writer_handoff_pin() {
            return Err(crate::holder_handoff_evidence::pinned());
        }
        if record.active_move(now).is_some_and(|intent| {
            !certified.is_some_and(|holding| intent.request == holding.operation && intent.target == holding.target)
                && !protected.is_some_and(|(_, operation)| intent.request == operation && &intent.target == target)
                && (observed.is_some() || members.get(&intent.target).is_some_and(|member| record.may_place_on(member, now)))
        })
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-in-progress", format!("{name} already has a reserved placement")));
        }
        record.placement_move = Some(reservation.clone());
        Ok(())
    }).await?;
    if effective_holder(&intended, &members, now_ms()) == Some(target) {
        if protected.is_some() {
            return match expect(&address, Request::Activate { name: name.to_owned() }, control).await? {
                Response::Held { epoch, .. } if epoch == intended.epoch => Ok(epoch),
                _ => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-source-changed", "The destination has not confirmed the protected placement")),
            };
        }
        return Ok(intended.epoch);
    }
    if intended.placement_move.as_ref() != Some(&reservation) {
        return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-reservation-lost", "The directory did not retain the move reservation"));
    }

    let ticket = MoveTicket { deployment: intended.id.clone(), request: reservation.request };
    let outcome = async {
        let preflight = Request::ReserveForMove { name: name.to_owned(), ticket: ticket.clone() };
        if !matches!(expect(&address, preflight, control).await?, Response::Done) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-reservation-lost",
                "The target did not acknowledge a reservation"));
        }
        if let Some(holder) = effective_holder(&intended, &members, now_ms()) {
            let park = match certified {
                Some(holding) => Request::ParkForHoldingHandoff { name: name.to_owned(), holding: holding.clone() },
                None => Request::ParkForMove { name: name.to_owned(), epoch: intended.epoch, ticket: ticket.clone() },
            };
            let released = expect(&control_address(&members, holder)?, park, control).await?;
            if let Some(holding) = certified && !matches!(released, Response::HoldingReleased { release } if release.hold == holding.hold()) {
                return Err(crate::holder_handoff_evidence::conflict());
            }
        }
        let activation = Request::ActivateForMove { name: name.to_owned(), ticket: ticket.clone() };
        let reserved_for = Duration::from_millis(reservation.expires_at_ms.saturating_sub(now_ms()).max(0) as u64);
        let retry_window = reserved_for.saturating_sub(CONTROL_TIMEOUT).min(CONTROL_TIMEOUT);
        match control::retry_activation(retry_window, || expect(&address, activation.clone(), control)).await? {
            Response::Held { epoch, .. } => Ok(epoch),
            other => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/move-failed", format!("The target answered {other:?}"))),
        }
    }.await;
    if outcome.is_err() && certified.is_none() {
        match clear_move_reservation(directory, &intended.id, reservation.request).await {
            Err(error) => tracing::warn!(database = %name, code = %error.code, "RTDB could not clear the move reservation: {error}"),
            Ok(()) => {
                let request = Request::CancelMoveReservation { name: name.to_owned(), ticket };
                let _ = control::call(&address, &request, Duration::from_secs(1), control).await;
            }
        }
    }
    outcome
}

async fn clear_move_reservation(directory: &dyn Directory, id: &str, request: uuid::Uuid) -> Result<()> {
    for _ in 0..8 {
        let Some(mut current) = directory.deployment(id).await? else { return Ok(()) };
        if !current.placement_move.as_ref().is_some_and(|reservation| reservation.request == request) { return Ok(()); }
        current.placement_move = None;
        let version = current.version;
        if let Cas::Applied(_) = directory.replace_deployment(current, version).await.into_cas()? { return Ok(()); }
    }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/update-contended", "The deployment kept changing while clearing its move reservation"))
}

/// Balances holdings among eligible nodes in each placement pool.
pub async fn rebalance(directory: &dyn Directory, moves: usize, control: &ControlKey) -> Result<usize> {
    let members = members(directory).await?;
    let deployments = live_holdings(directory, &members, now_ms()).await?;
    let now = now_ms();
    let mut moved = 0;
    for pool in [MemberPool::General, MemberPool::Isolation] {
        let mut load: BTreeMap<MemberId, Vec<&DeploymentRecord>> = members.values()
            .filter(|member| member.pool == pool && member.may_receive_placements(now) && member.control_address.is_some())
            .map(|member| (member.id.clone(), Vec::new())).collect();
        for record in deployments.iter().filter(|record| record.writer_pool() == Some(pool) && !record.is_resident_idle()) {
            if let Some(held) = effective_holder(record, &members, now).and_then(|holder| load.get_mut(holder)) {
                held.push(record);
            }
        }
        while moved < moves {
            let mut ranked: Vec<_> = load.iter().collect();
            ranked.sort_by_key(|(_, held)| held.len());
            let planned = ranked.iter().rev().find_map(|&(source, holdings)| {
                ranked.iter().take_while(|(_, held)| holdings.len() > held.len() + 1).find_map(|&(target, _)| {
                    holdings.iter().rposition(|record| record.may_place_on(&members[target], now))
                        .map(|index| (source.clone(), target.clone(), index))
                })
            });
            let Some((source, target, index)) = planned else { break };
            let deployment = load.get_mut(&source).expect("listed").swap_remove(index);
            match move_from_holding(directory, &deployment.name, &target, Some((&source, deployment.epoch)), control).await {
                Ok(()) => {}
                Err(error) if matches!(error.code.as_str(), "rtdb.multi/move-source-changed" | "rtdb.multi/move-in-progress") => return Ok(moved),
                Err(error) => return Err(error),
            }
            load.get_mut(&target).expect("listed").push(deployment);
            moved += 1;
        }
    }
    Ok(moved)
}

pub(crate) fn validate_engine_version(version: &str) -> Result<()> {
    if version.is_empty() || version.len() > 128 || version.chars().any(|character| character.is_whitespace() || character.is_control()) {
        return Err(Anomaly::incorrect("rtdb.multi/engine-version", "An engine version must be a nonempty identifier of at most 128 bytes"));
    }
    Ok(())
}

pub async fn pin_engine(directory: &dyn Directory, name: &str, version: Option<&str>) -> Result<DeploymentRecord> {
    if let Some(version) = version { validate_engine_version(version)?; }
    let members = members(directory).await?;
    update(directory, name, |record| {
        if !record.may_pin_engine() { return Err(Anomaly::incorrect("rtdb.multi/engine-pin", format!("{name} cannot change its engine pin in its current state"))); }
        if record.engine_pin.as_deref() == version { return Ok(()); }
        if let Some(version) = version {
            let now = now_ms();
            let serves_version = |id| members.get(id).is_some_and(|member| member.engine_version == version);
            if effective_holder(record, &members, now).is_some_and(|id| !serves_version(id))
                || record.active_move(now).is_some_and(|reservation| !serves_version(&reservation.target))
            {
                return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/engine-pin-in-use", format!("Park {name} and let its placement reservation finish before changing the engine pin")));
            }
            if !members.values().any(|member| member.engine_version == version && record.writer_pool() == Some(member.pool)
                && member.control_address.is_some() && member.may_receive_placements(now)
                && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces)))
            {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/engine-pin-no-target", format!("No eligible node can serve {name} on engine {version}")));
            }
        }
        record.engine_pin = version.map(str::to_owned);
        Ok(())
    }).await
}

pub async fn unquarantine(directory: &dyn Directory, name: &str) -> Result<DeploymentRecord> {
    update(directory, name, |record| {
        if record.lifecycle == Lifecycle::Quarantined {
            record.lifecycle = Lifecycle::Live;
            record.epoch += 1;
            record.holder = None;
            record.placement_move = None;
        }
        record.activation_crashes = 0;
        Ok(())
    }).await
}

pub(crate) async fn update_installation(
    directory: &dyn Directory,
    id: &str,
    change: impl Fn(&mut DeploymentRecord) -> Result<()>,
) -> Result<DeploymentRecord> {
    for _ in 0..8 {
        let current = directory.deployment(id).await?.ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/unknown-installation", format!("No installation has ID {id}"))
        })?;
        let mut next = current.clone();
        change(&mut next)?;
        if next == current { return Ok(current); }
        if let Cas::Applied(stored) = directory.replace_deployment(next, current.version).await.into_cas()? {
            return Ok(stored);
        }
    }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/installation-contended", format!("Installation {id} kept changing")))
}

/// The hosting catalog can accept retirement before provisioning reaches the directory.
/// Reserve that exact identity as retiring so a late install cannot open it.
pub(crate) async fn begin_hosted_disposal(directory: &dyn Directory, id: uuid::Uuid, name: &str, org: &str, incarnation: u64) -> Result<DeploymentRecord> {
    if id.is_nil() || incarnation == 0 || !valid_installation_name(name) || !valid_installation_name(org) {
        return Err(Anomaly::incorrect("rtdb.multi/disposal-identity", "Invalid hosted retirement scope"));
    }
    let id = id.to_string();
    let installed = match directory.deployment_by_name(name).await? {
        Some(installed) => installed,
        None => {
            if incarnation != 1 {
                return Err(Anomaly::incorrect("rtdb.multi/disposal-identity", "A transferred residence must already exist"));
            }
            let mut record = DeploymentRecord::new(name, org, now_ms());
            record.id = id.clone();
            record.lifecycle = Lifecycle::Deleting;
            record.epoch = 1;
            match directory.create_deployment(record).await {
                Ok(accepted) => return Ok(accepted),
                Err(error) => directory.deployment_by_name(name).await?.ok_or(error)?,
            }
        }
    };
    if installed.id != id || installed.org != org {
        return Err(Anomaly::incorrect("rtdb.multi/disposal-identity", "The requested name belongs to another installation"));
    }
    update_installation(directory, &id, |current| {
        if current.slot_generation != incarnation {
            return Err(Anomaly::incorrect("rtdb.multi/disposal-identity", "The request names another residence"));
        }
        match current.lifecycle {
            Lifecycle::Deleted if current.disposal.is_some() => Ok(()),
            Lifecycle::Deleting => Ok(()),
            Lifecycle::Live | Lifecycle::Quarantined => {
                current.lifecycle = Lifecycle::Deleting;
                current.epoch = current.epoch.checked_add(1).ok_or_else(|| {
                    Anomaly::fault("rtdb.multi/epoch-exhausted", format!("Installation {id} has no remaining writer epochs"))
                })?;
                current.holder = None;
                Ok(())
            }
            _ => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/not-disposable", format!("Installation {id} cannot be disposed in this cell"))),
        }
    }).await
}

pub async fn drain(directory: &dyn Directory, member: &MemberId) -> Result<()> {
    if directory.capacity_state().await?.default_demand.is_some() {
        directory.change_capacity(rtdb_directory::CapacityChange::Drain { member: member.clone() }).await?;
        return Ok(());
    }
    mark_draining(directory, member, None, false).await.map(|_| ())
}

pub(crate) async fn drain_for_shutdown(directory: &dyn Directory, member: &MemberId) -> Result<()> {
    mark_draining(directory, member, None, true).await.map(|_| ())
}

pub(crate) async fn mark_draining(directory: &dyn Directory, member: &MemberId, target_engine: Option<&str>, self_shutdown: bool) -> Result<bool> {
    for _ in 0..8 {
        let current = directory.member(member).await?.ok_or_else(|| Anomaly::incorrect("rtdb.multi/unknown-member", format!("No member {member}")))?;
        if current.assigned_writer.is_some() && !self_shutdown {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/writer-owner-required", "Use the commissioned owner to retire an assigned writer"));
        }
        if current.state != MemberState::Eligible { return Ok(false); }
        let mut draining = current.clone();
        draining.state = MemberState::Draining;
        draining.drain_target_engine = target_engine.map(str::to_owned);
        if let Cas::Applied(_) = directory.replace_member(draining, current.version).await? { return Ok(true); }
    }
    Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/drain-contended", "The member kept changing while being drained"))
}

/// Starts drains on older nodes whose current deployments can all run on the requested engine in the same pool.
pub async fn roll_engine(directory: &dyn Directory, version: &str) -> Result<Vec<MemberId>> {
    validate_engine_version(version)?;
    let members = members(directory).await?;
    let now = now_ms();
    let deployments = directory.deployments().await?;
    let mut parked_pins = HashSet::new();
    let mut held: BTreeMap<&MemberId, Vec<&DeploymentRecord>> = BTreeMap::new();
    for record in &deployments {
        let holder = effective_holder(record, &members, now);
        if let Some(holder) = holder { held.entry(holder).or_default().push(record); }
        if let Some((pin, pool)) = record.engine_pin.as_deref().zip(record.writer_pool())
            && holder.and_then(|id| members.get(id)).is_none_or(|member| !member.may_receive_placements(now) || member.control_address.is_none())
        {
            parked_pins.insert((pin, pool, record.storage_namespaces));
        }
    }
    let mut draining = Vec::new();
    for older in members.values().filter(|member| member.assigned_writer.is_none() && member.engine_version != version && member.may_receive_placements(now)
        && member.control_address.is_some())
    {
        let serves_bound_pin = parked_pins.remove(&(older.engine_version.as_str(), older.pool, older.storage_namespaces));
        let serves_unbound_pin = parked_pins.remove(&(older.engine_version.as_str(), older.pool, None));
        if serves_bound_pin || serves_unbound_pin { continue; }
        let targets: Vec<_> = members.values().filter(|target| {
            target.engine_version == version && target.pool == older.pool && target.may_receive_placements(now) && target.control_address.is_some()
        }).collect();
        if targets.is_empty() { continue; }
        if held.get(&older.id).is_some_and(|records| records.iter().any(|record| !targets.iter().any(|target| {
            record.may_place_on(target, now) && record.storage_namespaces.is_none_or(|namespaces| target.storage_namespaces == Some(namespaces))
        }))) { continue; }
        if mark_draining(directory, &older.id, Some(version), false).await? { draining.push(older.id.clone()); }
    }
    Ok(draining)
}

/// Marks every member whose lease expired more than `grace` ago as dead.
/// Placements need no write: a dead member's holdings stop counting through `effective_holder`; this keeps the member list honest.
pub async fn reap_members(directory: &dyn Directory, grace: Duration) -> Result<usize> {
    reap_members_at(directory, now_ms(), grace).await
}

pub async fn reap_members_at(directory: &dyn Directory, now: i64, grace: Duration) -> Result<usize> {
    let mut reaped = 0;
    let threshold = now - grace.as_millis() as i64;
    for member in directory.members().await? {
        if matches!(member.state, MemberState::Dead | MemberState::Retired) || member.lease_expires_at_ms > threshold
        {
            continue;
        }
        let mut dead = member.clone();
        dead.state = MemberState::Dead;
        if let Cas::Applied(_) = directory.replace_member(dead, member.version).await? { reaped += 1; }
    }
    Ok(reaped)
}

#[derive(Clone, Debug)]
pub struct ControllerOptions {
    pub interval: Duration,
    pub grace: Duration,
    pub rebalance_moves: usize,
    pub load_limits: crate::load::LoadLimits,
    pub protected_placement: bool,
    /// Consecutive failed probes after which a node is confirmed dead, ahead of its lease.
    pub suspicion_probes: u32,
    pub probe_timeout: Duration,
    /// The cell's control key, with which the controller signs its probes and moves.
    pub control: ControlKey,
}

impl ControllerOptions {
    pub fn new(control: ControlKey) -> Self { Self { interval: Duration::from_secs(1), grace: Duration::from_secs(5), rebalance_moves: 0, load_limits: Default::default(), protected_placement: false, suspicion_probes: 2, probe_timeout: Duration::from_millis(300), control } }
}

pub struct FailedMemberProbe { control: String, pgwire: String, consecutive: u32 }

impl FailedMemberProbe {
    fn matches(&self, member: &MemberRecord) -> bool {
        member.control_address.as_deref() == Some(self.control.as_str()) && member.address == self.pgwire
    }
}

/// Probes every live node's control and pgwire endpoints and confirms consecutive failures for the same endpoint pair.
/// Safety never depends on the verdict: a wrongly confirmed node's writes are already fenced by the epoch its successor claims.
pub async fn confirm_suspicions(directory: &dyn Directory, failures: &mut BTreeMap<MemberId, FailedMemberProbe>, options: &ControllerOptions) -> Result<usize> {
    use futures::StreamExt;

    if options.suspicion_probes == 0 { return Ok(0); }
    let now = now_ms();
    let mut members = directory.members().await?;
    members.retain(|member| {
        let probe = member.role == MemberRole::Node && member.is_live(now) && member.control_address.is_some();
        if !probe || failures.get(&member.id).is_some_and(|failure| !failure.matches(member)) {
            failures.remove(&member.id);
        }
        probe
    });
    let mut probes = std::pin::pin!(futures::stream::iter(members).map(|member| async move {
        let address = member.control_address.as_deref().expect("members without control addresses were filtered");
        match control::ping(address, options.probe_timeout, &options.control).await {
            Ok(overflows) => {
                let pgwire_ok = crate::gateway::probe_pgwire(&member.address, options.probe_timeout, overflows.is_some()).await;
                let crowded = if !pgwire_ok && let Some(before) = overflows {
                    matches!(control::ping(address, options.probe_timeout, &options.control).await, Ok(Some(after)) if before != after)
                } else { false };
                (member, true, pgwire_ok || crowded)
            }
            Err(_) => (member, false, false),
        }
    }).buffer_unordered(CONCURRENT_SUSPICION_PROBES));
    let mut confirmed = 0;
    while let Some((member, control_ok, pgwire_ok)) = probes.next().await {
        let previous = failures.get(&member.id);
        let consecutive = crate::member_probe::failed_rounds(previous.map_or(0, |probe| probe.consecutive),
            previous.is_some_and(|probe| probe.matches(&member)), control_ok, pgwire_ok);
        if consecutive == 0 { failures.remove(&member.id); continue; }
        let failure = FailedMemberProbe {
            control: member.control_address.clone().expect("the member was probed at this address"),
            pgwire: member.address.clone(), consecutive,
        };
        if consecutive >= options.suspicion_probes {
            // The suspect may still be renewing its lease, so the confirmation re-reads and retries rather than losing to a renewal.
            let mut current = member.clone();
            for _ in 0..8 {
                if matches!(current.state, MemberState::Dead | MemberState::Retired) || !failure.matches(&current) { break; }
                let mut dead = current.clone();
                dead.state = MemberState::Dead;
                match directory.replace_member(dead, current.version).await? {
                    Cas::Applied(_) => { confirmed += 1; break; }
                    Cas::Conflict(Some(stored)) => current = stored,
                    Cas::Conflict(None) => break,
                }
            }
            failures.remove(&member.id);
        } else {
            failures.insert(member.id, failure);
        }
    }
    Ok(confirmed)
}

fn log_controller_error<T>(task: &str, result: Result<T>) {
    if let Err(error) = result {
        tracing::warn!(task, code = %error.code, message = ?error.message, "Multi controller task failed");
    }
}

const CAPACITY_WATCH_INTERVAL: Duration = Duration::from_millis(100);

pub async fn run_controller(directory: Arc<dyn Directory>, options: ControllerOptions, cancellation: CancellationToken) {
    let membership_changed = tokio::sync::Notify::new();
    let liveness = async {
        let mut failures = BTreeMap::new();
        while cancellation.run_until_cancelled(tokio::time::sleep(options.interval)).await.is_some() {
            let reaped = reap_members(directory.as_ref(), options.grace).await;
            if reaped.as_ref().is_ok_and(|count| *count > 0) { membership_changed.notify_one(); }
            log_controller_error("reap_members", reaped);
            if options.suspicion_probes > 0 {
                let confirmed = confirm_suspicions(directory.as_ref(), &mut failures, &options).await;
                if confirmed.as_ref().is_ok_and(|count| *count > 0) { membership_changed.notify_one(); }
                log_controller_error("confirm_suspicions", confirmed);
            }
        }
    };
    let placement = async {
        if options.rebalance_moves == 0 && !options.protected_placement { return; }
        let mut placement_cursor = crate::protected_placement::PlacementCursor::default();
        let mut watch_legacy = options.protected_placement;
        let mut last_revision = if options.protected_placement {
            directory.capacity_state().await.ok().map(|state| {
                watch_legacy = !state.is_sharded();
                state.revision
            })
        } else {
            None
        };
        let mut last_signal = None;
        let mut last_reconcile = tokio::time::Instant::now();
        loop {
            let sleep_for = if options.protected_placement {
                options.interval.min(CAPACITY_WATCH_INTERVAL)
            } else {
                options.interval
            };
            let woken_by_membership = match cancellation.run_until_cancelled(async {
                tokio::select! {
                    _ = membership_changed.notified() => true,
                    _ = tokio::time::sleep(sleep_for) => false,
                }
            }).await {
                Some(woken) => woken,
                None => break,
            };
            if options.protected_placement {
                let signalled = if watch_legacy {
                    false
                } else if let Ok(Some(signal)) = directory.sharded_capacity_signal().await {
                    last_signal.replace(signal) != Some(signal)
                } else {
                    false
                };
                let due = woken_by_membership || signalled
                    || last_reconcile.elapsed() >= options.interval
                    || watch_legacy && match directory.capacity_state().await {
                        Ok(state) => {
                            last_revision != Some(state.revision)
                                || state.pending.is_some()
                                || state.draining.iter().any(|member| state.uses(member))
                        }
                        Err(_) => false,
                    };
                if !due { continue; }
                last_reconcile = tokio::time::Instant::now();
                log_controller_error("protected_placement", crate::protected_placement::reconcile(directory.as_ref(), &options, &mut placement_cursor).await);
                if watch_legacy && let Ok(state) = directory.capacity_state().await {
                    watch_legacy = !state.is_sharded();
                    last_revision = Some(state.revision);
                }
            } else if options.load_limits.enabled() {
                log_controller_error("load_rebalance", crate::load::rebalance(directory.as_ref(), options.rebalance_moves, options.load_limits, &options.control).await);
            } else {
                log_controller_error("rebalance", rebalance(directory.as_ref(), options.rebalance_moves, &options.control).await);
            }
        }
    };
    tokio::join!(liveness, placement);
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU64, sync::Arc, time::Duration};

    use rtdb_directory::{
        CapacityChange, DeploymentRecord, Directory, MemberId, MemberPool, MemberRecord, MemberRole, MemberState,
        MemoryDirectory, PlacementResources, now_ms,
    };
    use tokio::{net::TcpListener, sync::Notify};
    use tokio_util::sync::CancellationToken;

    use super::{ControllerOptions, run_controller};
    use crate::{capability::CellSecret, control::{self, ControlKey, Handler, Request, Response}, load::LoadLimits};

    struct PausedPressure {
        pending: Notify,
        release: CancellationToken,
    }

    #[async_trait::async_trait]
    impl Handler for PausedPressure {
        async fn handle(&self, request: Request) -> Response {
            assert!(matches!(request, Request::PlacementPressure { .. }));
            self.pending.notify_one();
            self.release.cancelled().await;
            Response::PlacementPressure { sample: None }
        }
    }

    #[tokio::test]
    async fn controller_reaps_an_expired_member_while_a_placement_probe_waits() {
        let directory = MemoryDirectory::new();
        let control = ControlKey(CellSecret::generate().unwrap().into());
        let options = ControllerOptions {
            interval: Duration::from_millis(20), grace: Duration::ZERO, suspicion_probes: 0, rebalance_moves: 1,
            load_limits: LoadLimits { tail_bytes: NonZeroU64::new(1), ..Default::default() },
            ..ControllerOptions::new(control.clone())
        };
        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let probe = Arc::new(PausedPressure { pending: Notify::new(), release: CancellationToken::new() });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let make_member = |id: &str, lease, address| MemberRecord {
            id: MemberId(id.into()), role: MemberRole::Node, state: MemberState::Eligible,
            availability_zone: "local".into(), address: String::new(), control_address: address,
            lease_expires_at_ms: lease, pool: MemberPool::General, assigned_writer: None,
            drain_target_engine: None, engine_version: String::new(), storage_namespaces: None, version: 1,
        };
        directory.register_member(make_member("paused", now_ms() + 60_000, Some(listener.local_addr().unwrap().to_string())))
            .await.unwrap();
        let server = tokio::spawn(control::serve(listener, probe.clone(), control, stop.clone()));
        let observe_reaping = async {
            tokio::time::timeout(Duration::from_secs(2), probe.pending.notified()).await.unwrap();
            let expired = directory.register_member(make_member("expired", now_ms(), None)).await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while directory.member(&expired.id).await.unwrap().unwrap().state != MemberState::Dead {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            probe.release.cancel();
            stop.cancel();
        };
        tokio::join!(run_controller(directory.clone(), options, stop.clone()), observe_reaping);
        server.await.unwrap().unwrap();
    }

    struct MoveWorker {
        directory: Arc<MemoryDirectory>,
        member: MemberId,
        address: String,
    }

    #[async_trait::async_trait]
    impl Handler for MoveWorker {
        async fn handle(&self, request: Request) -> Response {
            match request {
                Request::CapacityDemand { .. } => Response::CapacityDemand { usage: PlacementResources::default() },
                Request::ReserveForMove { .. } => Response::Done,
                Request::ParkForMove { name, .. } => {
                    let mut record = self.directory.deployment_by_name(&name).await.unwrap().unwrap();
                    let version = record.version;
                    record.holder = None;
                    assert!(matches!(
                        self.directory.replace_deployment(record, version).await,
                        rtdb_directory::ReplaceOutcome::Applied(_)
                    ));
                    Response::Done
                }
                Request::ActivateForMove { name, .. } | Request::Activate { name } => {
                    let record = self.directory.deployment_by_name(&name).await.unwrap().unwrap();
                    let version = record.version;
                    let state = self.directory.capacity_state().await.unwrap();
                    let members: std::collections::BTreeMap<_, _> = self.directory.members().await.unwrap()
                        .into_iter().map(|m| (m.id.clone(), m)).collect();
                    let mut claimed = rtdb_directory::claim(&record, &self.member, &members, now_ms()).unwrap();
                    claimed.storage_namespaces = members[&self.member].storage_namespaces;
                    let epoch = claimed.epoch;
                    assert!(matches!(
                        self.directory.claim_with_capacity(claimed, version, state.revision).await,
                        rtdb_directory::ReplaceOutcome::Applied(_)
                    ));
                    Response::Held { epoch, address: self.address.clone() }
                }
                other => panic!("unexpected control request: {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn protected_placement_drains_in_one_pass_and_wakes_before_interval() {
        let directory = MemoryDirectory::new();
        let control = ControlKey(CellSecret::generate().unwrap().into());
        let demand = PlacementResources { memory_bytes: 10, cpu_millis_per_second: 10, replay_bytes: 10 };
        let capacity = PlacementResources { memory_bytes: 100, cpu_millis_per_second: 100, replay_bytes: 100 };
        directory.change_capacity(CapacityChange::Initialize { demand }).await.unwrap();

        let stop = CancellationToken::new();
        let _stop = stop.clone().drop_guard();
        let mut servers = Vec::new();
        let namespaces = rtdb_directory::StorageNamespaces { objects: uuid::Uuid::nil(), keys: [1; 32] };
        let make_worker = |id: &str, az: &str| {
            let directory = directory.clone();
            let control = control.clone();
            let stop = stop.clone();
            let id = id.to_owned();
            let az = az.to_owned();
            async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let member = MemberId(id);
                directory.register_member(MemberRecord {
                    id: member.clone(), role: MemberRole::Node, state: MemberState::Eligible,
                    availability_zone: az, address: addr.clone(), control_address: Some(addr.clone()),
                    lease_expires_at_ms: now_ms() + 60_000, pool: MemberPool::General, assigned_writer: None,
                    drain_target_engine: None, engine_version: String::new(), storage_namespaces: Some(namespaces), version: 1,
                }).await.unwrap();
                directory.change_capacity(CapacityChange::Enroll { member: member.clone(), capacity }).await.unwrap();
                let handler = Arc::new(MoveWorker { directory, member: member.clone(), address: addr });
                let task = tokio::spawn(control::serve(listener, handler, control, stop));
                (member, task)
            }
        };
        let (w1, s1) = make_worker("w1", "az-a").await;
        let (w2, s2) = make_worker("w2", "az-b").await;
        let (w3, s3) = make_worker("w3", "az-c").await;
        servers.extend([s1, s2, s3]);

        let mut record = DeploymentRecord::new("shop", "acme", 0);
        record.storage_namespaces = Some(namespaces);
        let record = directory.create_deployment(record).await.unwrap();
        let state = directory.capacity_state().await.unwrap();
        let pair = rtdb_directory::PlacementPair {
            incarnation: record.slot_generation, primary: w1.clone(), backup: w2.clone(), demand,
        };
        assert!(directory.change_capacity(CapacityChange::Propose {
            revision: state.revision, deployment: record.id.clone(), pair, operation: uuid::Uuid::new_v4(),
        }).await.unwrap());
        let state = directory.capacity_state().await.unwrap();
        let members: std::collections::BTreeMap<_, _> = directory.members().await.unwrap()
            .into_iter().map(|m| (m.id.clone(), m)).collect();
        let mut claimed = rtdb_directory::claim(&record, &w1, &members, now_ms()).unwrap();
        claimed.storage_namespaces = Some(namespaces);
        assert!(matches!(
            directory.claim_with_capacity(claimed, record.version, state.revision).await,
            rtdb_directory::ReplaceOutcome::Applied(_)
        ));

        let options = ControllerOptions {
            interval: Duration::from_secs(5), grace: Duration::from_secs(5), suspicion_probes: 0,
            rebalance_moves: 1, protected_placement: true, ..ControllerOptions::new(control)
        };
        let observe_drain = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let started = tokio::time::Instant::now();
            directory.change_capacity(CapacityChange::Drain { member: w1.clone() }).await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    let current = directory.deployment(&record.id).await.unwrap().unwrap();
                    let member = directory.member(&w1).await.unwrap().unwrap();
                    let capacity = directory.capacity_state().await.unwrap();
                    if current.holder.as_ref().is_some_and(|holder| holder != &w1)
                        && member.state == MemberState::Draining
                        && capacity.pending.is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }).await.unwrap();
            assert!(started.elapsed() < Duration::from_secs(1));
            let current = directory.deployment(&record.id).await.unwrap().unwrap();
            assert!(matches!(current.holder.as_ref(), Some(holder) if holder == &w2 || holder == &w3));
            stop.cancel();
        };
        tokio::join!(run_controller(directory.clone(), options, stop.clone()), observe_drain);
        for server in servers {
            server.await.unwrap().unwrap();
        }
    }
}

/// The cell's load as autoscaling reads it: what each node holds, and how many nodes the active deployments need at `target_per_node`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CellStatus {
    pub deployments: usize,
    pub active: usize,
    #[serde(default)]
    pub resident_idle: usize,
    pub parked: usize,
    pub quarantined: usize,
    pub nodes: BTreeMap<String, usize>,
    pub recommended_nodes: usize,
}

pub async fn cell_status(directory: &dyn Directory, target_per_node: usize) -> Result<CellStatus> {
    let members = members(directory).await?;
    let now = now_ms();
    let mut nodes: BTreeMap<String, usize> = members.values().filter(|member| member.role == MemberRole::Node && member.is_live(now)).map(|member| (member.id.to_string(), 0)).collect();
    let deployments = directory.deployments().await?;
    let mut active = 0;
    let mut resident_idle = 0;
    let mut quarantined = 0;
    for deployment in &deployments {
        if deployment.lifecycle == Lifecycle::Quarantined { quarantined += 1; }
        if let Some(holder) = effective_holder(deployment, &members, now) {
            if deployment.is_resident_idle() { resident_idle += 1; } else { active += 1; }
            *nodes.entry(holder.to_string()).or_default() += 1;
        }
    }
    let live = deployments.iter().filter(|deployment| matches!(deployment.lifecycle, Lifecycle::Live | Lifecycle::Quarantined)).count();
    Ok(CellStatus {
        deployments: live, active, resident_idle, parked: live - active - resident_idle, quarantined, nodes,
        recommended_nodes: active.div_ceil(target_per_node.max(1)).max(1),
    })
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PlacementPoolStatus {
    pub eligible: usize,
    pub draining: usize,
    pub holdings: usize,
    #[serde(default)]
    pub resident_idle: usize,
    pub recommended_nodes: usize,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PlacementStatus {
    pub general: PlacementPoolStatus,
    pub isolation: PlacementPoolStatus,
    pub nodes: BTreeMap<String, usize>,
}

/// Placement demand per pool, read through the holder index rather than the deployment inventory.
pub async fn placement_status(directory: &dyn Directory, target_per_node: usize) -> Result<PlacementStatus> {
    let members = members(directory).await?;
    let now = now_ms();
    let mut nodes: BTreeMap<_, (usize, usize)> = members.values().filter(|member| member.may_hold(now))
        .map(|member| (&member.id, (0, 0))).collect();
    for record in live_holdings(directory, &members, now).await? {
        if let Some((held, idle)) = effective_holder(&record, &members, now).and_then(|holder| nodes.get_mut(holder)) {
            *held += 1;
            *idle += usize::from(record.is_resident_idle());
        }
    }
    let pool_status = |pool, minimum| {
        let mut status = PlacementPoolStatus { eligible: 0, draining: 0, holdings: 0, resident_idle: 0, recommended_nodes: 0 };
        for (id, (held, idle)) in &nodes {
            let member = &members[*id];
            if member.pool != pool { continue; }
            status.holdings += held;
            status.resident_idle += idle;
            if member.may_receive_placements(now) { status.eligible += 1; }
            if member.state == MemberState::Draining { status.draining += 1; }
        }
        status.recommended_nodes = (status.holdings - status.resident_idle).div_ceil(target_per_node.max(1)).max(minimum);
        status
    };
    Ok(PlacementStatus {
        general: pool_status(MemberPool::General, 1),
        isolation: pool_status(MemberPool::Isolation, 0),
        nodes: nodes.into_iter().map(|(id, (held, _))| (id.to_string(), held)).collect(),
    })
}
