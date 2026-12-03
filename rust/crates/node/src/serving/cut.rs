use rtdb_index::{Snapshot, head::{Cut, HeadState}};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result, rtdb_v1::{At, Basis}};

/// The cut `at` selects against `head`. `Linearizable` is the head: the caller has already confirmed it.
pub(crate) async fn resolve(head: &HeadState, at: At) -> Result<Cut> {
    let current = head.cut();
    match at {
        At::Latest | At::Linearizable => Ok(current),
        At::AtLeast(basis) => {
            require_incarnation(current, basis)?;
            if basis > current.basis { return Err(basis_ahead()); }
            Ok(current)
        }
        At::Exactly(basis) => exact(head, basis).await,
        At::AsOf(time) => {
            let position = head.batch_at(time).await?;
            Ok(Cut { basis: Basis::new(current.basis.incarnation(), position), system_time: head.batch_time(position).await? })
        }
    }
}

pub(crate) async fn exact(head: &HeadState, basis: Basis) -> Result<Cut> {
    let current = head.cut();
    require_incarnation(current, basis)?;
    if basis > current.basis { return Err(basis_ahead()); }
    if basis == current.basis { return Ok(current); }
    Ok(Cut { basis, system_time: head.batch_time(basis.position()).await? })
}

/// The head's own snapshot at the head; below it the current catalog capped at the cut's system time.
pub(crate) fn snapshot(head: &HeadState, cut: Cut) -> Result<Snapshot> {
    if cut == head.cut() { return Ok(head.snapshot.clone()); }
    head.snapshot.clone().with_system_time_cap(Some(cut.system_time))
}

fn require_incarnation(head: Cut, basis: Basis) -> Result<()> {
    if basis.incarnation() != head.basis.incarnation() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation"));
    }
    Ok(())
}

pub(crate) fn basis_ahead() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/basis-ahead", "The requested basis has not applied")
        .with_kind(AnomalyKind::BasisAhead)
}
