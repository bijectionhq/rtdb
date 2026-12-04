use rtdb_store::directory::Db;
use rtdb_store::directory::registers::due::DueKind;
use rtdb_types::Result;

use crate::decide::{self, Outcome, ParkRefused};

use super::CellLifecycle;

impl CellLifecycle {
    /// Park (`Hot{me} → Cold{R′}`): storage stops, flushes, fences and cuts a root exact at the recovered end; the
    /// timers the parked database owes are armed; then storage seals (folding an adopted tail, §9 Q3).
    pub async fn park(&self, db: Db) -> Result<Outcome> {
        self.park_if(db, || Some(())).await
    }

    pub async fn park_if<G>(&self, db: Db, admit: impl Fn() -> Option<G>) -> Result<Outcome> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if !self.held.lock().contains_key(&db) { return Ok(Outcome::Done); }
        // Logkeeper refuses a segment's appends once it is `D_SEG` old, before the writer tick rolls it: the park's
        // flush and root would be refused `Expired`, so roll first.
        self.reseal_locked(db).await?;
        let Some(park) = admit() else { return Ok(Outcome::Done); };
        if let Err(error) = self.park_locked(db).await {
            match decide::park_refused(&error.code) {
                ParkRefused::SealOnward => {
                    self.wake_locked(db, true).await?;
                    return Err(error);
                }
                ParkRefused::Again => {
                    drop(park);
                    self.wake_locked(db, true).await?;
                    let Some(_park) = admit() else { return Ok(Outcome::Done); };
                    self.park_locked(db).await?;
                }
                ParkRefused::Fail => return Err(error),
            }
        }
        // Hygiene: the awake timers of this wake. A crash leaves them; they find `Cold` and clear.
        for marker in self.registers.timers().markers_of(&self.options.pool, &db.to_string()).await.unwrap_or_default() {
            if marker.kind == DueKind::Awake { self.clear(&marker).await; }
        }
        Ok(Outcome::Done)
    }
}
