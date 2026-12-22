import RTDB.Reclaim.Native
import RTDB.System.Multi.LawfulReclamation

set_option autoImplicit false

namespace RTDB.System.Multi.LiveProtection

open RTDB.Reclaim RTDB.Reclaim.Replacement
open LawfulReclamation (heldGraph releasedGraph)

noncomputable section

set_option maxRecDepth 4096

variable {R : Type}

private def write (expected epoch head : Nat) (edit : Native.Edit) : Native.CAS :=
  ⟨expected + 1, expected, expected + 1, some epoch, head, edit⟩

def registration (db : Core.Incarnation) : Native.Edit :=
  .session db (.register ⟨2, [⟨0, none⟩]⟩)

/-- One database's committed CAS stream. The retain tag does not encode
the checkpoint target. The graph operation below supplies that separately. -/
def writes (second : Native.Edit) : List Native.CAS :=
  [write 0 1 0 .install, write 1 1 0 second, write 2 1 6 .advanceHead,
   write 3 2 6 .install, write 4 2 15 .advanceHead, write 5 2 15 .retain]

def replay (db : Core.Incarnation) (n : Nat) : Except String Native.Ledger :=
  ((writes (registration db)).take n).foldlM Native.Ledger.commit {}

def snapshot (db : Core.Incarnation) (n : Nat) (ok : (replay db n).toOption.isSome) :
    Native.Ledger :=
  (replay db n).toOption.get ok

def current (db : Core.Incarnation) := snapshot db 6 rfl

theorem committed (db : Core.Incarnation) :
    replay db 6 = .ok (current db) ∧ (current db).revision = 6 ∧
    (current db).head = 15 ∧ (current db).replicaFloor = 0 ∧ (current db).epoch = some 2 ∧
    (current db).sessions = [(db, .active ⟨2, [⟨0, none⟩]⟩)] ∧ (current db).issued = [] :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Only the native observation supplies head and replica floor.
No Compose action advances either coordinate. -/
private def project (s : Reclaim.State) (l : Native.Ledger) : Reclaim.State :=
  { s with head := l.head, floor := l.replicaFloor, epoch := l.epoch }

def vacant (db : Core.Incarnation) : Reclaim.State :=
  project { Replacement.staged ⟨db, 11⟩ 0 11 0 with
    graph := ⟨fun _ => none, fun _ _ => False⟩, born := fun _ => False } (snapshot db 1 rfl)

/-- For this enrollment the sole registered session requests replay from
its suffix cut. Native coverage alone does not impose this request. -/
def reservation (l : Native.Ledger) : Option Root :=
  match l.sessions with
  | [(owner, .active ⟨_, [⟨prior, none⟩]⟩)] => some ⟨.session owner, replayTarget prior⟩
  | _ => none

def entered (db : Core.Incarnation) : Reclaim.State :=
  let s := vacant db
  let reader := (reservation (snapshot db 2 rfl)).get rfl
  { s with roots := put 1 (some reader) s.roots }

def six (db : Core.Incarnation) := project (entered db) (snapshot db 3 rfl)
def seated (db : Core.Incarnation) := ReaderDuty.seat (six db) 2

/-- The selected single decoded leaf enters the projection only at the
publication observation. The reservation table comes from acquisition. -/
def applied (db : Core.Incarnation) : Reclaim.State :=
  let leaf := Replacement.staged ⟨db, 11⟩ 0 11 15
  project { seated db with graph := leaf.graph, born := leaf.born } (snapshot db 5 rfl)

private theorem zero_floor (s : Reclaim.State) (floor : s.floor = 0)
    (openNames : ∀ x, ¬ s.granted x) (alive : ∀ x, ¬ s.dead x) : s.inv := by
  refine ⟨fun x _ h => h.elim (openNames x) (alive x), ?_, fun x h => (alive x h).elim⟩
  intro p pos hi
  exact (Nat.not_le_of_lt pos (Nat.le_trans hi (Nat.le_of_eq floor))).elim

theorem acquire (db : Core.Incarnation) :
    Reclaim.apply (vacant db) none (.retain (.session db) 1 (replayTarget 0)) =
      .ok (entered db) := by
  have valid : (replayTarget 0).valid (vacant db) := by
    refine ⟨?_, by simp [replayTarget], by simp [replayTarget]⟩
    intro p same
    cases Option.some.inj same
    exact Nat.zero_lt_succ _
  refine apply_of_draft rfl ?_ (zero_floor (entered db) rfl (fun _ h => h) (fun _ h => h)) ?_
  · have active : (vacant db).ended (.session db) = none := rfl
    have fresh : (vacant db).roots 1 = none := rfl
    have free : (vacant db).released 1 = none := rfl
    simp [draft, active, fresh, free, valid, recoveryOwner] <;> rfl
  · rintro ⟨_, _, _, live, _⟩
    have bad := live.1
    cases bad

theorem transfer (db : Core.Incarnation) :
    Reclaim.apply (six db) none (.install 2) = .ok (seated db) :=
  (ReaderDuty.install (s := six db) (old := 1) (next := 2)
    (zero_floor (six db) rfl (fun _ h => h) (fun _ h => h)) rfl (by decide)).1

def pin (db : Core.Incarnation) : Op :=
  .retain (.recovery 11) 0 (recoveryRoot ⟨db, 11⟩ 11).target

private theorem pin_result (db : Core.Incarnation) :
    Reclaim.apply (applied db) (some 2) (pin db) = .ok (heldGraph db) := by
  have path := handoff ⟨db, 11⟩ 0 11 15 (by decide) (by decide)
  obtain ⟨legal, keeps, drafted⟩ := apply_sound path.retain
  let s := reading ⟨db, 11⟩ 0 11 15
  let target := (recoveryRoot ⟨db, 11⟩ 11).target
  change draft s (.retain (.recovery 11) 0 target) = _ at drafted
  have active : s.ended (.recovery 11) = none := rfl
  have fresh : s.roots 0 = none := rfl
  have free : s.released 0 = none := rfl
  have valid : target.valid s := by
    apply Classical.byContradiction
    intro bad
    simp [draft, active, fresh, free, bad] at drafted
  have complete : completeRecovery s target := by
    apply Classical.byContradiction
    intro bad
    simp [draft, active, fresh, free, valid, recoveryOwner, bad] at drafted
  refine apply_of_draft rfl ?_ legal keeps
  change draft (applied db) (.retain (.recovery 11) 0 target) = _
  have validNow : target.valid (applied db) := valid
  have completeNow : completeRecovery (applied db) target := complete
  have activeNow : (applied db).ended (.recovery 11) = none := rfl
  have freshNow : (applied db).roots 0 = none := rfl
  have freeNow : (applied db).released 0 = none := rfl
  simp [draft, activeNow, freshNow, freeNow, validNow, recoveryOwner, completeNow] <;> rfl

/-- Extract the result of the guarded retain, with no default on refusal. -/
def census (db : Core.Incarnation) : Reclaim.State :=
  (Reclaim.apply (applied db) (some 2) (pin db)).toOption.get
    (by rw [pin_result] <;> rfl)

private theorem extract {x : Except Refusal Reclaim.State} {s : Reclaim.State}
    (ok : x = .ok s) (h : x.toOption.isSome) : x.toOption.get h = s := by
  subst x
  rfl

theorem observed (db : Core.Incarnation) : census db = heldGraph db :=
  extract (pin_result db) (by rw [pin_result] <;> rfl)

theorem retain (db : Core.Incarnation) :
    Reclaim.apply (applied db) (some 2)
      (.retain (.recovery 11) 0 (recoveryRoot ⟨db, 11⟩ 11).target) = .ok (census db) := by
  rw [observed]
  exact pin_result db

theorem held (db : Core.Incarnation) : ReaderDuty.Due (census db) 1 db 0 := by
  rw [observed]
  exact ⟨rfl, rfl, rfl⟩

theorem continuity (db : Core.Incarnation) :
    ReaderDuty.Due (entered db) 1 db 0 ∧ ReaderDuty.Due (six db) 1 db 0 ∧
    ReaderDuty.Due (seated db) 1 db 0 ∧ ReaderDuty.Due (applied db) 1 db 0 ∧
    ReaderDuty.Due (census db) 1 db 0 :=
  ⟨⟨rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl⟩, held db⟩

theorem release (db : Core.Incarnation) :
    Reclaim.apply (census db) none (.release 1 .released) = .ok (releasedGraph db) := by
  rw [observed]
  exact (ReaderDuty.succession ⟨db, 11⟩ 0 11 15 (by decide) (by decide)
    (old := 1) (next := 2) (by decide)).release

theorem versioned (db : Core.Incarnation) :
    Compose.Ledger.Next (some ⟨6, census db⟩) (.update 6 none (.release 1 .released))
      (some ⟨7, releasedGraph db⟩) :=
  .update (release db)

/-- The replay release makes no native write. The last native observation
still carries renewal two and the full suffix from zero. -/
theorem active_after_release (db : Core.Incarnation) :
    Compose.Ledger.Next (some ⟨6, census db⟩) (.update 6 none (.release 1 .released))
      (some ⟨7, releasedGraph db⟩) ∧
    ¬ ReaderDuty.Due (releasedGraph db) 1 db 0 ∧
    (current db).sessions = [(db, .active ⟨2, [⟨0, none⟩]⟩)] :=
  ⟨versioned db, (ReaderDuty.cancel (held db) (release db)).1, rfl⟩

/-- A separate branch from native revision six. Even a recorded trim is
insufficient evidence for cessation or a lawful graph decision. -/
theorem trim_keeps_session (db : Core.Incarnation) :
    ¬ TrimSafe (census db) 11 ∧
    ∃ next, (current db).commit ⟨7, 6, 7, some 2, 15, .trimReplica 11⟩ = .ok next ∧
      next.replicaFloor = 11 ∧ next.sessions = [(db, .active ⟨2, [⟨0, none⟩]⟩)] := by
  refine ⟨?_, { current db with revision := 7, replicaFloor := 11 }, rfl, rfl, rfl⟩
  exact suffix_blocker (after := 0) (held db) rfl (by decide)
    (by rw [observed]; exact (by decide : 11 ≤ 15))

/-- These are versioned operations at the indicated observations, separated
by native advances. They are not a Compose trace starting at installation. -/
theorem stages (db : Core.Incarnation) :
    Compose.Ledger.Next (some ⟨1, vacant db⟩)
      (.update 1 none (.retain (.session db) 1 (replayTarget 0))) (some ⟨2, entered db⟩) ∧
    Compose.Ledger.Next (some ⟨3, six db⟩)
      (.update 3 none (.install 2)) (some ⟨4, seated db⟩) ∧
    Compose.Ledger.Next (some ⟨5, applied db⟩)
      (.update 5 (some 2) (pin db)) (some ⟨6, census db⟩) ∧
    (census db).database = db ∧ (census db).head = (current db).head ∧
    (census db).floor = (current db).replicaFloor ∧ (census db).epoch = (current db).epoch ∧
    (census db).roots 1 = reservation (current db) ∧
    (census db).live 0 (recoveryRoot ⟨db, 11⟩ 11) := by
  refine ⟨.update (acquire db), .update (transfer db), .update (retain db), ?_⟩
  rw [observed]
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem authorize (run : ProducedSuffix.Run R) (db : Core.Incarnation) :
    LawfulReclamation.Authorization run db (census db) :=
  LawfulReclamation.authorize run db _ (observed db)

/-- Bind both table issuers and the observed writer at the last cover.
Mapping the external database to the catalog's numeric key remains separate. -/
theorem «scoped» (run : ProducedSuffix.Run R) :
    let db := run.gates.db
    LawfulReclamation.Authorization run db (census db) ∧
    run.gates.a.work.db = db ∧ run.gates.b.work.db = db ∧
    run.gates.delivery.seat 15 db = some (⟨0, 2⟩, 2) ∧
    (census db).database = db ∧ (census db).head = 15 ∧ (census db).floor = 0 ∧
    (census db).epoch = some 2 ∧ (current db).issued = [] := by
  intro db
  refine ⟨authorize run db, run.gates.firstDb, run.gates.secondDb,
    run.gates.delivery.occupied 6 (by decide), ?_⟩
  rw [observed]
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem compose_head {before after : Option Compose.Ledger} {action : Compose.Ledger.Action}
    (step : Compose.Ledger.Next before action after) :
    after.map (fun l => l.image.head) = before.map (fun l => l.image.head) := by
  cases step with
  | lostCAS _ | refused _ => rfl
  | @update before after epoch op ok =>
    have drafted := (apply_sound ok).2.2
    cases op <;> simp only [draft] at drafted
    all_goals repeat' first | contradiction | split at drafted
    all_goals cases drafted <;> rfl

theorem stale (run : ProducedSuffix.Run R) (db : Core.Incarnation) :
    Compose.Ledger.Next (some ⟨6, census db⟩) (.update 5 none (.release 1 .released))
      (some ⟨6, census db⟩) ∧
    ¬ LawfulReclamation.Eligible run.input (census db) 6 ∧
    LawfulReclamation.Eligible run.input (releasedGraph db) 11 := by
  have auth := authorize run db
  refine ⟨.lostCAS (by change some (6 : Nat) ≠ some 5; decide), ?_, auth.eligible⟩
  rw [observed]
  exact auth.permission.blocked

/-- Change just the second edit. Even all four coordinates and the entire
issuance list together cannot certify registration at the decision point. -/
theorem missing_reader (db : Core.Incarnation) :
    ∃ other : Native.Ledger, (writes .retain).foldlM Native.Ledger.commit {} = .ok other ∧
      other.revision = (current db).revision ∧ other.head = (current db).head ∧
      other.replicaFloor = (current db).replicaFloor ∧ other.epoch = (current db).epoch ∧
      other.issued = (current db).issued ∧ other.sessions = [] ∧
      reservation other = none ∧ reservation (current db) = some ⟨.session db, replayTarget 0⟩ := by
  exact ⟨{ revision := 6, epoch := some 2, head := 15 }, rfl, rfl, rfl, rfl, rfl, rfl, rfl,
    rfl, rfl⟩

end

#print axioms committed
#print axioms stages
#print axioms continuity
#print axioms versioned
#print axioms active_after_release
#print axioms trim_keeps_session
#print axioms «scoped»
#print axioms compose_head
#print axioms stale
#print axioms missing_reader

end RTDB.System.Multi.LiveProtection
