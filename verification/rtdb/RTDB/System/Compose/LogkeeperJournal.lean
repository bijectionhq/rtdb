import RTDB.Log.Logkeeper
import RTDB.System.Compose.Deployment

set_option autoImplicit false

/-!
# A Logkeeper-backed deployment backend

`backend H d0 others` is a `Compose.Backend` whose log is the ideal Logkeeper system of one
database born `Cold{empty}`: each log step is a keeper `Step`, and the database journal is the
installed history (`Log.Logkeeper.journal`) with nothing trimmed below it. A read-back of
position `through` with digest `digest` under the writer's own identity is observed only from a
verified page whose record at `through` carries that digest. Every other observation is the
caller's `others`.

Bijection's `RTDBSubstrate` takes three journal clauses as fields. Over this backend they are
theorems with stable names:

- `emptyAtStart`: the journal of the initial state is empty;
- `frameAtPosition`: a frame in slot `index` sits at position `index + 1`, given that the
  writer addresses each frame at the position it is written at;
- `readBackAtPosition`: an observed read-back lies above the floor and names the frame the
  journal holds at that position.

`reachable` shows every state of a run is a reachable keeper state, which the Logkeeper
journal laws (`Log.Logkeeper.journal_interval`, `Timeline.journal_step`) take as premise.
-/

namespace RTDB.System.Compose.LogkeeperJournal

open _root_.Logkeeper.Ideal
open RTDB.Log.Logkeeper (journal VerifiedPage journal_init_empty journal_getElem?_some journal_slot
  journal_head_iff page_record_committed)

variable {V W D X : Type}

/-- A read-back observed from the keeper: a verified page returned position `through` holding a
frame with this digest. -/
def ReadBack (H : D → Database.Slot V → D) (d0 : D) (s : Sys Nat W (Database.Slot V) X)
    (through : Nat) (digest : Core.Digest) : Prop :=
  ∃ (page : VerifiedPage H d0 s) (frame : Core.Framed V),
    (some frame, through) ∈ page.records.zipIdx (page.after + 1) ∧ frame.stored.digest = digest

/-- The database journal of keeper state `s`. -/
noncomputable def journalOf (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop)
    (s : Sys Nat W (Database.Slot V) X) : Database.Journal V where
  view := journal s
  observed session observation := match observation with
    | .readBack _ through digest true => ReadBack H d0 s through digest
    | other => others s session other

/-- The Logkeeper-backed backend: `true` is one keeper step, `false` stutters. -/
noncomputable def backend (H : D → Database.Slot V → D) (d0 : D)
    (others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop) :
    Backend V where
  State := Sys Nat W (Database.Slot V) X
  Action := Bool
  machine :=
    { initial := fun s => ∃ root log0, s = Sys.init root log0
      next := fun s step t => match step with
        | true => Step H d0 s t
        | false => t = s }
  idle := false
  stutter _ := rfl
  requires _ _ _ := []
  journal s _ := journalOf H d0 others s

variable {H : D → Database.Slot V → D} {d0 : D}
  {others : Sys Nat W (Database.Slot V) X → SessionId → Database.Observation → Prop}

/-- Every state of a run over the Logkeeper-backed backend is a reachable keeper state. -/
theorem reachable (run : Run (machine (backend H d0 others))) (time : Nat) :
    Reachable H d0 (run.state time).log := by
  induction time with
  | zero =>
    obtain ⟨root, log0, start⟩ := run.initial.1
    rw [start]
    exact .init root log0
  | succ time ih =>
    have step := Next.log_project (run.next time)
    generalize (run.action time).logLabel = label at step
    cases label with
    | true => exact .step ih step
    | false =>
      have same : (run.state (time + 1)).log = (run.state time).log := step
      rw [same]
      exact ih

/-- Bijection `RTDBSubstrate.emptyAtStart`. -/
theorem emptyAtStart (run : Run (machine (backend H d0 others))) (db : DatabaseId) :
    ((run.state 0).database db).journal.view.history = [] := by
  obtain ⟨root, log0, start⟩ := run.initial.1
  show (journal (run.state 0).log).history = []
  rw [start]
  exact journal_init_empty root log0

/-- Bijection `RTDBSubstrate.frameAtPosition`, given that the writer addresses each frame at
the position it is written at. -/
theorem frameAtPosition (run : Run (machine (backend H d0 others)))
    (addressed : ∀ time p (frame : Core.Framed V),
      history (run.state time).log p = some frame → frame.pos = p) :
    ∀ db time index {frame : Core.Framed V},
      ((run.state time).database db).journal.view.history[index]? = some (some frame) →
        frame.pos = index + 1 := by
  intro db time index frame present
  have slot : (journal (run.state time).log).history[index]? = some (some frame) := present
  exact addressed time (index + 1) frame (journal_getElem?_some slot)

/-- Bijection `RTDBSubstrate.readBackAtPosition`: an observed read-back lies above the floor and
names the frame the journal holds at that position. -/
theorem readBackAtPosition (inj : ChainInjective H) (run : Run (machine (backend H d0 others))) :
    ∀ db time session epoch through digest,
      ((run.state time).database db).journal.observed session (.readBack epoch through digest true) →
      ((run.state time).database db).journal.view.floor < through ∧
        ∃ frame, ((run.state time).database db).journal.view.history[through - 1]? =
          some (some frame) ∧ frame.stored.digest = digest := by
  intro db time session epoch through digest observed
  have read : ReadBack H d0 (run.state time).log through digest := observed
  obtain ⟨page, frame, member, digested⟩ := read
  have reached := reachable run time
  obtain ⟨lo, found⟩ := List.mem_zipIdx_iff_le_and_getElem?_sub.mp member
  obtain ⟨inside, held⟩ := List.getElem?_eq_some_iff.mp found
  obtain ⟨recorded, cover⟩ := page_record_committed inj reached page _ inside
  have position : page.after + (through - (page.after + 1)) + 1 = through := by omega
  rw [position] at recorded cover
  have within := (journal_head_iff (reachable_inv inj reached) through).mpr cover
  refine ⟨show 0 < through by omega, frame, ?_, digested⟩
  show (journal (run.state time).log).history[through - 1]? = some (some frame)
  rw [journal_slot (by omega) within, recorded, held]

end RTDB.System.Compose.LogkeeperJournal
