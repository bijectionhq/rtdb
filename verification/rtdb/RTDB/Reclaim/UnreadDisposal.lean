import RTDB.Reclaim.Kernel

set_option autoImplicit false

/-!
When a dropped database may be destroyed although nothing certifies part of its log.

`Kernel.unreadStep` is `kernel_step::unread_step`, and `Kernel.verdict` is the one decision that destroys anything.
This file proves what an exemption needs, and gives a history for each condition in which leaving it out loses data.
`Kernel.owedStep` is `kernel_step::owed_step`, which admits the close of the mark before any of this is judged (`Owed`).
The storage reads that supply the observations are premises. `ClosedMark` covers `MaskingMarkRegisters::close`,
`Keepers` covers the `StoredNowhere` answer of `DatabaseLog::account_uncovered`, `Chain` covers its descent past a lost
segment, `Orders` covers the hold decision an order carries, and `Records` covers `DisposedUnread::record`.
-/

namespace RTDB.Reclaim.UnreadDisposal

open Kernel (DroppedOriginal Evidence FamilyReaders HoldOrigin HoldRuling LaterHolds Unread UnreadStep laterHolds originalDroppedFirst unreadStep unreadOf verdict Db)

/-- An exemption is a drop's only, and needs every condition. -/
theorem excused_needs {dropped staging : Bool} {u : Unread} (h : unreadStep dropped staging u = .excused) :
    dropped = true ∧ staging = false ∧ u.noHold = true ∧ u.holdCurrent = true ∧ u.recorded = true ∧ u.readers ≠ .unknown ∧
      u.accounted = true := by
  obtain ⟨recorded, noHold, holdCurrent, readers, accounted⟩ := u
  cases dropped <;> cases staging <;> cases recorded <;> cases noHold <;> cases holdCurrent <;> cases readers <;> cases accounted <;>
    first
      | exact absurd h (by decide)
      | decide

/-- The keys of a database with an uncertified range are destroyed only under every condition of its exemption. -/
theorem an_uncovered_range_is_destroyed_only_when_excused {e : Evidence} {d : Db} (gone : verdict e = .gone d)
    (uncovered : Kernel.coverageKnown e.coverage = false) (owes : Kernel.endingSkipsCoverage e.ending = false) :
    Kernel.isDropped e.ending.kind = true ∧ e.hasForkStagingWriters = false ∧ e.unread.noHold = true ∧ e.unread.holdCurrent = true ∧
      e.unread.recorded = true ∧ e.unread.readers ≠ .unknown ∧ e.unread.accounted = true := by
  rcases (Kernel.gone_only_with_certified_or_excused_evidence gone).2.2.2.1 with known | skips | excused
  · rw [uncovered] at known
    cases known
  · rw [owes] at skips
    cases skips
  · exact excused_needs excused

/-- The first destructive step, the retirement, needs the same. -/
theorem an_uncovered_range_is_retired_only_when_excused {e : Evidence} {p : Kernel.Plan} (retire : verdict e = .retire p)
    (uncovered : Kernel.coverageKnown e.coverage = false) (owes : Kernel.endingSkipsCoverage e.ending = false) :
    Kernel.isDropped e.ending.kind = true ∧ e.hasForkStagingWriters = false ∧ e.unread.noHold = true ∧ e.unread.holdCurrent = true ∧
      e.unread.recorded = true ∧ e.unread.readers ≠ .unknown ∧ e.unread.accounted = true := by
  rcases (Kernel.retireStep_retire (Kernel.retire_cases retire).2.2.2).1 with known | skips | excused
  · rw [uncovered] at known
    cases known
  · rw [owes] at skips
    cases skips
  · exact excused_needs excused

/-! ## One missing condition at a time -/

/-- A drop with an uncertified range, a living relative and every condition met. -/
def excusedDrop : Evidence :=
  { Kernel.Controls.uncertifiedDrop with unread := ⟨true, true, true, .living, true⟩ }

theorem every_condition_is_needed :
    verdict excusedDrop = .retire ⟨1, false, some none⟩ ∧
      verdict { excusedDrop with unread := ⟨true, false, true, .living, true⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, false, .living, true⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨false, true, true, .living, true⟩ } = .recordUnread 1 ∧
      verdict { excusedDrop with unread := ⟨true, true, true, .unknown, true⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, true, .living, false⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, true, .nobody, false⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with unread := ⟨true, true, true, .nobody, true⟩ } = .retire ⟨1, false, some none⟩ ∧
      verdict { excusedDrop with hasForkStagingWriters := true } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with ending := ⟨1, 5, .lost 2⟩ } = .await .uncertifiedCoverage ∧
      verdict { excusedDrop with issuedInstance := true } = .await .holdInstanceStands := by
  decide

/-! ## An empty list of holds is an answer only when it is complete -/

namespace Orders

/-- What the owner of the holds read: the holds it saw, and whether it knows that it saw them all. -/
structure Listing where
  seen : List Nat
  complete : Bool

/-- The owner's rule for `HoldDecision::NoneStands`. RTDB receives only the answer, so `complete` is the owner's duty. -/
def noneStands (l : Listing) : Bool := l.complete && l.seen.isEmpty

/-- `complete` means that every standing hold was seen. Then the answer is true. -/
theorem no_hold_stands {l : Listing} {standing : List Nat} (answer : noneStands l = true)
    (sound : l.complete = true → ∀ hold, hold ∈ standing → hold ∈ l.seen) : ∀ hold, hold ∉ standing := by
  intro hold stands
  obtain ⟨seen, complete⟩ := l
  cases complete with
  | false => cases answer
  | true =>
    have found := sound rfl hold stands
    cases seen with
    | nil => cases found
    | cons => cases answer

/-- An archive that lacks its last entry lists nothing while a hold stands. Read as an answer, it destroys held data. -/
theorem a_partial_empty_list_hides_a_hold :
    let archive : Listing := ⟨[], false⟩
    let standing := [7]
    archive.seen.isEmpty = true ∧ 7 ∈ standing ∧ noneStands archive = false := by
  decide

/-- `HoldStatement`: an answer with the database it allows to drop. The owner states that id where it decides. RTDB cannot
relate the ledger that was read to a database, so it does not judge the ledger. -/
structure Statement where
  dropped : Nat
  listing : Listing

/-- `HoldStatement::require_dropped` and then the answer. -/
def clears (s : Statement) (database : Nat) : Bool := s.dropped == database && noneStands s.listing

/-- An order that is accepted for `database` rests on an answer about `database`, and no hold on it stands. -/
theorem an_accepted_order_is_clear {s : Statement} {database : Nat} {standing : Nat → List Nat}
    (accepted : clears s database = true)
    (sound : s.listing.complete = true → ∀ hold, hold ∈ standing s.dropped → hold ∈ s.listing.seen) :
    s.dropped = database ∧ ∀ hold, hold ∉ standing database := by
  simp only [clears, Bool.and_eq_true, beq_iff_eq] at accepted
  obtain ⟨rfl, answer⟩ := accepted
  exact ⟨rfl, no_hold_stands answer sound⟩

/-- **Control.** The answer alone, as the order carried it before: true of database 1, it is accepted for database 2,
where a hold stands. -/
theorem an_answer_without_its_database_drops_another :
    let s : Statement := ⟨1, ⟨[], true⟩⟩
    let standing : Nat → List Nat := fun database => if database = 2 then [7] else []
    noneStands s.listing = true ∧ 7 ∈ standing 2 ∧ clears s 1 = true ∧ clears s 2 = false := by
  decide

/-- What the owner of the holds does over time: it acknowledges a hold, or it orders the drop on the holds that stand. -/
inductive Event where
  | hold (id : Nat)
  | order

structure Owner where
  standing : List Nat
  decision : Option Bool

/-- `order` is the read of the holds that an order carries, and `hold` is a hold that covers the dropped database.
The premise about the owner: the read saw every hold committed before it that covers the dropped database, and no hold
that covers that database can be committed after the read, unless no attempt of this drop order is ever sent. `closed` is
its second half, for a run that sends an attempt. `no_hold_stands` takes the first. Nothing here proves either. Bijection
meets it with a frozen writer when an installation retires, and with the closing record for the members of a lost ledger's
lineage. A hold on the installation of a branch commits in the original, whose writer goes on during the drop. So a branch
needs the end that its original recorded: a hold placed after the record covers no ended branch. That is Bijection's law
`BranchEnd.order`, a premise here too. -/
def act (closed : Bool) (o : Owner) : Event → Owner
  | .hold id =>
    match closed, o.decision with
    | true, some _ => o
    | _, _ => ⟨id :: o.standing, o.decision⟩
  | .order =>
    match o.decision with
    | some _ => o
    | none => ⟨o.standing, some o.standing.isEmpty⟩

/-- The decision, read now, is still true. -/
def Current (o : Owner) : Prop := o.decision = some true → o.standing = []

theorem act_current {o : Owner} (now : Current o) (e : Event) : Current (act true o e) := by
  obtain ⟨standing, decision⟩ := o
  cases e with
  | hold id =>
    cases decision with
    | some _ => exact now
    | none =>
      intro clear
      have answer : (none : Option Bool) = some true := clear
      cases answer
  | order =>
    cases decision with
    | some _ => exact now
    | none =>
      intro clear
      cases standing with
      | nil => rfl
      | cons first rest =>
        have answer : some false = some true := clear
        cases answer

/-- `LaterHolds::ClosedBeforeOrder`: the decision of an original stays true, whatever is asked for later. The theorem
assumes that no hold follows the read (`act true`) and does not prove it, see `act`. -/
theorem an_originals_decision_stays_current {o : Owner} (now : Current o) (later : List Event) :
    Current (later.foldl (act true) o) := by
  induction later generalizing o with
  | nil => exact now
  | cons e rest ih => exact ih (act_current now e)

/-- The same with the premise in the open. The owner can commit any hold after its read, and then it sends no attempt of the
order. `sent` says that some attempt was sent, and a decision that arrives with one is still true. `a_branch_is_held_after_its_order` is an order sent all the same. -/
theorem a_sent_order_carries_a_current_decision {o : Owner} {answer : Bool} (read : o.decision = some answer)
    (now : Current o) (later : List Event) {sent : Prop} (premise : sent → ∀ id, Event.hold id ∉ later) (arrived : sent) :
    Current (later.foldl (act false) o) := by
  have quiet := premise arrived
  clear premise
  induction later with
  | nil => exact now
  | cons e rest ih =>
    cases e with
    | hold id => exact absurd (List.mem_cons.mpr (Or.inl rfl)) (quiet id)
    | order =>
      have same : act false o .order = o := by simp only [act, read]
      show Current (rest.foldl (act false) (act false o .order))
      rw [same]
      exact ih fun id there => quiet id (List.mem_cons.mpr (Or.inr there))

/-- What the head of an original lets happen. `suspended` keeps the writer epoch that the suspension froze. -/
inductive Service where
  | serving
  | parked
  | suspended (frozen : Nat)

/-- The original of an installation as its orders meet it. `epoch` is the writer epoch of its head, and `retired` the highest
one that a resume retired. -/
structure Original where
  epoch : Nat
  retired : Nat
  service : Service
  standing : List Nat

/-- What can happen between the read of the holds and the drop. A suspension names the epoch that its caller knew. -/
inductive Between where
  | hold (id : Nat)
  | takeover
  | park
  | wake
  | suspend (named : Nat)
  | erase
  | resume

/-- Every seal moves the epoch of the head, also the one that parks it. A suspension parks a serving head, and changes only the
standing of a parked one. Only a serving writer commits a hold. An erase seats a suspended original again and parks it, so it
moves the epoch and commits no hold. A resume retires every epoch up to the head's. -/
def between (o : Original) (step : Between) : Original :=
  match o.service, step with
  | .serving, .hold id => ⟨o.epoch, o.retired, .serving, id :: o.standing⟩
  | .serving, .takeover => ⟨o.epoch + 1, o.retired, .serving, o.standing⟩
  | .serving, .park => ⟨o.epoch + 1, o.retired, .parked, o.standing⟩
  | .serving, .suspend named =>
    if Kernel.suspendWriter named o.epoch o.retired = .frozen then ⟨o.epoch + 1, o.retired, .suspended named, o.standing⟩ else o
  | .parked, .wake => ⟨o.epoch + 1, o.retired, .serving, o.standing⟩
  | .parked, .suspend named =>
    if Kernel.suspendWriter named o.epoch o.retired = .frozen then ⟨o.epoch, o.retired, .suspended named, o.standing⟩ else o
  | .suspended frozen, .erase => ⟨o.epoch + 1, o.retired, .suspended frozen, o.standing⟩
  | .suspended _, .resume => ⟨o.epoch + 1, max o.retired o.epoch, .serving, o.standing⟩
  | _, _ => o

def frozenEpoch : Service → Option Nat
  | .suspended frozen => some frozen
  | _ => none

/-- `drop_selected` over a head that a suspension could freeze. A quarantined head, and one without room for a park, may name
their own epoch (`barred`). Nothing here covers those two, only the premise about the owner. -/
def accepts (named : Nat) (o : Original) : Bool := Kernel.dropWriter named o.epoch (frozenEpoch o.service) false

/-- The drop arrives. A serving writer is parked first. -/
def arrives (named : Nat) (o : Original) : Bool := accepts named (between o .park)

/-- What stays true after an order that names a frozen epoch: either the suspension stands and the holds are the ones that were
read, or a resume retired the epoch and no later suspension names it. -/
def Halted (named : Nat) (read : List Nat) (o : Original) : Prop :=
  (o.service = .suspended named ∧ o.standing = read ∧ named ≤ o.epoch) ∨
    (named ≤ o.retired ∧ o.service ≠ .suspended named)

theorem frozen_is_unretired {named current retired : Nat} (frozen : Kernel.suspendWriter named current retired = .frozen) :
    retired < named ∧ named ≤ current := by
  unfold Kernel.suspendWriter at frozen
  by_cases gone : named ≤ retired
  · rw [ite_eq_left gone] at frozen
    cases frozen
  · rw [ite_eq_right gone] at frozen
    by_cases ahead : current < named
    · rw [ite_eq_left ahead] at frozen
      cases frozen
    · exact ⟨Nat.lt_of_not_le gone, Nat.le_of_not_lt ahead⟩

theorem names_another {named other current retired : Nat} (gone : named ≤ retired)
    (frozen : Kernel.suspendWriter other current retired = .frozen) : Service.suspended other ≠ .suspended named := by
  intro same
  cases same
  exact absurd (frozen_is_unretired frozen).1 (Nat.not_lt_of_le gone)

theorem halted_step {named : Nat} {read : List Nat} {o : Original} (now : Halted named read o) (step : Between) :
    Halted named read (between o step) := by
  obtain ⟨epoch, retired, service, standing⟩ := o
  rcases now with ⟨same, kept, reached⟩ | ⟨gone, other⟩
  · have same : service = .suspended named := same
    subst same
    cases step with
    | erase => exact .inl ⟨rfl, kept, Nat.le_succ_of_le reached⟩
    | resume =>
      exact .inr ⟨Nat.le_trans reached (Nat.le_max_right retired epoch), fun (s : Service.serving = .suspended named) => nomatch s⟩
    | hold id => exact .inl ⟨rfl, kept, reached⟩
    | takeover => exact .inl ⟨rfl, kept, reached⟩
    | park => exact .inl ⟨rfl, kept, reached⟩
    | wake => exact .inl ⟨rfl, kept, reached⟩
    | suspend again => exact .inl ⟨rfl, kept, reached⟩
  · have gone : named ≤ retired := gone
    have other : service ≠ .suspended named := other
    cases service with
    | serving =>
      cases step with
      | park => exact .inr ⟨gone, fun (s : Service.parked = .suspended named) => nomatch s⟩
      | suspend again =>
        by_cases frozen : Kernel.suspendWriter again epoch retired = .frozen
        · have moved : between ⟨epoch, retired, .serving, standing⟩ (.suspend again) =
              ⟨epoch + 1, retired, .suspended again, standing⟩ := ite_eq_left frozen
          rw [moved]
          exact .inr ⟨gone, names_another gone frozen⟩
        · have stays : between ⟨epoch, retired, .serving, standing⟩ (.suspend again) = ⟨epoch, retired, .serving, standing⟩ :=
            ite_eq_right frozen
          rw [stays]
          exact .inr ⟨gone, other⟩
      | hold id => exact .inr ⟨gone, other⟩
      | takeover => exact .inr ⟨gone, other⟩
      | wake => exact .inr ⟨gone, other⟩
      | erase => exact .inr ⟨gone, other⟩
      | resume => exact .inr ⟨gone, other⟩
    | parked =>
      cases step with
      | wake => exact .inr ⟨gone, fun (s : Service.serving = .suspended named) => nomatch s⟩
      | suspend again =>
        by_cases frozen : Kernel.suspendWriter again epoch retired = .frozen
        · have moved : between ⟨epoch, retired, .parked, standing⟩ (.suspend again) =
              ⟨epoch, retired, .suspended again, standing⟩ := ite_eq_left frozen
          rw [moved]
          exact .inr ⟨gone, names_another gone frozen⟩
        · have stays : between ⟨epoch, retired, .parked, standing⟩ (.suspend again) = ⟨epoch, retired, .parked, standing⟩ :=
            ite_eq_right frozen
          rw [stays]
          exact .inr ⟨gone, other⟩
      | hold id => exact .inr ⟨gone, other⟩
      | takeover => exact .inr ⟨gone, other⟩
      | park => exact .inr ⟨gone, other⟩
      | erase => exact .inr ⟨gone, other⟩
      | resume => exact .inr ⟨gone, other⟩
    | suspended frozen =>
      cases step with
      | resume =>
        exact .inr ⟨Nat.le_trans gone (Nat.le_max_left retired epoch), fun (s : Service.serving = .suspended named) => nomatch s⟩
      | erase => exact .inr ⟨gone, other⟩
      | hold id => exact .inr ⟨gone, other⟩
      | takeover => exact .inr ⟨gone, other⟩
      | park => exact .inr ⟨gone, other⟩
      | wake => exact .inr ⟨gone, other⟩
      | suspend again => exact .inr ⟨gone, other⟩

theorem halted_run (later : List Between) {named : Nat} {read : List Nat} {o : Original} (now : Halted named read o) :
    Halted named read (later.foldl between o) := by
  induction later generalizing o with
  | nil => exact now
  | cons step rest ih => exact ih (halted_step now step)

/-- The drop is accepted only under a suspension that names its epoch. -/
theorem an_accepted_order_names_the_suspension {named : Nat} {o : Original} (accepted : accepts named o = true) :
    o.service = .suspended named := by
  obtain ⟨epoch, retired, service, standing⟩ := o
  cases service with
  | serving => simp [accepts, frozenEpoch, Kernel.dropWriter] at accepted
  | parked => simp [accepts, frozenEpoch, Kernel.dropWriter] at accepted
  | suspended frozen =>
    have same : frozen = named := by simpa [accepts, frozenEpoch, Kernel.dropWriter] using accepted
    exact congrArg Service.suspended same

theorem an_accepted_order_kept_the_holds {named : Nat} {read : List Nat} {o : Original} (now : Halted named read o)
    (accepted : accepts named o = true) : o.standing = read := by
  rcases now with ⟨_, kept, _⟩ | ⟨_, other⟩
  · exact kept
  · exact absurd (an_accepted_order_names_the_suspension accepted) other

theorem park_keeps_the_holds (o : Original) : (between o .park).standing = o.standing := by
  obtain ⟨epoch, retired, service, standing⟩ := o
  cases service <;> rfl

/-- How a frozen writer meets the premise of `ClosedBeforeOrder`. The original is suspended when the holds are read, and the
order names the epoch that the suspension names. Then the drop is accepted only while no hold followed the read, whatever came
between. That the writer was frozen before the read is the owner's word. RTDB checks only that the decision carries the fence of
the suspension (`an_accepted_decision_was_taken_over_the_suspension`). -/
theorem no_hold_follows_a_frozen_writer_that_the_order_names (later : List Between) {o : Original} {named : Nat}
    (halted : o.service = .suspended named) (reached : named ≤ o.epoch)
    (arrived : arrives named (later.foldl between o) = true) : (later.foldl between o).standing = o.standing := by
  have start : Halted named o.standing o := .inl ⟨halted, rfl, reached⟩
  have last : Halted named o.standing (between (later.foldl between o) .park) := halted_step (halted_run later start) .park
  exact (park_keeps_the_holds (later.foldl between o)).symm.trans (an_accepted_order_kept_the_holds last arrived)

/-- A suspension freezes a serving original and a parked one alike, under each epoch that no resume retired. So the two facts
that the theorem above asks for hold after it, and it commits no hold. -/
theorem a_suspension_freezes_whatever_head_it_finds {o : Original} {named : Nat} (runs : ∀ frozen, o.service ≠ .suspended frozen)
    (frozen : Kernel.suspendWriter named o.epoch o.retired = .frozen) :
    (between o (.suspend named)).service = .suspended named ∧ named ≤ (between o (.suspend named)).epoch ∧
      (between o (.suspend named)).standing = o.standing := by
  obtain ⟨epoch, retired, service, standing⟩ := o
  have reached : named ≤ epoch := (frozen_is_unretired frozen).2
  cases service with
  | serving =>
    have moved : between ⟨epoch, retired, .serving, standing⟩ (.suspend named) =
        ⟨epoch + 1, retired, .suspended named, standing⟩ := ite_eq_left frozen
    rw [moved]
    exact ⟨rfl, Nat.le_succ_of_le reached, rfl⟩
  | parked =>
    have moved : between ⟨epoch, retired, .parked, standing⟩ (.suspend named) =
        ⟨epoch, retired, .suspended named, standing⟩ := ite_eq_left frozen
    rw [moved]
    exact ⟨rfl, reached, rfl⟩
  | suspended other => exact absurd rfl (runs other)

/-- The order of an operator from the suspension to the drop: suspend at epoch 1, read that no hold stands, drop with epoch 1.
It is accepted, also after an erase. A resume in between refuses it, and then epoch 1 suspends nothing any more.
**Control.** A rule that compared only the epoch of the head, which the suspension itself had moved, refused each such order, so
no frozen original could be dropped. -/
theorem a_suspended_original_is_dropped_with_the_epoch_it_was_frozen_at :
    let frozen := [Between.suspend 1].foldl between ⟨1, 0, .serving, []⟩
    let erased := [Between.erase].foldl between frozen
    let resumed := [Between.resume, .hold 7].foldl between frozen
    arrives 1 frozen = true ∧ arrives 1 erased = true ∧ arrives 1 resumed = false ∧
      arrives 1 (between resumed (.suspend 1)) = false ∧ (1 == frozen.epoch) = false := by
  decide

/-- The owner knows epoch 1. An idle park moved the head, and maybe a wake did too. The suspension that names epoch 1 freezes
either head, and the drop with epoch 1 is accepted. -/
theorem an_original_that_parked_is_dropped_with_the_epoch_its_owner_knew :
    arrives 1 ([Between.park, .suspend 1].foldl between ⟨1, 0, .serving, []⟩) = true ∧
      arrives 1 ([Between.park, .wake, .suspend 1].foldl between ⟨1, 0, .serving, []⟩) = true := by
  decide

/-- **Control.** The head parked at epoch 2, and the holds are read without a suspension. A wake then commits hold 7, and a
later suspension that names epoch 2 lets an order with that epoch through. So a parked head does not count as frozen, and an
order that names it is refused. -/
theorem a_parked_head_is_no_frozen_writer :
    let parked := [Between.park].foldl between ⟨1, 0, .serving, []⟩
    let later := [Between.wake, .hold 7, .suspend 2].foldl between parked
    arrives 2 parked = false ∧ arrives 2 later = true ∧ 7 ∈ later.standing := by
  decide

/-- **Control.** The original parked at epoch 2 and was suspended under epoch 1. A resume that retired only epoch 1 would let a
late suspension under epoch 2 freeze the writer that the resume seated. It retires the epoch of the head too. -/
theorem a_resume_retires_the_epoch_of_the_head :
    let resumed := [Between.park, .suspend 1, .resume].foldl between ⟨1, 0, .serving, []⟩
    resumed.retired = 2 ∧ Kernel.suspendWriter 2 resumed.epoch resumed.retired = .retired ∧
      Kernel.suspendWriter 2 resumed.epoch 1 = .frozen := by
  decide

/-- **Control.** The owner reads that no hold stands, and the live original commits hold 7. An order that names no writer says
nothing about that, so it leaves a later hold possible, and RTDB no longer takes one (`DropRecord::require_writer`). An
order that names the serving writer is refused. -/
theorem an_order_that_names_no_writer_arrives_after_a_hold :
    let live := [Between.hold 7].foldl between ⟨1, 0, .serving, []⟩
    7 ∈ live.standing ∧ arrives 1 live = false ∧
      laterHolds ⟨1, some 1, none, none, none, none, none, true⟩ = .possible ∧
      laterHolds ⟨1, some 1, none, none, some 1, none, none, true⟩ = .closedBeforeOrder := by
  decide

/-- **Control.** The holds are read before the writer is frozen, and hold 7 commits in between. The drop names the frozen epoch
and is accepted. So the epoch alone does not show that the decision is still true: the premise about the owner stays. -/
theorem a_writer_frozen_after_the_read_has_taken_a_hold :
    let live := [Between.hold 7, .suspend 1].foldl between ⟨1, 0, .serving, []⟩
    arrives 1 live = true ∧ 7 ∈ live.standing := by
  decide

/-- An accepted decision carries the fence of the suspension that stands. If its owner read the holds in the dropped database,
it read at that fence or later. -/
theorem an_accepted_decision_was_taken_over_the_suspension {told read fence : Option Nat}
    (accepted : Kernel.dropFence told read fence false = true) :
    ∃ place, told = some place ∧ fence = some place ∧ ∀ seen, read = some seen → place ≤ seen := by
  cases told with
  | none => simp [Kernel.dropFence] at accepted
  | some told =>
    cases fence with
    | none => simp [Kernel.dropFence] at accepted
    | some fence =>
      cases read with
      | none =>
        have same : told = fence := by simpa [Kernel.dropFence] using accepted
        subst same
        exact ⟨told, rfl, rfl, fun _ absent => nomatch absent⟩
      | some place =>
        have both : told = fence ∧ told ≤ place := by simpa [Kernel.dropFence] using accepted
        obtain ⟨same, reached⟩ := both
        subst same
        exact ⟨told, rfl, rfl, fun _ found => Option.some.inj found ▸ reached⟩

/-- `holds` are the commit positions of the holds in the dropped database. A frozen writer commits none above the fence, so an
accepted decision that was read there saw each of them. -/
theorem a_decision_read_in_the_dropped_database_saw_every_hold {told : Option Nat} {seen fence : Nat} (holds : List Nat)
    (frozen : ∀ hold ∈ holds, hold ≤ fence) (accepted : Kernel.dropFence told (some seen) (some fence) false = true) :
    ∀ hold ∈ holds, hold ≤ seen := by
  obtain ⟨place, _, stands, reached⟩ := an_accepted_decision_was_taken_over_the_suspension accepted
  have same : fence = place := Option.some.inj stands
  subst same
  exact fun hold there => Nat.le_trans (frozen hold there) (reached seen rfl)

/-- **Control.** The holds are read over the suspension with its fence at 3. The database is resumed, commits a hold at 7 and is
suspended again. The order names the new epoch and carries the old decision: it is refused. So is a decision that carries no
fence, and one that was read in the dropped database at 3. The last clause is what stays open: an owner that read the holds in
its ledger before the hold and copies the new fence passes. Only who may order a drop stops that one. -/
theorem a_decision_from_an_earlier_suspension_is_refused :
    Kernel.dropFence (some 3) none (some 7) false = false ∧ Kernel.dropFence none none (some 7) false = false ∧
      Kernel.dropFence (some 7) (some 3) (some 7) false = false ∧ Kernel.dropFence (some 7) none (some 7) false = true := by
  decide

/-- A decision is used only for an original whose order names a writer epoch, for a branch whose original was dropped first, or for a
branch whose order names exactly that branch and the parent it was forked from. For the successor of a lost branch, `parent` is that of the first database of the line (`forkedFrom`). -/
theorem a_decision_is_final_only_with_its_origin {o : HoldOrigin} (settled : laterHolds o ≠ .possible) :
    o.listed = true ∧ ((o.ended = none ∧ o.parent = none ∧ o.founder = some o.database ∧ ∃ epoch, o.writerEpoch = some epoch) ∨
      (o.ended = none ∧ ∃ parent founder ruling original, o.parent = some parent ∧ o.founder = some founder ∧
        o.ruling = some ruling ∧ o.original = some original ∧ originalDroppedFirst parent founder ruling original = true) ∨
      ∃ original, o.ended = some ⟨o.database, original⟩ ∧ o.parent = some original) := by
  obtain ⟨database, founder, parent, ended, writerEpoch, ruling, dropped, listed⟩ := o
  cases listed
  · exact (settled (by cases ended <;> cases parent <;> cases founder <;> cases writerEpoch <;> rfl)).elim
  refine ⟨rfl, ?_⟩
  cases ended with
  | none =>
    cases parent with
    | some parent =>
      cases founder with
      | none => exact (settled rfl).elim
      | some founder =>
        cases writerEpoch with
        | none => exact (settled rfl).elim
        | some epoch =>
          cases ruling with
          | none => exact (settled rfl).elim
          | some ruling =>
            cases dropped with
            | none => exact (settled rfl).elim
            | some dropped =>
              by_cases first : originalDroppedFirst parent founder ruling dropped = true
              · exact .inr (.inl ⟨rfl, parent, founder, ruling, dropped, rfl, rfl, rfl, rfl, first⟩)
              · exact (settled (ite_eq_right first)).elim
    | none =>
      cases founder with
      | none => exact (settled rfl).elim
      | some founder =>
        cases writerEpoch with
        | none => exact (settled rfl).elim
        | some epoch =>
          by_cases same : founder = database
          · subst same
            exact .inl ⟨rfl, rfl, rfl, epoch, rfl⟩
          · exact (settled (ite_eq_right same)).elim
  | some ended =>
    obtain ⟨branch, original⟩ := ended
    cases parent with
    | none => exact (settled rfl).elim
    | some parent =>
      by_cases same : branch = database ∧ original = parent
      · obtain ⟨rfl, rfl⟩ := same
        exact .inr (.inr ⟨_, rfl, rfl⟩)
      · exact (settled (ite_eq_right same)).elim

/-- Database 5 founded its own family and belongs to another installation. A wrong answer named it as the successor of the database
that the owner listed, and the order drops it at its present writer. **Control.** Without the comparison the order would be final. -/
theorem a_decision_for_another_database_is_never_final :
    (∀ o : HoldOrigin, o.listed = false → laterHolds o = .possible) ∧
      laterHolds ⟨5, some 5, none, none, some 4, some (.noneStands 8 5), none, true⟩ = .closedBeforeOrder := by
  refine ⟨fun o other => ?_, by decide⟩
  obtain ⟨database, founder, parent, ended, writerEpoch, ruling, dropped, listed⟩ := o
  subst other
  cases ended <;> cases parent <;> cases founder <;> cases writerEpoch <;> rfl

/-- Branch 2 of original 1. The end of a sibling, an end that another database recorded, and an order that names no end
leave a later hold possible. So does the end of a branch in the order of its original. -/
theorem the_end_of_another_branch_says_nothing :
    laterHolds ⟨2, some 1, some 1, some ⟨2, 1⟩, some 1, none, none, true⟩ = .branchEndedFirst ∧
      laterHolds ⟨2, some 1, some 1, some ⟨3, 1⟩, some 1, none, none, true⟩ = .possible ∧
      laterHolds ⟨2, some 1, some 1, some ⟨2, 9⟩, some 1, none, none, true⟩ = .possible ∧
      laterHolds ⟨2, some 1, some 1, none, some 1, none, none, true⟩ = .possible ∧
      laterHolds ⟨1, some 1, none, some ⟨2, 1⟩, some 1, none, none, true⟩ = .possible := by
  decide

/-- The drop of original 1, decided over ledger 8 at position 5 under a suspension, settles its branch 2, whose order carries
the same decision. **Control.** A Copy has the same place in the family, and it takes holds of its own. A rule that asked only for
the drop of its source would destroy it under such a hold. Its order was decided over ledger 9, or over another read of
ledger 8, or by a release, and then nothing is settled. -/
theorem a_copy_is_not_settled_by_the_drop_of_its_source :
    let source : DroppedOriginal := ⟨1, some 1, none, .noneStands 8 5, some 3, some 7⟩
    let after := fun ruling : HoldRuling => laterHolds ⟨2, some 1, some 1, none, some 4, some ruling, some source, true⟩
    after (.noneStands 8 5) = .originalDroppedFirst ∧ after (.noneStands 9 5) = .possible ∧
      after (.noneStands 8 6) = .possible ∧ after (.released 5) = .possible := by
  decide

/-- Branch 3 of branch 2 of original 1, a parent that nobody froze, and a parent that lives: a later hold stays possible. -/
theorem only_the_frozen_founder_settles_its_branches :
    let ruling := HoldRuling.noneStands 8 5
    laterHolds ⟨3, some 1, some 2, none, some 4, some ruling, some ⟨2, some 1, some 1, ruling, some 3, some 7⟩, true⟩ = .possible ∧
      laterHolds ⟨2, some 1, some 1, none, some 4, some ruling, some ⟨1, some 1, none, ruling, some 3, none⟩, true⟩ = .possible ∧
      laterHolds ⟨2, some 1, some 1, none, some 4, some ruling, none, true⟩ = .possible := by
  decide

/-- `lineage::forked_from`: the database that a line was forked from. A register names the parent, and whether the birth
continues a declared loss of it. -/
def forkedFrom (births : Db → Option (Db × Bool)) : Nat → Db → Option Db
  | 0, _ => none
  | fuel + 1, database =>
    match births database with
    | none => none
    | some (lost, true) => forkedFrom births fuel lost
    | some (parent, false) => some parent

/-- The successor of a declared loss has the origin of the line that it continues, after any number of losses. -/
theorem a_successor_has_the_origin_of_its_line {births : Db → Option (Db × Bool)} {fuel : Nat} {lost successor : Db}
    (continues : births successor = some (lost, true)) :
    forkedFrom births (fuel + 1) successor = forkedFrom births fuel lost := by
  simp [forkedFrom, continues]

/-- The end of a branch settles the order for the database that continues it. That the end covers this database is a
premise about the owner of the holds, as `BranchEnd.order` is for the branch. -/
theorem the_end_of_a_branch_settles_its_successor {births : Db → Option (Db × Bool)} {original lost successor : Db}
    (continues : births successor = some (lost, true)) (forked : births lost = some (original, false))
    (founder : Option Db) (epoch : Option Nat) :
    laterHolds ⟨successor, founder, forkedFrom births 2 successor, some ⟨successor, original⟩, epoch, none, none, true⟩ = .branchEndedFirst := by
  simp [forkedFrom, continues, forked, laterHolds]

/-- Branch 2 of original 1 was lost and 3 continues it. With the direct parent of 3 the order never settles, so an
uncertified range would keep 3 for ever. A successor of the original itself has no origin, and no end settles its order. -/
theorem the_direct_parent_of_a_successor_settles_nothing :
    laterHolds ⟨3, some 1, some 2, some ⟨3, 1⟩, some 1, none, none, true⟩ = .possible ∧
      forkedFrom (fun database => if database = 3 then some (1, true) else none) 2 3 = none ∧
      laterHolds ⟨3, some 1, none, some ⟨3, 1⟩, some 1, none, none, true⟩ = .possible := by
  decide

/-- A hold placed on the branch after the order: the stored decision still says that none stands, and one does. -/
theorem a_branch_is_held_after_its_order :
    let branch := [Event.order, .hold 7].foldl (act false) ⟨[], none⟩
    branch.decision = some true ∧ 7 ∈ branch.standing := by
  decide

end Orders

/-! ## The masking mark closes over no erase that the log still owes in silence

A certified range says only that its frames were opened as sealed. It says nothing about an erase in them whose mark never
rose. So the judgement stands before the close and does not depend on the coverage. -/

namespace Owed

open Kernel (Owed OwedStep owedStep)

/-- What is true when a pass judges an ended log. `owes` says that its newest erase was never published. `publishable` says
that this or a later pass can still publish it. -/
structure World where
  owes : Prop
  publishable : Prop
  living : Prop
  flagged : Prop

/-- What the reads behind `OwedFacts` establish. `masked`: a writer publishes every erase below a root before the root.
`published`: the replay to the End finds the newest erase, the only one that can be owed. `openedClear`: the frames above the
root were read. `impossible`: a part of the range or the mark is proven lost, and neither comes back. `recorded`: `OwedErase::record` stores
the incident after the flags. -/
structure Sound (o : Owed) (w : World) : Prop where
  readers : o.readers = .nobody → ¬ w.living
  masked : o.masked = false → ¬ w.owes
  published : o.published = true → ¬ w.owes
  openedClear : o.openedClear = true → ¬ w.owes
  impossible : o.impossible = true → ¬ w.publishable
  recorded : o.recorded = true → w.flagged

/-- The mark closes over an owed erase only if nobody else reads, or if no later pass could publish it and every living
relative carries its flag. -/
theorem a_closed_mark_hides_no_owed_erase {o : Owed} {w : World} (sound : Sound o w) (close : owedStep o = .close)
    (owes : w.owes) (living : w.living) : ¬ w.publishable ∧ w.flagged := by
  unfold owedStep at close
  split at close
  · rename_i clear
    rcases clear with nobody | unmasked | published | opened
    · exact absurd living (sound.readers nobody)
    · exact absurd owes (sound.masked unmasked)
    · exact absurd owes (sound.published published)
    · exact absurd owes (sound.openedClear opened)
  · split at close
    · cases close
    · rename_i proven
      split at close
      · rename_i recorded
        refine ⟨sound.impossible ?_, sound.recorded recorded⟩
        cases lost : o.impossible with
        | true => rfl
        | false => exact absurd (Or.inl lost) proven
      · cases close

/-- Nothing is proven lost: with a relative that may miss the erase, the mark stays open. -/
theorem a_refusal_keeps_the_mark_open {o : Owed} (whole : o.impossible = false) (reads : o.readers ≠ .nobody)
    (masked : o.masked = true) (unpublished : o.published = false) (unclear : o.openedClear = false) : owedStep o = .wait := by
  have open_ : ¬ (o.readers = .nobody ∨ o.masked = false ∨ o.published = true ∨ o.openedClear = true) := by
    rw [masked, unpublished, unclear]
    intro clear
    rcases clear with nobody | other | other | other
    · exact reads nobody
    · cases other
    · cases other
    · cases other
  unfold owedStep
  rw [ite_eq_right open_, ite_eq_left (Or.inl whole)]

/-- The held last segment opens whole and holds an erase that was never published, and a fork lives. -/
def heldTail : Owed := ⟨.living, true, false, false, false, false⟩

/-- What one attempt to publish says, and what the reads of the log prove. `neverRetried`: the refusal's kind tells its caller
not to repeat the call by itself (`Retry::Never`). -/
structure Attempt where
  refused : Bool
  neverRetried : Bool
  markLost : Bool
  rangeLost : Bool

/-- `admit_close`: the refusal is not used. -/
def Attempt.impossible (a : Attempt) : Bool := a.markLost || a.rangeLost

/-- **Control.** The first rule took a refusal that is never retried as final. An object that is missing while a relative
trims, a denied permission and a shutdown carry that kind too, and the next pass could have published. Over a whole log the
old rule records the incident and then closes, and `Sound.impossible` is false. The rule now waits. -/
theorem a_refusal_that_is_never_retried_is_no_proof :
    let trimming : Attempt := ⟨true, true, false, false⟩
    let old := fun a : Attempt => a.neverRetried || a.impossible
    owedStep { heldTail with impossible := old trimming } = .record ∧
      owedStep { heldTail with impossible := old trimming, recorded := true } = .close ∧
      owedStep { heldTail with impossible := trimming.impossible, recorded := true } = .wait ∧
      ¬ Sound { heldTail with impossible := old trimming, recorded := true } ⟨True, True, True, True⟩ := by
  refine ⟨by decide, by decide, by decide, fun sound => sound.impossible (by decide) trivial⟩

/-- What a disposal without the judgement does here: the range is certified, so the first destructive step follows at once.
The judgement keeps the mark open for the publication, and closes it over an impossible one only with the flags. -/
theorem certified_coverage_does_not_show_an_owed_erase :
    verdict { excusedDrop with coverage := .known, unread := ⟨false, false, false, .unknown, false⟩ } =
        .retire ⟨1, false, some none⟩ ∧
      owedStep heldTail = .wait ∧
      owedStep { heldTail with published := true } = .close ∧
      owedStep { heldTail with impossible := true } = .record ∧
      owedStep { heldTail with impossible := true, recorded := true } = .close ∧
      owedStep { heldTail with impossible := true, recorded := true, readers := .unknown } = .wait := by
  decide

end Owed

/-! ## The masking mark closes before the instances are judged -/

namespace ClosedMark

/-- The register of one database: the last published erase, 0 for none. -/
structure Mark where
  erase : Nat
  closed : Bool

/-- `advance_masking_mark`; a refused raise leaves the register. -/
def raise (m : Mark) (to : Nat) : Mark :=
  if to ≤ m.erase then m else if m.closed then m else { m with erase := to }

/-- `MaskingMarkRegisters::close`. -/
def close (m : Mark) : Mark := { m with closed := true }

theorem raise_closed {m : Mark} (h : m.closed = true) (to : Nat) : raise m to = m := by
  unfold raise
  by_cases hc : to ≤ m.erase <;> simp [hc, h]

theorem closed_is_final {m : Mark} (h : m.closed = true) (later : List Nat) : later.foldl raise m = m := by
  induction later with
  | nil => rfl
  | cons to rest ih =>
    rw [List.foldl_cons, raise_closed h to]
    exact ih

/-- An erase judged after the close has landed, or no delayed publisher can ever land it. Either way its fence instance
protects nothing any more. -/
theorem an_instance_judged_after_the_close_is_settled (m : Mark) (position : Nat) :
    position ≤ (close m).erase ∨ ∀ later : List Nat, ¬ position ≤ (later.foldl raise (close m)).erase := by
  by_cases landed : position ≤ (close m).erase
  · exact .inl landed
  · refine .inr fun later => ?_
    rw [closed_is_final (m := close m) rfl later]
    exact landed

/-- Judged on the open mark, the erase at 8 looks dead, its instance is removed, a relative writes the held unit, and the
delayed raise then hides that write. -/
theorem an_open_mark_can_still_rise :
    let m : Mark := ⟨7, false⟩
    ¬ 8 ≤ m.erase ∧ 8 ≤ ([8].foldl raise m).erase := by
  decide

end ClosedMark

/-! ## Every store that a genesis named answers for itself -/

namespace Keepers

/-- What a keeper answers to a drop. `SignedDrop` names the store that says so. -/
inductive Reply where
  | silent
  | empty (store : Nat)
  | holds (store : Nat)
  deriving DecidableEq

/-- One member of a segment's genesis over time. The keeper runs one store at a time, and a restart on another volume
replaces it. `holds s` says whether store `s` has the segment, also while its disk is detached. -/
structure Keeper where
  named : Nat
  running : Option Nat
  holds : Nat → Bool

def Keeper.reply (k : Keeper) : Reply :=
  match k.running with
  | none => .silent
  | some store => if k.holds store then .holds store else .empty store

/-- `signed_answer` retains Logkeeper’s `MemberAbsence::Empty` proof. Only the store named in the genesis settles its member. -/
def Settled (k : Keeper) : Prop := k.reply = .empty k.named

/-- `stored_nowhere`. A silent member whose exact store an operator recorded as destroyed enters as one that holds
nothing, on the operator's word. A member whose own store answers is judged by that answer alone (`settled_members`). -/
def StoredNowhere (members : List Keeper) : Prop := ∀ k, k ∈ members → Settled k

theorem settled_store_is_empty {k : Keeper} (settled : Settled k) : k.holds k.named = false := by
  obtain ⟨named, running, holds⟩ := k
  cases running with
  | none =>
    have answer : Reply.silent = .empty named := settled
    cases answer
  | some store =>
    have answer : (if holds store then Reply.holds store else Reply.empty store) = .empty named := settled
    by_cases held : holds store = true
    · rw [ite_eq_left held] at answer
      cases answer
    · rw [ite_eq_right held] at answer
      injection answer with same
      show holds named = false
      rw [← same]
      exact Bool.eq_false_iff.mpr held

/-- After every named store answered, none of them can serve the segment again, whichever store each keeper runs later.
`kept` is the premise on Logkeeper: a store without the segment does not get it back after the log ended. -/
theorem nobody_serves_again {members later : List Keeper} (nowhere : StoredNowhere members)
    (kept : later.map (fun k => k.holds k.named) = members.map (fun k => k.holds k.named)) :
    ∀ k, k ∈ later → k.holds k.named = false := by
  intro k mem
  have value : k.holds k.named ∈ later.map (fun k => k.holds k.named) := List.mem_map.mpr ⟨k, mem, rfl⟩
  rw [kept] at value
  obtain ⟨before, there, same⟩ := List.mem_map.mp value
  exact same.symm.trans (settled_store_is_empty (nowhere before there))

/-- A store that holds nothing, and one disk that does. -/
def nothing : Nat → Bool := fun _ => false

def onDisk (disk : Nat) : Nat → Bool := fun store => store == disk

/-- Two of three members hold nothing, which is all that a `QuorumMissing` answer says. The silent third returns and
serves the segment, so a quorum never proves that a range is lost. -/
theorem a_silent_member_can_return :
    let gone : Keeper := ⟨3, none, onDisk 3⟩
    let back : Keeper := { gone with running := some 3 }
    (Keeper.reply ⟨1, some 1, nothing⟩ = .empty 1 ∧ Keeper.reply ⟨2, some 2, nothing⟩ = .empty 2) ∧
      gone.reply = .silent ∧ back.reply = .holds 3 := by
  decide

/-- The third keeper restarts under the same id on an empty volume, as store 30. All three keepers now say that they store
nothing, and the third is not settled: its detached disk still has the segment, and serves it when it returns. A refusal
that names no store cannot tell this history from a loss. -/
theorem a_replaced_store_proves_nothing :
    let replaced : Keeper := ⟨3, some 30, onDisk 3⟩
    let back : Keeper := { replaced with running := some 3 }
    (Keeper.reply ⟨1, some 1, nothing⟩ = .empty 1 ∧ Keeper.reply ⟨2, some 2, nothing⟩ = .empty 2) ∧
      replaced.reply = .empty 30 ∧ replaced.reply ≠ .empty replaced.named ∧ back.reply = .holds 3 := by
  decide

end Keepers

/-! ## A lost segment says nothing about the older ones it hides -/

namespace Chain

/-- What one pass established about a segment itself. -/
inductive Standing where
  | opens
  | lost
  | silent
  deriving DecidableEq

/-- One segment on record, with the positions it holds. Only a segment that opens shows them. -/
structure Segment where
  first : Nat
  last : Nat
  standing : Standing
  deriving DecidableEq

def Segment.holds (s : Segment) (position : Nat) : Prop := s.first ≤ position ∧ position ≤ s.last

/-- Whether `s` leaves `position` to be written off: it is lost itself, or it opens and does not hold the position. -/
def clears (s : Segment) (position : Nat) : Bool :=
  match s.standing with
  | .lost => true
  | .silent => false
  | .opens => !decide (s.first ≤ position ∧ position ≤ s.last)

/-- `DatabaseLog::below_lost`, over the segments that `installed_keepers` names. -/
def writtenOff (record : List Segment) (position : Nat) : Bool := record.all (clears · position)

/-- A position is written off only if the segment that holds it is itself proven lost. The premise is that every segment
which ever held a record is on record. `SegmentCustody` proves it for the head swap. -/
theorem written_off_is_lost {record : List Segment} {position : Nat} (off : writtenOff record position = true)
    {s : Segment} (mem : s ∈ record) (held : s.holds position) : s.standing = .lost := by
  have clear : clears s position = true := List.all_eq_true.mp off s mem
  unfold clears at clear
  split at clear
  · assumption
  · cases clear
  · unfold Segment.holds at held
    rw [decide_eq_true held] at clear
    cases clear

/-- The rule this replaces: the lost segment held the only link downwards, so everything below it is lost too. -/
def writtenOffByTheLink (newest : Segment) (position : Nat) : Bool := decide (position ≤ newest.last)

/-- The third segment is lost, and the first is only silent. By the link its first record is written off, and the keeper
that returns still has it. -/
theorem a_lost_link_writes_off_a_silent_segment :
    let first : Segment := ⟨1, 2, .silent⟩
    let third : Segment := ⟨5, 6, .lost⟩
    writtenOffByTheLink third 1 = true ∧ writtenOff [first, ⟨3, 4, .opens⟩, third] 1 = false := by
  decide

end Chain

/-! ## The incident is stored last -/

namespace Records

inductive Write where
  | flag (relative : Db)
  | incident
  deriving DecidableEq

/-- `DisposedUnread::record`. -/
def writes (relatives : List Db) : List Write := relatives.map Write.flag ++ [.incident]

/-- Wherever the process stops, a stored incident means that every living relative is flagged. -/
theorem an_incident_proves_the_flags (relatives : List Db) (n : Nat) (seen : Write.incident ∈ (writes relatives).take n) :
    ∀ r, r ∈ relatives → Write.flag r ∈ (writes relatives).take n := by
  intro r mem
  unfold writes at seen ⊢
  by_cases short : n ≤ (relatives.map Write.flag).length
  · rw [List.take_append_of_le_length short] at seen
    obtain ⟨_, _, same⟩ := List.mem_map.mp (List.mem_of_mem_take seen)
    cases same
  · have whole : (relatives.map Write.flag ++ [Write.incident]).length ≤ n := by
      rw [List.length_append, List.length_singleton]
      omega
    rw [List.take_of_length_le whole]
    exact List.mem_append.mpr (.inl (List.mem_map.mpr ⟨r, mem, rfl⟩))

/-- The other order can stop after the incident, and the destruction goes on with a relative nobody flagged. -/
theorem an_incident_stored_first_proves_no_flag :
    Write.incident ∈ ([Write.incident, .flag 2] : List Write).take 1 ∧
      Write.flag 2 ∉ ([Write.incident, .flag 2] : List Write).take 1 := by
  decide

end Records

end RTDB.Reclaim.UnreadDisposal
