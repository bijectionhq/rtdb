import RTDB.System.Compose.Deployment
import RTDB.System.Compose.WriterClock

set_option autoImplicit false

/-!
# RTDB.System.Compose.NodeClock

See spec/transaction.allium.

The runs of `Compose.machine` and the times of the heads that their nodes hold.

The machine lets its journal grow by any slots, and a `Database.Replica` has no head time. Both are stated here beside the
machine, as facts about one of its runs. So the machine keeps its states and steps, and every theorem about it still speaks
of the same machine.

* `HeadOf h i held`: a head that applied the first `i` slots of `h` may hold the time `held`. It starts empty, it writes the
  next slot, or it opens the image of another head and folds the slots after it.
* `WrittenFrom`: each slot that a step appends was granted over such a head, at its position.
* `HeadTimes`: what the steps of a run do to the time of a node's head.

Proved: `machine_run`, that every journal of such a run is the history of a writer (`WriterClock.Run`), and `node_run`, that
the slots a node applied are one too, with the time of its head. A head is therefore no earlier than any batch that it applied
(`node_bounds`), also where a declared loss later leaves that batch out of the journal of the successor: the loss changes no
node.

| Premise | Where it comes from |
| --- | --- |
| `opened` | The journal of a new database is empty (`Run.opened`). A successor of a declared loss starts from a prefix (`Run.survives`). |
| `granted` | By type: a decision that appends carries an `AssignedTime`, which only `GrantedTime::at_head` makes. Read: each caller names the head that it decides at, and a rebound Submit goes through `GrantedTime::rebound`. |
| `HeadTimes.moves` | Read: a stored head is read back with the time that it was written with, and replay folds every slot after it. |
-/

namespace RTDB.System.Compose.WriterClock

open RTDB.System.Compose.StampedHistory

variable {V : Type}

/-! ## The applied position of a node -/

private theorem ready_applied (s : Writer.Session.State) (epoch cover : Nat) :
    (Writer.Session.ready s epoch cover).1.applied = s.applied := by
  rw [Writer.Session.ready_eq]
  split
  · rfl
  · split <;> rfl

/-- Only an `applied` event moves the applied position of a session. -/
theorem session_applied (s : Writer.Session.State) (event : Writer.Session.Event) :
    (Writer.Session.step s event).1.applied = s.applied ∨
      ∃ through, event = .applied through ∧ (Writer.Session.step s event).1.applied = max s.applied through := by
  obtain ⟨phase, seen, applied⟩ := s
  cases phase <;> cases event <;> dsimp only [Writer.Session.step] <;> (repeat' split) <;>
    first
      | exact Or.inl rfl
      | exact Or.inr ⟨_, rfl, rfl⟩
      | exact Or.inl (ready_applied _ _ _)
      | exact Or.inr ⟨_, rfl, ready_applied _ _ _⟩
      | simp_all [ready_applied]

private theorem command_applied {command : Database.Command} {through : Nat}
    (applies : command.event = some (.applied through)) : command = .checkpoint through ∨ command = .replay through := by
  cases command with
  | checkpoint cut =>
    have same : cut = through := by simpa [Database.Command.event] using applies
    exact Or.inl (by rw [same])
  | replay cut =>
    have same : cut = through := by simpa [Database.Command.event] using applies
    exact Or.inr (by rw [same])
  | reply observation =>
    cases observation <;> simp [Database.Command.event, Database.Observation.event] at applies
  | claim guard expect => simp [Database.Command.event] at applies
  | installed epoch => simp [Database.Command.event] at applies
  | submit basis digest rest burst => simp [Database.Command.event] at applies
  | failed ends => simp [Database.Command.event] at applies
  | head => simp [Database.Command.event] at applies

private theorem step_applied (command : Database.Command) (replica : Database.Replica) (proposal : Nat) :
    (command.step replica proposal).1.writer.applied = replica.writer.applied ∨
      ∃ through, command.event = some (.applied through) ∧
        (command.step replica proposal).1.writer.applied = max replica.writer.applied through := by
  unfold Database.Command.step
  cases command.event with
  | none => exact Or.inl rfl
  | some event =>
    have moved := session_applied replica.writer event
    cases stepped : Writer.Session.step replica.writer event with
    | mk writer effects =>
      rw [stepped] at moved
      dsimp only
      rw [stepped]
      dsimp only
      rcases moved with same | ⟨through, applies, moved⟩
      · exact Or.inl same
      · exact Or.inr ⟨through, congrArg some applies, moved⟩

/-- A node that runs after a step has started anew, or it ran before the step and applied no more than the journal holds. -/
theorem replica_before {s t : Database.State V} {action : Database.Action} (step : Database.Next s action t)
    {node boot : Nat} {after : Database.Replica} (live : t.replicas node = .running boot after) :
    after = Database.freshReplica ∨ ∃ before, s.replicas node = .running boot before ∧
      (after.writer.applied = before.writer.applied ∨
        (before.writer.applied ≤ after.writer.applied ∧ after.writer.applied ≤ s.journal.view.head)) := by
  cases step with
  | idle => exact Or.inr ⟨after, live, Or.inl rfl⟩
  | journal _ => exact Or.inr ⟨after, live, Or.inl rfl⟩
  | ledger _ _ _ => exact Or.inr ⟨after, live, Or.inl rfl⟩
  | @crash other _ _ _ =>
    dsimp only at live
    by_cases same : node = other
    · rw [same, update_at] at live
      cases live
    · rw [update_elsewhere _ same] at live
      exact Or.inr ⟨after, live, Or.inl rfl⟩
  | @restart other _ _ =>
    dsimp only at live
    by_cases same : node = other
    · rw [same, update_at] at live
      cases live
      exact Or.inl rfl
    · rw [update_elsewhere _ same] at live
      exact Or.inr ⟨after, live, Or.inl rfl⟩
  | @replica other _ before command proposal running allowed =>
    dsimp only at live
    by_cases same : node = other
    · rw [same, update_at] at live
      cases live
      refine Or.inr ⟨before, by rw [same]; exact running, ?_⟩
      rcases step_applied command before proposal with still | ⟨through, applies, moved⟩
      · exact Or.inl still
      · refine Or.inr ?_
        rw [moved]
        rcases command_applied applies with opens | replays
        · subst opens
          obtain ⟨fresh, _, _, inside⟩ := allowed
          have none_ : before.writer.applied = 0 :=
            congrArg (fun replica : Database.Replica => replica.writer.applied) fresh
          omega
        · subst replays
          obtain ⟨_, below, inside⟩ := allowed
          omega
    · rw [update_elsewhere _ same] at live
      exact Or.inr ⟨after, live, Or.inl rfl⟩

/-! ## The time of a head -/

/-- A head that applied the first `i` slots of `h` may hold the time `held`. -/
inductive HeadOf (h : List (Database.Slot V)) : Nat → Option Int → Prop where
  | empty (inherited : Option Int) : HeadOf h 0 inherited
  | wrote {i : Nat} {held next : Option Int} {slot : Database.Slot V} (head : HeadOf h i held)
      (placed : h[i]? = some slot) (step : Follows held slot next) : HeadOf h (i + 1) next
  | folded {j i : Nat} {image : Option Int} (head : HeadOf h j image) (later : j ≤ i) (inside : i ≤ h.length) :
      HeadOf h i (lastTime image ((h.take i).drop j))

/-- A head stays one when the journal grows. -/
theorem HeadOf.grows {h longer : List (Database.Slot V)} (extends_ : h <+: longer) {i : Nat} {held : Option Int}
    (head : HeadOf h i held) : HeadOf longer i held := by
  obtain ⟨more, rfl⟩ := extends_
  induction head with
  | empty inherited => exact HeadOf.empty inherited
  | wrote _ placed step ih =>
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp placed
    exact HeadOf.wrote ih ((List.getElem?_append_left inside).trans placed) step
  | @folded j i image _ later inside ih =>
    have reach : i ≤ (h ++ more).length := by
      rw [List.length_append]
      omega
    have again := HeadOf.folded ih later reach
    rw [List.take_append_of_le_length inside] at again
    exact again

private theorem take_next {h : List (Database.Slot V)} {i : Nat} {slot : Database.Slot V} (placed : h[i]? = some slot) :
    h.take (i + 1) = h.take i ++ [slot] := by
  rw [List.take_add_one, placed]
  rfl

/-- The slots that a head applied are a writer's history with its time, if they are a writer's history at all. -/
theorem HeadOf.run {h : List (Database.Slot V)} {i : Nat} {held : Option Int} (head : HeadOf h i held) :
    (∃ other, Run (h.take i) other) → Run (h.take i) held := by
  induction head with
  | empty inherited =>
    intro _
    exact Run.opened inherited
  | @wrote i held next slot _ placed step ih =>
    rintro ⟨other, whole⟩
    have before := whole.survives i
    rw [List.take_take, Nat.min_eq_left (Nat.le_succ i)] at before
    rw [take_next placed]
    exact Run.wrote (ih before) step
  | @folded j i image _ later _ ih =>
    rintro ⟨other, whole⟩
    have before := whole.survives j
    rw [List.take_take, Nat.min_eq_left later] at before
    have kept : Run ((h.take i).take j) image := by
      rw [List.take_take, Nat.min_eq_left later]
      exact ih before
    exact Run.reopened whole kept

/-! ## The journal -/

/-- Each slot past `old` was granted over a head at its position. -/
def WrittenFrom (old new : List (Database.Slot V)) : Prop :=
  ∀ i slot, old.length ≤ i → new[i]? = some slot → ∃ held next, HeadOf new i held ∧ Follows held slot next

theorem written_run {old new : List (Database.Slot V)} (extends_ : old <+: new) (granted : WrittenFrom old new)
    (run : ∃ held, Run old held) : ∃ held, Run new held := by
  have whole : ∀ k, old.length + k ≤ new.length → ∃ held, Run (new.take (old.length + k)) held := by
    intro k
    induction k with
    | zero =>
      intro _
      obtain ⟨more, rfl⟩ := extends_
      rw [Nat.add_zero, List.take_append_of_le_length (Nat.le_refl _), List.take_length]
      exact run
    | succ k ih =>
      intro inside
      have here : old.length + k < new.length := by omega
      have placed := List.getElem?_eq_getElem here
      obtain ⟨held, next, head, step⟩ := granted (old.length + k) _ (Nat.le_add_right _ _) placed
      refine ⟨next, ?_⟩
      rw [← Nat.add_assoc, take_next placed]
      exact Run.wrote (head.run (ih (Nat.le_of_lt here))) step
  have length := extends_.length_le
  have all := whole (new.length - old.length) (by omega)
  rw [Nat.add_sub_of_le length, List.take_length] at all
  exact all

/-- The journal of a database run at time `n`. -/
def journalAt (run : Compose.Run (Database.machine V)) (n : Nat) : List (Database.Slot V) :=
  (run.state n).journal.view.history

/-- A run whose journal starts as a writer's history and grows by granted slots alone. -/
structure Written (run : Compose.Run (Database.machine V)) : Prop where
  opened : ∃ held, Run (journalAt run 0) held
  granted : ∀ n, WrittenFrom (journalAt run n) (journalAt run (n + 1))

/-- **Every journal of a database's run is a writer's history.** -/
theorem database_run {run : Compose.Run (Database.machine V)} (written : Written run) (n : Nat) :
    ∃ held, Run (journalAt run n) held := by
  induction n with
  | zero => exact written.opened
  | succ n ih => exact written_run (Database.Next.grows (run.next n)).1 (written.granted n) ih

/-- **The run of the deployment is a writer's run**, for each database. -/
theorem machine_run {backend : Backend V} (run : Compose.Run (Compose.machine backend)) (db : DatabaseId)
    (grows : JournalGrows run db) (written : Written (databaseRun run db grows)) (n : Nat) :
    ∃ held, Run (backend.journal (run.state n).log db).view.history held :=
  database_run written n

/-! ## The nodes -/

/-- `time n node` is the time of the head of `node`. A step that opens an image gives it the time of the head that wrote the
image. Every other step folds the slots that the node applied in it, which may be none. -/
structure HeadTimes (run : Compose.Run (Database.machine V)) (time : Nat → NodeId → Option Int) : Prop where
  moves : ∀ (n : Nat) (node : NodeId) (boot : Nat) (before after : Database.Replica),
    (run.state n).replicas node = .running boot before → (run.state (n + 1)).replicas node = .running boot after →
    ((∃ through proposal, run.action n = .replica node (.checkpoint through) proposal) ∧
        HeadOf (journalAt run n) after.writer.applied (time (n + 1) node)) ∨
      time (n + 1) node =
        lastTime (time n node) (((journalAt run n).take after.writer.applied).drop before.writer.applied)

/-- The time of a head that starts empty and folds each slot that its node applies. -/
def foldedTime (run : Compose.Run (Database.machine V)) : Nat → NodeId → Option Int
  | 0, _ => none
  | n + 1, node =>
    match (run.state n).replicas node, (run.state (n + 1)).replicas node with
    | .running _ before, .running _ after =>
      lastTime (foldedTime run n node) (((journalAt run n).take after.writer.applied).drop before.writer.applied)
    | _, _ => none

/-- `HeadTimes` holds of every run, for those times. It asks nothing of the run. -/
theorem folded_times (run : Compose.Run (Database.machine V)) : HeadTimes run (foldedTime run) where
  moves n node boot before after ran live := by
    refine Or.inr ?_
    simp only [foldedTime, ran, live]

theorem node_head {run : Compose.Run (Database.machine V)} {time : Nat → NodeId → Option Int}
    (times : HeadTimes run time) (n : Nat) : ∀ (node boot : Nat) (replica : Database.Replica),
    (run.state n).replicas node = .running boot replica →
      replica.writer.applied ≤ (journalAt run n).length ∧ HeadOf (journalAt run n) replica.writer.applied (time n node) := by
  induction n with
  | zero =>
    intro node boot replica live
    have stopped : (run.state 0).replicas node = .stopped 0 := run.initial node
    rw [live] at stopped
    cases stopped
  | succ n ih =>
    intro node boot after live
    have step : Database.Next (run.state n) (run.action n) (run.state (n + 1)) := run.next n
    have growth : journalAt run n <+: journalAt run (n + 1) := (Database.Next.grows step).1
    rcases replica_before step live with fresh | ⟨before, ran, moved⟩
    · rw [fresh]
      exact ⟨Nat.zero_le _, HeadOf.empty _⟩
    · obtain ⟨inside, head⟩ := ih node boot before ran
      have range : before.writer.applied ≤ after.writer.applied ∧ after.writer.applied ≤ (journalAt run n).length := by
        rcases moved with same | ⟨below, above⟩
        · rw [same]
          exact ⟨Nat.le_refl _, inside⟩
        · exact ⟨below, above⟩
      refine ⟨Nat.le_trans range.2 growth.length_le, HeadOf.grows growth ?_⟩
      rcases times.moves n node boot before after ran live with ⟨_, opened⟩ | folded
      · exact opened
      · rw [folded]
        exact HeadOf.folded head range.1 range.2

/-- What a node has applied. -/
def heldBy (s : Database.State V) (replica : Database.Replica) : List (Database.Slot V) :=
  s.journal.view.history.take replica.writer.applied

/-- **The slots that a node applied are a writer's history, and its head has the time of that history.** -/
theorem node_run {run : Compose.Run (Database.machine V)} (written : Written run) {time : Nat → NodeId → Option Int}
    (times : HeadTimes run time) {n node boot : Nat} {replica : Database.Replica}
    (live : (run.state n).replicas node = .running boot replica) :
    Run (heldBy (run.state n) replica) (time n node) := by
  obtain ⟨_, whole⟩ := database_run written n
  exact (node_head times n node boot replica live).2.run (whole.survives replica.writer.applied)

/-- **A node's head is no earlier than any batch that the node applied.** -/
theorem node_bounds {run : Compose.Run (Database.machine V)} (written : Written run) {time : Nat → NodeId → Option Int}
    (times : HeadTimes run time) {n node boot : Nat} {replica : Database.Replica}
    (live : (run.state n).replicas node = .running boot replica) :
    ∀ g ∈ batchFrames (heldBy (run.state n) replica), ∃ clock, time n node = some clock ∧ frameTime g ≤ clock :=
  (node_run written times live).bounds

/-- A step that leaves the journal as it is appends nothing. -/
theorem nothing_written (h : List (Database.Slot V)) : WrittenFrom h h := by
  intro i slot past placed
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp placed
  omega

/-- A step that appends one slot, granted over a head at the end of the journal. -/
theorem one_written {h : List (Database.Slot V)} {slot : Database.Slot V} {held next : Option Int}
    (head : HeadOf h h.length held) (step : Follows held slot next) : WrittenFrom h (h ++ [slot]) := by
  intro i other past placed
  obtain ⟨inside, found⟩ := List.getElem?_eq_some_iff.mp placed
  have length : (h ++ [slot]).length = h.length + 1 := by simp
  have here : i = h.length := by omega
  subst here
  have same : slot = other := by
    rw [← found]
    simp
  rw [← same]
  exact ⟨held, next, head.grows (List.prefix_append _ _), step⟩

/-- Control: a slot whose time is not after its predecessor's is granted over no head that covers it. -/
theorem a_repeated_time_follows_nothing {f : Core.Framed V} (batch : f.stored.entry.isBatch = true) (next : Option Int) :
    ¬ Follows (some (frameTime f)) (some f) next := by
  intro step
  have shape : Follows (some (frameTime f)) (some f) next =
      ((∃ granted lead request, Core.History.Time.covers granted (some (frameTime f)) ∧
        Core.History.Time.assign lead granted request = .ok (frameTime f)) ∧ next = some (frameTime f)) := ite_eq_left batch
  rw [shape] at step
  obtain ⟨⟨granted, lead, request, above, assigned⟩, _⟩ := step
  cases granted with
  | none => exact above
  | some last =>
    have strict := Core.History.Time.assign_strict assigned
    have reached : frameTime f ≤ last := above
    omega

#print axioms machine_run
#print axioms node_run
#print axioms folded_times
#print axioms node_bounds

end RTDB.System.Compose.WriterClock
