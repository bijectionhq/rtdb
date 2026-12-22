import Std

/-!
# A pool move leaves no copy of a row key behind

The timers and the fired entries of a database hold row keys, and they are stored by pool. A review clears the pool of
the head. So no other pool may hold a copy once no move is selected.

A copy is written only by a stager. It starts in the pool that holds the head (`Seats::stage_moved_dues` after
`adopt_move_at`). The selected move in the head is the durable record of the pool that the database left, and
`finish_move` takes it off only after that pool was cleared. A stager looks at its move once more after its last write,
and when the move is over it clears what the head does not name (`stage_move`, `clear_unselected`). That is every copy when
the database left the pool, and the copies of ended deadlines when it stayed (`Late`). A finisher removes only the write
that it read before it saw the head select its move (`Finisher`). A whole index goes only on a record that nothing reads
the database again, and never because no head was found (`Unread`). The deadline index is not here: it is
stored by database, so a move copies no page.

A stager can stop at any point before the database leaves its pool. The premise that remains is `dies`: one that is
suspended until its pool was left, writes, and then stops before it looks again, leaves its last copy. Such a timer
clears itself when it fires, and a reader forgets such a fired entry.

The call that ends a move first empties the source, and takes the move off the head after that (`Generations`). It arms in
the destination what it takes from the source, so a due that the source accepted late is kept (`Handover`). A listing
that is the last one waits for the last write of the writer that was fenced (`Settled`).
-/

namespace RTDB.Erase.MovedCopies

structure Rules where
  adoptsFirst : Bool
  looksAgain : Bool

structure State where
  home : Nat
  source : Option Nat
  copies : Nat → Prop
  stagers : Nat → Nat
  /-- The database left this pool, and a stager can be older than that. -/
  left : Nat → Prop

inductive Step (rules : Rules) : State → State → Prop where
  | adopt {s : State} (to : Nat) (free : s.source = none) :
      Step rules s { s with home := to, source := some s.home }
  | start {s : State} (pool : Nat) (holds : rules.adoptsFirst = true → pool = s.home) :
      Step rules s { s with stagers := fun p => if p = pool then s.stagers p + 1 else s.stagers p }
  | write {s : State} (pool : Nat) (live : 0 < s.stagers pool) :
      Step rules s { s with copies := fun p => p = pool ∨ s.copies p }
  | settle {s : State} (pool : Nat) (live : 0 < s.stagers pool) :
      Step rules s { s with
        copies := fun p => s.copies p ∧ ¬ (rules.looksAgain = true ∧ p = pool ∧ pool ≠ s.home)
        stagers := fun p => if p = pool then s.stagers p - 1 else s.stagers p }
  | dies {s : State} (pool : Nat) (live : 0 < s.stagers pool)
      (early : pool = s.home ∨ s.source = some pool ∨ ¬ s.left pool) :
      Step rules s { s with stagers := fun p => if p = pool then s.stagers p - 1 else s.stagers p }
  | finish {s : State} (old : Nat) (selected : s.source = some old) :
      Step rules s { s with
        source := none
        copies := fun p => s.copies p ∧ p ≠ old
        left := fun p => p = old ∨ s.left p }

inductive Run (rules : Rules) : State → Prop where
  | birth (home : Nat) : Run rules ⟨home, none, fun p => p = home, fun _ => 0, fun _ => False⟩
  | next {before after : State} (rest : Run rules before) (step : Step rules before after) : Run rules after

/-- Every copy is in the head's pool, in the pool that the selected move names, or in one that a stager still clears. -/
def Accounted (s : State) : Prop :=
  (∀ p, s.copies p → p = s.home ∨ s.source = some p ∨ 0 < s.stagers p) ∧
  (∀ p, 0 < s.stagers p → p = s.home ∨ s.source = some p ∨ s.left p)

theorem every_copy_is_accounted {s : State} (run : Run ⟨true, true⟩ s) : Accounted s := by
  induction run with
  | birth home => exact ⟨fun _ h => Or.inl h, fun _ h => absurd h (Nat.lt_irrefl 0)⟩
  | next _ step ih =>
      obtain ⟨copies, stagers⟩ := ih
      cases step with
      | adopt to free =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h with home | selected | live
            · exact Or.inr (Or.inl (congrArg some home.symm))
            · rw [free] at selected; cases selected
            · exact Or.inr (Or.inr live)
          · rcases stagers p h with home | selected | gone
            · exact Or.inr (Or.inl (congrArg some home.symm))
            · rw [free] at selected; cases selected
            · exact Or.inr (Or.inr gone)
      | start pool holds =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h with home | selected | live
            · exact Or.inl home
            · exact Or.inr (Or.inl selected)
            · refine Or.inr (Or.inr ?_)
              by_cases same : p = pool
              · simp [same]
              · simpa [same] using live
          · by_cases same : p = pool
            · exact Or.inl (same.trans (holds rfl))
            · exact stagers p (by simpa [same] using h)
      | write pool live =>
          refine ⟨fun p h => ?_, stagers⟩
          rcases h with same | h
          · exact Or.inr (Or.inr (by rw [same]; exact live))
          · exact copies p h
      | settle pool live =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · obtain ⟨held, kept⟩ := h
            by_cases same : p = pool
            · exact Classical.byCases (fun home => Or.inl home)
                (fun away => absurd ⟨rfl, same, fun home => away (same.trans home)⟩ kept)
            · rcases copies p held with home | selected | other
              · exact Or.inl home
              · exact Or.inr (Or.inl selected)
              · exact Or.inr (Or.inr (by simpa [same] using other))
          · refine stagers p ?_
            by_cases same : p = pool
            · rw [same]; exact live
            · simpa [same] using h
      | dies pool live early =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · by_cases same : p = pool
            · rcases stagers pool live with home | selected | gone
              · exact Or.inl (same.trans home)
              · exact Or.inr (Or.inl (by rw [same]; exact selected))
              · rcases early with home | selected | stays
                · exact Or.inl (same.trans home)
                · exact Or.inr (Or.inl (by rw [same]; exact selected))
                · exact absurd gone stays
            · rcases copies p h with home | selected | other
              · exact Or.inl home
              · exact Or.inr (Or.inl selected)
              · exact Or.inr (Or.inr (by simpa [same] using other))
          · refine stagers p ?_
            by_cases same : p = pool
            · rw [same]; exact live
            · simpa [same] using h
      | finish old selected =>
          refine ⟨fun p h => ?_, fun p h => ?_⟩
          · rcases copies p h.1 with home | source | live
            · exact Or.inl home
            · rw [selected] at source
              exact absurd (Option.some.inj source).symm h.2
            · exact Or.inr (Or.inr live)
          · rcases stagers p h with home | source | gone
            · exact Or.inl home
            · rw [selected] at source
              exact Or.inr (Or.inr (Or.inl (Option.some.inj source).symm))
            · exact Or.inr (Or.inr (Or.inr gone))

/-- What a review relies on (`clear_ended_copies`): with no move selected and no stager at work, the pool of the head is
the only one to clear, whatever moves were adopted, given up or finished before. -/
theorem only_the_heads_pool_holds_a_copy {s : State} (run : Run ⟨true, true⟩ s) (settled : s.source = none)
    (quiet : ∀ p, s.stagers p = 0) {p : Nat} (held : s.copies p) : p = s.home := by
  rcases (every_copy_is_accounted run).1 p held with home | selected | live
  · exact home
  · rw [settled] at selected; cases selected
  · rw [quiet p] at live; exact absurd live (Nat.lt_irrefl 0)

/-- Control 1. A destination that arms before it adopts leaves its copies when the move is given up there. -/
theorem staging_before_adoption_leaves_a_copy :
    ∃ s, Run ⟨false, true⟩ s ∧ s.source = none ∧ (∀ p, s.stagers p = 0) ∧ s.copies 1 ∧ s.home = 0 := by
  have armed := Run.next (Run.next (Run.birth (rules := ⟨false, true⟩) 0)
    (Step.start 1 (fun early => absurd early (by decide)))) (Step.write 1 (by decide))
  refine ⟨_, Run.next armed (Step.dies 1 (by decide) (Or.inr (Or.inr id))), rfl, fun p => ?_, Or.inl rfl, rfl⟩
  by_cases same : p = 1 <;> simp [same]

/-- Control 2. A stager that wakes after the database left its pool and does not look again leaves a copy there. -/
theorem a_late_stager_that_does_not_look_again_leaves_a_copy :
    ∃ s, Run ⟨true, false⟩ s ∧ s.source = none ∧ (∀ p, s.stagers p = 0) ∧ s.copies 0 ∧ s.home = 1 := by
  have moved := Run.next (Run.next (Run.next (Run.birth (rules := ⟨true, false⟩) 0)
    (Step.start 0 (fun _ => rfl))) (Step.adopt 1 rfl)) (Step.finish 0 rfl)
  refine ⟨_, Run.next (Run.next moved (Step.write 0 (by decide))) (Step.settle 0 (by decide)), rfl, fun p => ?_,
    ⟨Or.inl rfl, fun looks => absurd looks.1 (by decide)⟩, rfl⟩
  by_cases same : p = 0 <;> simp [same]

/-! ## Late: a stager that wakes in the pool that still holds the head -/

/-- What one pool stores for the database, and what the head names now. Both are sets of deadlines. -/
structure Pool where
  named : Nat → Prop
  copies : Nat → Prop

/-- A stager writes what it read, which can be older than an erase. -/
def Pool.staged (pool : Pool) (read : Nat → Prop) : Pool :=
  { pool with copies := fun d => read d ∨ pool.copies d }

/-- `clear_unselected`: the listed copies that the head does not name go. -/
def Pool.judged (pool : Pool) : Pool :=
  { pool with copies := fun d => pool.copies d ∧ pool.named d }

/-- Whatever a late stager read, no copy of an ended deadline is left, and every named copy stays. -/
theorem a_late_stager_leaves_only_what_the_head_names (pool : Pool) (read : Nat → Prop) (d : Nat) :
    ((pool.staged read).judged.copies d → pool.named d) ∧
    (pool.named d → pool.copies d → (pool.staged read).judged.copies d) :=
  ⟨fun held => held.2, fun named held => ⟨Or.inr held, named⟩⟩

/-- Control 3. A stager that returns because the head is in its pool leaves the row that an erase ended. -/
theorem a_stager_that_trusts_a_head_in_its_pool_leaves_an_ended_row :
    ∃ (pool : Pool) (read : Nat → Prop) (d : Nat), (pool.staged read).copies d ∧ ¬ pool.named d :=
  ⟨⟨fun _ => False, fun _ => False⟩, fun d => d = 7, 7, Or.inl rfl, id⟩

/-! ## Finisher: a call that wakes after another one finished its move -/

/-- The times of one move, in the order of the head's writes, and one removal at its source. A copy enters the source before
the database left it (`left`), or after a later adoption, which waits for the finish (`finished`). -/
structure Removal where
  left : Nat
  finished : Nat
  written : Nat
  read : Nat
  checked : Nat
  order : left < finished
  copy : written < left ∨ finished < written
  readsWritten : written ≤ read
  readFirst : read ≤ checked

/-- A copy that was read before the head was seen to select the move belongs to the stay that the move ended. The removal
names the write that was read, so it takes nothing else, however late it lands. -/
theorem a_finisher_takes_only_what_its_move_left (r : Removal) (selected : r.checked < r.finished) : r.written < r.left := by
  have := r.copy
  have := r.readsWritten
  have := r.readFirst
  omega

/-- Control 4. The route's record of the move stays true after the finish. A finisher that asks only it takes a later copy. -/
theorem a_finisher_that_asks_only_the_route_takes_a_later_copy : ∃ r : Removal, r.finished < r.written :=
  ⟨⟨1, 2, 3, 3, 3, by decide, Or.inr (by decide), by decide, by decide⟩, by decide⟩

/-! ## Generations: why the source is emptied before the move ends -/

/-- What the index of one pool holds for one deadline: the generation of its timer, and the next one that is free. -/
structure Index where
  stored : Option Nat
  next : Nat

/-- A timer that is armed again keeps its generation. Only one that is not there gets a new one. -/
def Index.arm (i : Index) : Index :=
  match i.stored with
  | some _ => i
  | none => { stored := some i.next, next := i.next + 1 }

def Index.empty (i : Index) : Index := { i with stored := none }

/-- A removal names the generation that it read. -/
def Index.remove (i : Index) (generation : Nat) : Index := if i.stored = some generation then i.empty else i

inductive After (i : Index) : Index → Prop where
  | refl : After i i
  | arm (m : Index) (rest : After i m) : After i m.arm
  | empties (m : Index) (rest : After i m) : After i m.empty

/-- The order that a removal by generation relies on. Once the source was emptied, no later timer has a generation that was
read before, so a removal that wakes after the end of its move takes nothing. -/
theorem a_removal_after_an_emptied_source_takes_no_later_timer {i j : Index} (after : After i.empty j) {generation : Nat}
    (read : generation < i.next) : j.remove generation = j := by
  have later : i.next ≤ j.next ∧ ∀ g, j.stored = some g → i.next ≤ g := by
    induction after with
    | refl => exact And.intro (Nat.le_refl _) (fun _ held => by simp [Index.empty] at held)
    | arm m _ ih =>
        cases held : m.stored with
        | some g =>
            have same : m.arm = m := by simp [Index.arm, held]
            rw [same]; exact ih
        | none =>
            have armed : m.arm = { stored := some m.next, next := m.next + 1 } := by simp [Index.arm, held]
            rw [armed]
            refine And.intro (Nat.le_succ_of_le ih.1) (fun g new => ?_)
            have same : m.next = g := Option.some.inj new
            exact same.symm.subst (motive := fun g => i.next ≤ g) ih.1
    | empties m _ ih => exact And.intro ih.1 (fun _ held => by simp [Index.empty] at held)
  unfold Index.remove
  split
  next held => exact absurd (later.2 _ held) (Nat.not_le_of_lt read)
  next => rfl

/-- Control 6. When the move ends before its source is empty, the database can come back and arm the timer again under the
same generation. A removal of the first call then takes a timer that the head names. -/
theorem a_removal_after_a_source_that_was_not_emptied_takes_a_later_timer :
    ∃ (i : Index) (generation : Nat), generation < i.next ∧ i.arm.stored = some generation ∧
      (i.arm.remove generation).stored = none :=
  Exists.intro { stored := some 0, next := 1 } (Exists.intro 0 (And.intro (by decide) (And.intro rfl (by decide))))

/-! ## Handover: a due that the source accepts after the destination read its queue -/

/-- One due of the database that moves. `accepted` holds while the due is owed. A run ends it. -/
structure Handover where
  published : Bool
  source : Bool
  destination : Bool
  accepted : Bool

/-- `carries` says whether the retirement arms in the destination what it removes. -/
inductive Handover.Step (carries : Bool) : Handover → Handover → Prop where
  /-- An arm writes and then reads the route again. It is accepted only while the route still names the source
  (`arm_after_erase`). -/
  | arm {h : Handover} (before : h.published = false) : Handover.Step carries h { h with source := true, accepted := true }
  | stageIn {h : Handover} : Handover.Step carries h { h with destination := h.destination || h.source }
  | publish {h : Handover} : Handover.Step carries h { h with published := true }
  /-- Only the pool that the route names runs the due. -/
  | run {h : Handover} (after : h.published = true) (held : h.destination = true) :
      Handover.Step carries h { h with destination := false, accepted := false }
  /-- The retirement follows the publication. -/
  | retire {h : Handover} (after : h.published = true) :
      Handover.Step carries h { h with destination := h.destination || (carries && h.source), source := false }

inductive Handover.Moves (carries : Bool) : Handover → Prop where
  | start : Handover.Moves carries { published := false, source := false, destination := false, accepted := false }
  | next {before after : Handover} (rest : Handover.Moves carries before) (step : Handover.Step carries before after) :
      Handover.Moves carries after

/-- No due that the source accepted is absent from both pools. -/
theorem Handover.every_accepted_due_is_kept {h : Handover} (moves : Handover.Moves true h) (owed : h.accepted = true) :
    h.source = true ∨ h.destination = true := by
  induction moves with
  | start => exact absurd owed (by simp)
  | next _ step ih =>
      cases step with
      | arm _ => exact Or.inl rfl
      | stageIn =>
          rcases ih owed with source | destination
          · exact Or.inl source
          · exact Or.inr (by simp [destination])
      | publish => exact ih owed
      | run _ _ => exact absurd owed (by simp)
      | retire _ =>
          rcases ih owed with source | destination
          · exact Or.inr (by simp [source])
          · exact Or.inr (by simp [destination])

/-- Control 8. The destination reads the queue, the source accepts a due, the route is published, and a retirement that
only removes takes the one copy. -/
theorem Handover.a_retirement_that_only_removes_loses_a_due :
    ∃ h, Handover.Moves false h ∧ h.accepted = true ∧ h.source = false ∧ h.destination = false :=
  Exists.intro _ (And.intro
    (Handover.Moves.next (Handover.Moves.next (Handover.Moves.next (Handover.Moves.next Handover.Moves.start
      Handover.Step.stageIn) (Handover.Step.arm rfl)) Handover.Step.publish) (Handover.Step.retire rfl))
    (And.intro rfl (And.intro rfl rfl)))

/-! ## Settled: the last write of a writer that was fenced -/

/-- The last storage request of a fenced writer, in the time of the keepers. It was sent while a lease of the writer still
held. A process that was suspended before it sent the request is outside this premise, and no number covers it. -/
structure LastWrite where
  leases : Nat
  inFlight : Nat
  sent : Nat
  landed : Nat
  leased : sent ≤ leases
  bounded : landed ≤ sent + inFlight

/-- `UnreadHead::of_settled`, for a disposal and for a declared loss alike: a listing after the wait finds every copy. -/
theorem a_listing_after_the_wait_finds_the_last_copy (w : LastWrite) {listed : Nat}
    (waited : w.leases + w.inFlight < listed) : w.landed < listed := by
  have := w.leased
  have := w.bounded
  omega

/-- Control 7. A release that waits for the leases alone, or for nothing, can list before the last copy lands. -/
theorem a_listing_without_the_wait_misses_the_last_copy :
    ∃ (w : LastWrite) (listed : Nat), w.leases < listed ∧ listed < w.landed :=
  Exists.intro (LastWrite.mk 1 5 1 4 (by decide) (by decide)) (Exists.intro 2 (And.intro (by decide) (by decide)))

/-! ## Unread: what lets a whole index go -/

/-- Whether a database has a head, and whether a record says that nothing reads it again. -/
structure Life where
  head : Bool
  ended : Bool

inductive Lives : Life → Life → Prop where
  | refl {l : Life} : Lives l l
  /-- A birth publishes a head over pages that it staged before. -/
  | born {l m : Life} (rest : Lives l m) (unended : m.ended = false) : Lives l ⟨true, false⟩
  /-- The End, its settled disposal or the release after a loss is recorded, and the head can be gone. -/
  | ends {l m : Life} (rest : Lives l m) : Lives l ⟨false, true⟩

theorem nothing_reads_a_recorded_end_again {l m : Life} (lives : Lives l m) (ended : l.ended = true) (gone : l.head = false) :
    m.ended = true ∧ m.head = false := by
  induction lives with
  | refl => exact ⟨ended, gone⟩
  | born _ unended ih => rw [ih.1] at unended; cases unended
  | ends _ _ => exact ⟨rfl, rfl⟩

/-- Control 5. A database with no head yet can still get one that names its staged pages. -/
theorem no_head_yet_is_no_end : ∃ l m : Life, l.head = false ∧ Lives l m ∧ m.head = true :=
  ⟨⟨false, false⟩, ⟨true, false⟩, rfl, Lives.born Lives.refl rfl, rfl⟩

end RTDB.Erase.MovedCopies
