import RTDB.Erase.Inflight

/-!
# An acknowledged erase stays erased

`Step` has one constructor for each event that can come between an erase and a later read:

* `mark`: the issuer raises its masking mark over the erase. The mark and its ledger entry are durable.
* `acknowledge`: the erase is acknowledged, which needs the mark. A retry marks or acknowledges again.
* `open_`: a read opens a view. It reads the mark of every database of its chain afresh (`read_masks`).
* `crash`: a database loses its writer and every view it served. Writer replacement and recovery are a `crash`
  followed by `open_`: nothing volatile is carried across.
* `birth`: a fork, a restore or a declared-loss successor is born with its parent's whole chain.
* `tick`: time passes.

`acknowledged_erase_hides_from_every_later_view` holds after any sequence of them. A view opened before the mark can
still be answering, and `missed_erase_is_released_before_its_cutoff` bounds it: its answer leaves before the erase's
recorded in-flight cutoff.

This is the logical half. That a finished purge leaves no stored copy is `Erase.Review.ready_cohort_holds_nothing`,
`Erase.Answers.settled_scope_holds_no_answer` and `Erase.ForkScope.every_fork_is_walked_or_born_clean`.

Premises of a use: marks and ledger entries are durable and only grow, a chain never loses a database, a read opens its
masks from fresh marks, and every read applies the mask it opened. Verus area `erase_fences` ties `Step.mark` to the
production transition of a mark, `Erase.HeldLedger` with link area `held_ledger` ties `Step.open_` to the refresh of a
reader, and link area `erase_acknowledgement` ties the check of an acknowledgement. `HeldLedger` also ties `crash` to a
reader that starts empty (`a_new_reader_holds_every_counted_entry`), and `birth` to the chain of a child, over the contract
of Verus `lineage_chain` (`a_child_reads_every_ledger_of_its_parent`). That a child records its parent and the parent's
ancestors is read in the source (`DbHead::with_ancestors`).

Row reads take their mask from `admit_replica_read`, whose `read_masks` reads every mark afresh. The writer's own head
can carry an ancestor's mark up to `L_KEY` old (`AncestorMarks::Leased`), so an answer taken from that head without an
admission would be outside this law.
-/

namespace RTDB.Erase.Lifetime

structure Mark where
  db : Nat
  subject : Nat
  at_ : Int

structure View where
  db : Nat
  mask : List Nat
  openedAt : Int

structure State where
  clock : Int
  chain : Nat → List Nat
  marks : List Mark
  acked : List (Nat × Nat)
  views : List View

/-- What a view of `db` opened now hides: every mark of its chain. -/
def State.mask (s : State) (db : Nat) : List Nat :=
  (s.marks.filter fun m => decide (m.db ∈ s.chain db)).map Mark.subject

theorem mem_mask {s : State} {db subject : Nat} :
    subject ∈ s.mask db ↔ ∃ m ∈ s.marks, m.db ∈ s.chain db ∧ m.subject = subject := by
  simp [State.mask, and_assoc]

def State.bear (s : State) (parent child : Nat) : State :=
  { s with chain := fun db => if db = child then child :: s.chain parent else s.chain db }

inductive Step : State → State → Prop
  | tick (s : State) (later : Int) (forward : s.clock ≤ later) : Step s { s with clock := later }
  | mark (s : State) (db subject : Nat) :
      Step s { s with clock := s.clock + 1, marks := ⟨db, subject, s.clock + 1⟩ :: s.marks }
  | acknowledge (s : State) (m : Mark) (raised : m ∈ s.marks) :
      Step s { s with acked := (m.db, m.subject) :: s.acked }
  | open_ (s : State) (db : Nat) (born : s.chain db ≠ []) :
      Step s { s with views := ⟨db, s.mask db, s.clock⟩ :: s.views }
  | crash (s : State) (db : Nat) : Step s { s with views := s.views.filter fun v => decide (v.db ≠ db) }
  | birth (s : State) (parent child : Nat) (unborn : s.chain child = []) : Step s (s.bear parent child)

inductive Reach : State → State → Prop
  | refl (s : State) : Reach s s
  | step {s t u : State} (run : Reach s t) (next : Step t u) : Reach s u

structure Inv (s : State) : Prop where
  stamped : ∀ m ∈ s.marks, m.at_ ≤ s.clock
  raised : ∀ e ∈ s.acked, ∃ m ∈ s.marks, m.db = e.1 ∧ m.subject = e.2
  born : ∀ v ∈ s.views, s.chain v.db ≠ []
  opened : ∀ v ∈ s.views, v.openedAt ≤ s.clock
  masked : ∀ v ∈ s.views, ∀ m ∈ s.marks, m.db ∈ s.chain v.db → m.at_ ≤ v.openedAt → m.subject ∈ v.mask

theorem step_inv {s t : State} (inv : Inv s) (step : Step s t) : Inv t := by
  cases step with
  | tick later forward =>
    exact ⟨fun m h => Int.le_trans (inv.stamped m h) forward, inv.raised, inv.born,
      fun v h => Int.le_trans (inv.opened v h) forward, inv.masked⟩
  | mark db subject =>
    refine ⟨?_, ?_, inv.born, ?_, ?_⟩
    · intro m h
      rcases List.mem_cons.mp h with rfl | old
      · exact Int.le_refl _
      · have := inv.stamped m old
        show m.at_ ≤ s.clock + 1
        omega
    · intro e h
      obtain ⟨m, held, same⟩ := inv.raised e h
      exact ⟨m, List.mem_cons_of_mem _ held, same⟩
    · intro v h
      have := inv.opened v h
      show v.openedAt ≤ s.clock + 1
      omega
    · intro v h m raised inChain before
      rcases List.mem_cons.mp raised with rfl | old
      · have := inv.opened v h
        have before' : s.clock + 1 ≤ v.openedAt := before
        omega
      · exact inv.masked v h m old inChain before
  | acknowledge m raised =>
    refine ⟨inv.stamped, ?_, inv.born, inv.opened, inv.masked⟩
    intro e h
    rcases List.mem_cons.mp h with rfl | old
    · exact ⟨m, raised, rfl, rfl⟩
    · exact inv.raised e old
  | open_ db born =>
    refine ⟨inv.stamped, inv.raised, ?_, ?_, ?_⟩
    · intro v h
      rcases List.mem_cons.mp h with rfl | old
      · exact born
      · exact inv.born v old
    · intro v h
      rcases List.mem_cons.mp h with rfl | old
      · exact Int.le_refl _
      · exact inv.opened v old
    · intro v h m raised inChain before
      rcases List.mem_cons.mp h with rfl | old
      · exact mem_mask.mpr ⟨m, raised, inChain, rfl⟩
      · exact inv.masked v old m raised inChain before
  | crash db =>
    exact ⟨inv.stamped, inv.raised, fun v h => inv.born v (List.mem_filter.mp h).1,
      fun v h => inv.opened v (List.mem_filter.mp h).1, fun v h => inv.masked v (List.mem_filter.mp h).1⟩
  | birth parent child unborn =>
    have same : ∀ v ∈ s.views, (s.bear parent child).chain v.db = s.chain v.db := by
      intro v h
      have other : v.db ≠ child := fun eq => inv.born v h (eq ▸ unborn)
      simp [State.bear, other]
    refine ⟨inv.stamped, inv.raised, ?_, inv.opened, ?_⟩
    · intro v h
      rw [same v h]
      exact inv.born v h
    · intro v h m raised inChain before
      rw [same v h] at inChain
      exact inv.masked v h m raised inChain before

/-- Before the first erase and the first read. -/
def Fresh (s : State) : Prop := s.marks = [] ∧ s.acked = [] ∧ s.views = []

theorem fresh_inv {s : State} (fresh : Fresh s) : Inv s := by
  obtain ⟨marks, acked, views⟩ := fresh
  constructor <;> simp [marks, acked, views]

theorem reach_inv {s t : State} (inv : Inv s) (run : Reach s t) : Inv t := by
  induction run with
  | refl => exact inv
  | step _ next ih => exact step_inv ih next

theorem acknowledgement_persists {s t : State} {e : Nat × Nat} (run : Reach s t) (acked : e ∈ s.acked) :
    e ∈ t.acked := by
  induction run with
  | refl => exact acked
  | step _ next ih =>
    cases next with
    | acknowledge => exact List.mem_cons_of_mem _ ih
    | tick => exact ih
    | mark => exact ih
    | open_ => exact ih
    | crash => exact ih
    | birth => exact ih

/-- **Once acknowledged, an erase is hidden from every view opened later**, after any retries, crashes, replacements,
recoveries and births, in every database whose chain holds the issuer. -/
theorem acknowledged_erase_hides_from_every_later_view {start s t : State} {issuer subject db : Nat}
    (fresh : Fresh start) (before : Reach start s) (acked : (issuer, subject) ∈ s.acked) (after : Reach s t)
    (inFamily : issuer ∈ t.chain db) : subject ∈ t.mask db := by
  have inv := reach_inv (reach_inv (fresh_inv fresh) before) after
  obtain ⟨m, raised, sameDb, sameSubject⟩ := inv.raised _ (acknowledgement_persists after acked)
  exact mem_mask.mpr ⟨m, raised, by rw [sameDb]; exact inFamily, sameSubject⟩

/-- A view that misses a mark of its chain was opened before the mark. -/
theorem a_missed_mark_came_later {start s : State} (fresh : Fresh start) (run : Reach start s) {v : View} {m : Mark}
    (open_ : v ∈ s.views) (raised : m ∈ s.marks) (inFamily : m.db ∈ s.chain v.db) (missed : m.subject ∉ v.mask) :
    v.openedAt < m.at_ :=
  Int.lt_of_not_ge fun late => missed ((reach_inv (fresh_inv fresh) run).masked v open_ m raised inFamily late)

/-- **An answer that misses an acknowledged erase leaves before the erase's in-flight cutoff.** The acknowledgement took a
keeper round after the mark and found it before the cutoff less the delivery margin. -/
theorem missed_erase_is_released_before_its_cutoff {start s : State} (fresh : Fresh start) (run : Reach start s)
    {v : View} {m : Mark} (open_ : v ∈ s.views) (raised : m ∈ s.marks) (inFamily : m.db ∈ s.chain v.db)
    (missed : m.subject ∉ v.mask) {entry : Inflight.Entry} {margin window : Nat} {upper roundStart releasedAt : Int}
    (checked : Inflight.acknowledgeable entry margin (some upper)) (sequenced : m.at_ ≤ roundStart)
    (witnessed : roundStart ≤ upper) (delivered : releasedAt ≤ v.openedAt + (window : Int)) (fits : window ≤ margin) :
    releasedAt < entry.cutoff :=
  Inflight.acknowledged_erase_releases_every_missed_answer_before_its_cutoff checked sequenced witnessed
    (a_missed_mark_came_later fresh run open_ raised inFamily missed) delivered fits

/-- **A mask remembered across a crash serves the erase again.** The mark is raised at 1, and a replacement opens at 2
under the empty mask its predecessor held. -/
theorem a_remembered_mask_breaks_the_law :
    ¬ Inv ⟨2, fun _ => [0], [⟨0, 7, 1⟩], [(0, 7)], [⟨0, [], 2⟩]⟩ := by
  intro inv
  have hidden := inv.masked ⟨0, [], 2⟩ (by simp) ⟨0, 7, 1⟩ (by simp) (by simp) (by decide)
  simp at hidden

/-- **A child born without its parent's chain shows the erase.** -/
theorem a_child_without_the_chain_shows_the_erase :
    7 ∉ (⟨1, fun db => [db], [⟨0, 7, 1⟩], [(0, 7)], []⟩ : State).mask 1 := by
  simp [State.mask]

end RTDB.Erase.Lifetime
