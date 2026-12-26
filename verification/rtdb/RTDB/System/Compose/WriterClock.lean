import RTDB.System.Compose.StampedHistory

set_option autoImplicit false

/-!
# RTDB.System.Compose.WriterClock

See spec/transaction.allium.

Every history that a writer leaves is `StampedHistory.Stamped`, and the time of the head it holds is no earlier than the
time of the last batch in that history. Bijection takes both facts for its storage guarantee. Times are microseconds.

`Run history held` is a writer's history beside the time of its head (`TimedCut::predecessor_time`, `none` at version 0):

* `opened`: an empty history. A birth, a fork or the successor of a declared loss starts here with the time of the root
  it inherits, or none.
* `wrote`: one more slot. A batch is granted over a predecessor that `covers` the head's time
  (`GrantedTime::at_head`, `GrantedTime::covers`) and takes the time that `assign` gives (`GrantedTime::assigned`). The
  head then has the batch's time. A slot of another kind leaves the head's time (`Held::replaced`,
  `Held::restored_to_its_end`). An in-place restore is such a slot: the log keeps the batches it undoes.
* `reopened`: recovery and takeover. The head is the image of a prefix, and replay moves it to the time of each batch.

Proved here: `Run.stamped`, `Run.clocked`, `Run.bounds`, `order_time_clocked`, `read_clocked`, and `undone_is_later`, which says that the time of a prefix
does not bound the batches after it. A restored head answers a read with that earlier time (`trailing`), and the
successor of a declared loss starts from it.

The `system_time` area links `assign` to production.
The `batch_clock` area links `covers`, `later`, `readOrder`, `trailing`, `looksUp` and `confirmsTime`.

Read, not proved: that every batch frame is written through `at_head` or `rebound`; that a stored head is read back
with the time it was written with; that replay folds every slot after its image; and that `DbHead::read_order_time` hands
`clock::order_time` the clocks of the head that serves the read.
-/

namespace RTDB.System.Compose.WriterClock

open RTDB.Core
open RTDB.Core.History.Time (assign covers later covers_refl covers_trans covers_antisymm later_covers assign_covered
  assign_strict)
open RTDB.System.Compose.StampedHistory

variable {V : Type}

/-! ## The time of the last batch -/

/-- The time of the newest batch frame of a history, else `before`. -/
def lastTime : Option Int → List (Database.Slot V) → Option Int
  | before, [] => before
  | before, none :: rest => lastTime before rest
  | before, some f :: rest =>
    if f.stored.entry.isBatch then lastTime (some (frameTime f)) rest else lastTime before rest

private theorem lastTime_batch {f : Framed V} (batch : f.stored.entry.isBatch = true) (before : Option Int)
    (rest : List (Database.Slot V)) :
    lastTime before (some f :: rest) = lastTime (some (frameTime f)) rest := ite_eq_left batch

private theorem lastTime_other {f : Framed V} (other : ¬ f.stored.entry.isBatch = true) (before : Option Int)
    (rest : List (Database.Slot V)) : lastTime before (some f :: rest) = lastTime before rest := ite_eq_right other

private theorem stamped_batch {f : Framed V} (batch : f.stored.entry.isBatch = true) (before : Option Int)
    (rest : List (Database.Slot V)) :
    Stamped before (some f :: rest) =
      ((∃ lead request, History.Time.assign lead before request = .ok (frameTime f)) ∧
        Stamped (some (frameTime f)) rest) := ite_eq_left batch

private theorem stamped_other {f : Framed V} (other : ¬ f.stored.entry.isBatch = true) (before : Option Int)
    (rest : List (Database.Slot V)) : Stamped before (some f :: rest) = Stamped before rest := ite_eq_right other

private theorem batchFrames_batch {f : Framed V} (batch : f.stored.entry.isBatch = true)
    (rest : List (Database.Slot V)) : batchFrames (some f :: rest) = f :: batchFrames rest := ite_eq_left batch

private theorem batchFrames_other {f : Framed V} (other : ¬ f.stored.entry.isBatch = true)
    (rest : List (Database.Slot V)) : batchFrames (some f :: rest) = batchFrames rest := ite_eq_right other

/-- `lastTime` is the time of the last batch frame. -/
theorem lastTime_eq : ∀ (h : List (Database.Slot V)) (before : Option Int),
    lastTime before h = ((batchFrames h).getLast?.map frameTime).or before
  | [], _ => rfl
  | none :: rest, before => lastTime_eq rest before
  | some f :: rest, before => by
    by_cases batch : f.stored.entry.isBatch = true
    · rw [lastTime_batch batch, batchFrames_batch batch, lastTime_eq rest, List.getLast?_cons]
      cases (batchFrames rest).getLast? <;> rfl
    · rw [lastTime_other batch, batchFrames_other batch]
      exact lastTime_eq rest before

theorem lastTime_append : ∀ (a b : List (Database.Slot V)) (before : Option Int),
    lastTime before (a ++ b) = lastTime (lastTime before a) b
  | [], _, _ => rfl
  | none :: rest, b, before => lastTime_append rest b before
  | some f :: rest, b, before => by
    rw [List.cons_append]
    by_cases batch : f.stored.entry.isBatch = true
    · rw [lastTime_batch batch, lastTime_batch batch]
      exact lastTime_append rest b (some (frameTime f))
    · rw [lastTime_other batch, lastTime_other batch]
      exact lastTime_append rest b before

private theorem covers_lastTime : ∀ (h : List (Database.Slot V)) (a b : Option Int), covers a b →
    covers (lastTime a h) (lastTime b h)
  | [], _, _, covered => covered
  | none :: rest, a, b, covered => covers_lastTime rest a b covered
  | some f :: rest, a, b, covered => by
    by_cases batch : f.stored.entry.isBatch = true
    · rw [lastTime_batch batch a, lastTime_batch batch b]
      exact covers_refl _
    · rw [lastTime_other batch a, lastTime_other batch b]
      exact covers_lastTime rest a b covered

private theorem stamped_append : ∀ (a b : List (Database.Slot V)) (before : Option Int),
    Stamped before (a ++ b) ↔ Stamped before a ∧ Stamped (lastTime before a) b
  | [], _, _ => ⟨fun after => ⟨True.intro, after⟩, fun both => both.2⟩
  | none :: rest, b, before => stamped_append rest b before
  | some f :: rest, b, before => by
    rw [List.cons_append]
    by_cases batch : f.stored.entry.isBatch = true
    · rw [stamped_batch batch, stamped_batch batch, lastTime_batch batch,
        stamped_append rest b (some (frameTime f)), and_assoc]
    · rw [stamped_other batch, stamped_other batch, lastTime_other batch]
      exact stamped_append rest b before

private theorem stamped_advances : ∀ (h : List (Database.Slot V)) (before : Option Int), Stamped before h →
    covers (lastTime before h) before
  | [], before, _ => covers_refl before
  | none :: rest, before, stamped => stamped_advances rest before stamped
  | some f :: rest, before, stamped => by
    by_cases batch : f.stored.entry.isBatch = true
    · rw [stamped_batch batch] at stamped
      rw [lastTime_batch batch]
      obtain ⟨⟨lead, request, assigned⟩, after⟩ := stamped
      refine covers_trans (stamped_advances rest (some (frameTime f)) after) ?_
      cases before with
      | none => exact True.intro
      | some last => exact Int.le_of_lt (assign_strict assigned)
    · rw [stamped_other batch] at stamped
      rw [lastTime_other batch]
      exact stamped_advances rest before stamped

/-! ## The writer -/

/-- What one slot does to the time that a head holds. -/
def Follows (held : Option Int) : Database.Slot V → Option Int → Prop
  | none, next => next = held
  | some f, next =>
    if f.stored.entry.isBatch then
      (∃ granted lead request, covers granted held ∧ assign lead granted request = .ok (frameTime f)) ∧
        next = some (frameTime f)
    else next = held

theorem follows_batch {f : Framed V} (batch : f.stored.entry.isBatch = true) (held next : Option Int) :
    Follows held (some f) next =
      ((∃ granted lead request, covers granted held ∧ assign lead granted request = .ok (frameTime f)) ∧
        next = some (frameTime f)) := ite_eq_left batch

theorem follows_other {f : Framed V} (other : ¬ f.stored.entry.isBatch = true) (held next : Option Int) :
    Follows held (some f) next = (next = held) := ite_eq_right other

/-- A history that writers leave, one after the other, beside the time of the head that the last one holds. -/
inductive Run : List (Database.Slot V) → Option Int → Prop where
  | opened (inherited : Option Int) : Run [] inherited
  | wrote {h : List (Database.Slot V)} {held : Option Int} {slot : Database.Slot V} {next : Option Int}
      (run : Run h held) (step : Follows held slot next) : Run (h ++ [slot]) next
  | reopened {h : List (Database.Slot V)} {held image : Option Int} {n : Nat}
      (run : Run h held) (kept : Run (h.take n) image) : Run h (lastTime image (h.drop n))

theorem Run.sound {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) :
    Stamped none h ∧ covers held (lastTime none h) := by
  induction run with
  | opened inherited => exact ⟨True.intro, True.intro⟩
  | @wrote h held slot next run step ih =>
    obtain ⟨stamped, covered⟩ := ih
    rw [stamped_append, lastTime_append]
    cases slot with
    | none =>
      have same : next = held := step
      rw [same]
      exact ⟨⟨stamped, True.intro⟩, covered⟩
    | some f =>
      by_cases batch : f.stored.entry.isBatch = true
      · rw [follows_batch batch] at step
        obtain ⟨⟨granted, lead, request, above, assigned⟩, same⟩ := step
        rw [stamped_batch batch, lastTime_batch batch, same]
        exact ⟨⟨stamped, ⟨none, .observed (frameTime f), assign_covered (covers_trans above covered) assigned⟩,
          True.intro⟩, covers_refl _⟩
      · rw [follows_other batch] at step
        rw [stamped_other batch, lastTime_other batch, step]
        exact ⟨⟨stamped, True.intro⟩, covered⟩
  | @reopened h held image n run kept ih imageIh =>
    refine ⟨ih.1, ?_⟩
    have parts := lastTime_append (h.take n) (h.drop n) none
    rw [List.take_append_drop] at parts
    rw [parts]
    exact covers_lastTime (h.drop n) image _ imageIh.2

/-- **Every history a writer leaves is stamped**, also after recovery, takeover, an in-place restore and a declared loss. -/
theorem Run.stamped {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) : Stamped none h := run.sound.1

/-- Every prefix of a writer's history is one too: the head that wrote its last slot. A declared loss keeps such a prefix. -/
theorem Run.survives {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) (n : Nat) :
    ∃ image, Run (h.take n) image := by
  induction run with
  | opened inherited =>
    rw [List.take_nil]
    exact ⟨inherited, Run.opened inherited⟩
  | @wrote h held slot next run step ih =>
    by_cases inside : n ≤ h.length
    · rw [List.take_append_of_le_length inside]
      exact ih
    · have whole : (h ++ [slot]).length ≤ n := by
        rw [List.length_append, List.length_singleton]
        omega
      rw [List.take_of_length_le whole]
      exact ⟨next, Run.wrote run step⟩
  | reopened _ _ ih _ => exact ih

/-- **The time a head holds is no earlier than the last batch of its history.** A clock taken from the head, or any later
one, therefore satisfies Bijection's `HeadClocked` at the step whose history the head has applied. -/
theorem Run.clocked {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) :
    ∀ g, (batchFrames h).getLast? = some g → ∃ clock, held = some clock ∧ frameTime g ≤ clock := by
  intro g found
  have covered := run.sound.2
  rw [lastTime_eq, found] at covered
  cases held with
  | none => exact False.elim covered
  | some clock => exact ⟨clock, rfl, covered⟩

private theorem lastTime_bounds : ∀ (h : List (Database.Slot V)) (before : Option Int), Stamped before h →
    ∀ g ∈ batchFrames h, covers (lastTime before h) (some (frameTime g))
  | [], _, _, g, member => by simp [batchFrames] at member
  | none :: rest, before, stamped, g, member => lastTime_bounds rest before stamped g member
  | some f :: rest, before, stamped, g, member => by
    by_cases batch : f.stored.entry.isBatch = true
    · rw [stamped_batch batch] at stamped
      rw [batchFrames_batch batch] at member
      rw [lastTime_batch batch]
      rcases List.mem_cons.mp member with same | later
      · rw [same]
        exact stamped_advances rest (some (frameTime f)) stamped.2
      · exact lastTime_bounds rest (some (frameTime f)) stamped.2 g later
    · rw [stamped_other batch] at stamped
      rw [batchFrames_other batch] at member
      rw [lastTime_other batch]
      exact lastTime_bounds rest before stamped g member

/-- The time a head holds is no earlier than any batch of its history. -/
theorem Run.bounds {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) :
    ∀ g ∈ batchFrames h, ∃ clock, held = some clock ∧ frameTime g ≤ clock := by
  intro g member
  have covered := covers_trans run.sound.2 (lastTime_bounds h none run.stamped g member)
  cases held with
  | none => exact False.elim covered
  | some clock => exact ⟨clock, rfl, covered⟩

/-- `DbHead::publication_order_time` is no earlier than `clock::predecessor` over the head's time, the folded witness and the
last restore, so it bounds the last batch too. A restore does not lower it. -/
theorem order_time_clocked {h : List (Database.Slot V)} {held : Option Int} (run : Run h held)
    (witness restore : Option Int) :
    ∀ g, (batchFrames h).getLast? = some g →
      ∃ clock, later (later held witness) restore = some clock ∧ frameTime g ≤ clock := by
  intro g found
  have covered := covers_trans (covers_trans (later_covers (later held witness) restore).1
    (later_covers held witness).1) run.sound.2
  rw [lastTime_eq, found] at covered
  cases clock : later (later held witness) restore with
  | none =>
    rw [clock] at covered
    exact False.elim covered
  | some clock' =>
    rw [clock] at covered
    exact ⟨clock', rfl, covered⟩

/-! ## The time a read answers -/

/-- `clock::order_time`, the `ReadCut::order_time` of an answer whose data has the time `recorded`: the latest of that time and
the clocks of the head that answers, which are its own time, its folded witness, its last restore and its census moment. -/
def readOrder (recorded held witness restore moment : Option Int) : Option Int :=
  later (later (later (later held witness) restore) moment) recorded

/-- The order time is no earlier than the data it stands beside, nor than any clock of the head. -/
theorem read_covers (recorded held witness restore moment : Option Int) :
    covers (readOrder recorded held witness restore moment) recorded ∧
      covers (readOrder recorded held witness restore moment) (later (later (later held witness) restore) moment) :=
  ⟨(later_covers _ _).2, (later_covers _ _).1⟩

/-- **A client that judges expiry at the later of an answer's order time and its own clock judges no earlier than the last
batch** of the history the answering head has applied. It holds for every `recorded`, so also at an older cut and after an
in-place restore, and for every `sample`, however slow the client's clock is. -/
theorem read_clocked {h : List (Database.Slot V)} {held : Option Int} (run : Run h held)
    (witness restore moment recorded : Option Int) (sample : Int) :
    ∀ g, (batchFrames h).getLast? = some g →
      ∃ clock, readOrder recorded held witness restore moment = some clock ∧ frameTime g ≤ max clock sample := by
  intro g found
  have covered := covers_trans (covers_trans (covers_trans (covers_trans
    (read_covers recorded held witness restore moment).2
    (later_covers (later (later held witness) restore) moment).1)
    (later_covers (later held witness) restore).1) (later_covers held witness).1) run.sound.2
  rw [lastTime_eq, found] at covered
  cases order : readOrder recorded held witness restore moment with
  | none =>
    rw [order] at covered
    exact False.elim covered
  | some clock =>
    rw [order] at covered
    exact ⟨clock, rfl, Int.le_trans covered (Int.le_max_left clock sample)⟩

/-- `basis_head.rs` `TrailingTime`: what knows the time of a version at or above the newest batch. -/
inductive Answering where
  | restore
  | head
  | index
  deriving DecidableEq, Repr

/-- `trailing_time`. `newest` is the version of the newest batch and `marker` that of the newest restore. -/
def trailing (newest : Nat) (marker : Option Nat) (committedBefore belowRoot : Bool) : Answering :=
  match marker with
  | some marked =>
    if newest ≤ marked ∨ committedBefore = true then .restore else if belowRoot = true then .index else .head
  | none => if belowRoot = true then .index else .head

/-- Without a restore above its newest batch, a head of its own root answers a read with the time it holds. -/
theorem unrestored_answers_the_head (newest : Nat) : trailing newest none false false = .head := rfl

/-- After a restore above its newest batch, a head answers with the time of the restored cut instead. -/
theorem restored_answers_the_cut {newest marker : Nat} (above : newest ≤ marker) (committedBefore belowRoot : Bool) :
    trailing newest (some marker) committedBefore belowRoot = .restore := ite_eq_left (Or.inl above)

/-- **The time of a cut does not bound the batches after it.** With `n` the position a restore goes back to, the recorded
time of a read at the restored head is below the last batch frame of the log. With `n` the surviving cut of a declared
loss, the successor's first head is below the batches that were lost. -/
theorem undone_is_later {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) (n : Nat)
    (batch : lastTime none h ≠ lastTime none (h.take n)) :
    ¬ covers (lastTime none (h.take n)) (lastTime none h) := by
  intro covered
  have whole := run.stamped
  have parts := lastTime_append (h.take n) (h.drop n) none
  rw [List.take_append_drop] at parts
  rw [← List.take_append_drop n h, stamped_append] at whole
  have advanced := stamped_advances (h.drop n) (lastTime none (h.take n)) whole.2
  rw [← parts] at advanced
  exact batch (covers_antisymm advanced covered)

/-- A durable transaction lookup must fit both the time and the position of its snapshot. -/
def looksUp (staged : Bool) (position time : Int) (cap head : Option Int) : Prop :=
  staged = false ∧ 0 ≤ position ∧
    (∀ bound, cap = some bound → time ≤ bound) ∧
    (∀ newest, head = some newest → position ≤ newest)

/-- The row at the requested position has to supply exactly the requested time. -/
def confirmsTime (recorded : Option Int) (requested : Int) : Prop :=
  recorded = some requested

theorem own_batch_lookup (position time : Int) (nonnegative : 0 ≤ position) :
    looksUp false position time (some time) (some position) ∧ confirmsTime (some time) time := by
  simp [looksUp, confirmsTime, nonnegative]

/-- Even a stale copy of the last batch cannot confirm a request through a restored time cap. -/
theorem undone_batch_refused {h : List (Database.Slot V)} {held : Option Int} (run : Run h held) (n : Nat)
    (changed : lastTime none h ≠ lastTime none (h.take n))
    {cap : Int} (surviving : lastTime none (h.take n) = some cap)
    (staged : Bool) (position requested : Int) (head : Option Int) :
    ¬ (looksUp staged position requested (some cap) head ∧ confirmsTime (lastTime none h) requested) := by
  rintro ⟨allowed, recorded⟩
  apply undone_is_later run n changed
  change lastTime none h = some requested at recorded
  rw [surviving, recorded]
  exact allowed.2.2.1 cap rfl

#print axioms own_batch_lookup
#print axioms undone_batch_refused
#print axioms Run.stamped
#print axioms Run.survives
#print axioms Run.clocked
#print axioms Run.bounds
#print axioms order_time_clocked
#print axioms read_covers
#print axioms read_clocked
#print axioms undone_is_later

end RTDB.System.Compose.WriterClock
