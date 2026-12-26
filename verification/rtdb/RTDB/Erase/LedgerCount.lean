import Std

/-!
# A ledger that lost an entry is not read as a short one

A reader takes the entries of an ancestor's erase ledger through its masking mark. The mark counts the entries that the
ledger ever had through it, and the retirement head counts the ones that it retired. So a reader knows how many entries it
has to list, and it opens none to find that one is missing (`erase-ledger/src/masking_mark/decision.rs`, `counted`).

`live` are the marked entries above the retirement frontier and `dead` the retired ones, newest first. A step is one write of
the mark register or of the retirement head. The next mark counts one more, because the entry carries the next number
(`advance_masking_mark`), and a retirement passes only the entry whose number follows the last retired one (`eligible`). A
member's resolution of a family erase is an entry like any other.

`subset` in the theorems says that a listing holds only marked entries: the reader cuts it at the mark and at the frontier,
and an entry is written only for an erase that its writer folded. The position orders the entries and names each once, so a
listing has no duplicate.

* `a_whole_ledger_is_read`: retired entries make no reader refuse.
* `an_admitted_listing_is_whole`: a reader that does not refuse has every marked entry that was not retired.
* `opened_in_order`: entries whose numbers follow one another are as many as the last number says, so a reader that opens
  each one needs no mark for the same answer.
* `the_newest_entry_alone_hides_a_missing_one`: the older rule asked only for the entry at the mark.
* `a_retirement_over_a_gap_hides_it`: a retirement that took the number of the entry it retires would close the gap.

A deletion asks more than a reader: an erase that the ledger does not name has finished, so what its job claimed can go. The
sweep of a disposal deletes entries under a mark that stays, so there a missing entry is no loss (`ErasureStorage`,
`active_erases` and `ledger_sweep_begun`).

* `a_finished_erase_is_owed_to_nobody`: a marked entry that is missing counts as finished only if nobody reads the ledger,
  whatever was lost.
* `a_disposal_is_not_held`: unless something outside the model lost an entry, a missing one always counts as finished, also
  after a sweep that stopped halfway (`the_sweep_lasts`).
* `one_flag_is_not_a_sweep`: the closed register alone, the admission alone and no check at all each free the files of an
  erase that a relative still needs.
-/

namespace RTDB.Erase.LedgerCount

/-- Lean form of `numbers`. -/
def accounts (entries gone listed : Nat) : Bool := decide (gone + listed = entries)

structure Ledger where
  live : List Nat
  dead : List Nat
  /-- What the masking mark counts. -/
  entries : Nat
  /-- What the retirement head counts. -/
  gone : Nat

inductive Step : Ledger → Ledger → Prop where
  | mark {l : Ledger} (at_ : Nat) : Step l { l with live := at_ :: l.live, entries := l.entries + 1 }
  | retire {l : Ledger} (rest : List Nat) (oldest : Nat) (last : l.live = rest ++ [oldest]) :
      Step l { l with live := rest, dead := oldest :: l.dead, gone := l.gone + 1 }

inductive Run : Ledger → Prop where
  | opened : Run ⟨[], [], 0, 0⟩
  | step {l l' : Ledger} (run : Run l) (step : Step l l') : Run l'

theorem counted {l : Ledger} (run : Run l) : l.gone = l.dead.length ∧ l.gone + l.live.length = l.entries := by
  induction run with
  | opened => exact ⟨rfl, rfl⟩
  | step _ step ih =>
    obtain ⟨gone, all⟩ := ih
    cases step with
    | mark at_ =>
      refine ⟨gone, ?_⟩
      simp only [List.length_cons]
      omega
    | retire rest oldest last =>
      rw [last] at all
      simp only [List.length_append, List.length_cons, List.length_nil] at all
      refine ⟨?_, ?_⟩
      · simp only [List.length_cons]
        omega
      · show _ + 1 + rest.length = _
        dsimp only
        omega

/-- **The whole ledger is read**, whatever was retired from it. -/
theorem a_whole_ledger_is_read {l : Ledger} (run : Run l) : accounts l.entries l.gone l.live.length = true :=
  decide_eq_true (counted run).2

/-- A list without duplicates inside another one is shorter when it lacks a member. -/
theorem shorter {listed all : List Nat} (once : listed.Nodup) (subset : ∀ p, p ∈ listed → p ∈ all) {missing : Nat}
    (inside : missing ∈ all) (lacks : missing ∉ listed) : listed.length < all.length := by
  induction listed generalizing all with
  | nil => exact List.length_pos_of_mem inside
  | cons first rest ih =>
    obtain ⟨apart, once⟩ := List.nodup_cons.mp once
    have here : first ∈ all := subset first (List.mem_cons_self ..)
    have other : missing ≠ first := fun same => lacks (same ▸ List.mem_cons_self ..)
    have less : rest.length < (all.erase first).length := by
      refine ih once (fun p member => ?_) ((List.mem_erase_of_ne other).mpr inside)
        (fun member => lacks (List.mem_cons_of_mem _ member))
      have differs : p ≠ first := fun same => apart (same ▸ member)
      exact (List.mem_erase_of_ne differs).mpr (subset p (List.mem_cons_of_mem _ member))
    have erased : (all.erase first).length = all.length - 1 := List.length_erase_of_mem here
    have some_ : 0 < all.length := List.length_pos_of_mem here
    simp only [List.length_cons]
    omega

/-- **A listing that is admitted lacks no marked entry.** So the rows of each erase through the mark stay hidden. -/
theorem an_admitted_listing_is_whole {l : Ledger} (run : Run l) {listed : List Nat} (once : listed.Nodup)
    (subset : ∀ p, p ∈ listed → p ∈ l.live) (admitted : accounts l.entries l.gone listed.length = true) :
    ∀ p, p ∈ l.live → p ∈ listed := by
  intro p inside
  apply Classical.byContradiction
  intro lacks
  have less := shorter once subset inside lacks
  have same : l.gone + listed.length = l.entries := of_decide_eq_true admitted
  have all := (counted run).2
  omega

/-- The number of the last entry when each one follows the entry before, from the last retired one. -/
def follow : Nat → List Nat → Option Nat
  | last, [] => some last
  | last, number :: rest => if number = last + 1 then follow number rest else none

/-- **Entries that are opened in order need no count.** Their last number is the count (`chain_erasures`, `LostMark`). -/
theorem opened_in_order {gone last : Nat} {numbers : List Nat} (followed : follow gone numbers = some last) :
    accounts last gone numbers.length = true := by
  induction numbers generalizing gone with
  | nil =>
    simp only [follow, Option.some.injEq] at followed
    exact decide_eq_true (by simp only [List.length_nil]; omega)
  | cons number rest ih =>
    unfold follow at followed
    split at followed
    · next next_ =>
      have tail : number + rest.length = last := of_decide_eq_true (ih followed)
      exact decide_eq_true (by simp only [List.length_cons]; omega)
    · cases followed

/-! ## A ledger that a disposal sweeps -/

structure Store where
  ledger : Ledger
  /-- The entries that a listing finds. -/
  stored : List Nat
  /-- The disposal of the database is recorded. -/
  admitted : Bool
  /-- The lineage register lets no new reader in. -/
  closed : Bool
  /-- The children, open edges and edits in the lineage register. -/
  readers : Nat

/-- The sweep of the ledger may have begun. -/
def swept (s : Store) : Bool := s.admitted && (s.closed && decide (s.readers = 0))

theorem swept_iff {s : Store} : swept s = true ↔ s.admitted = true ∧ s.closed = true ∧ s.readers = 0 := by
  simp only [swept, Bool.and_eq_true, decide_eq_true_eq]

/-- Before the id is spent, a reader prevents a sweep even after admission and closure. -/
theorem readers_block_sweep {s : Store} (live : s.readers ≠ 0) : swept s = false := by
  simp [swept, live]

/-- What RTDB itself does. A lost entry is no step. A writer lists the ledger before it adds or retires an entry. -/
inductive Act : Store → Store → Prop where
  | write {s : Store} {l : Ledger} (step : Step s.ledger l) (whole : s.stored = s.ledger.live) :
      Act s { s with ledger := l, stored := l.live }
  | join {s : Store} (opened : s.closed = false) : Act s { s with readers := s.readers + 1 }
  | leave {s : Store} : Act s { s with readers := s.readers - 1 }
  | admit {s : Store} : Act s { s with admitted := true }
  | close {s : Store} : Act s { s with closed := true }
  | sweep {s : Store} (entry : Nat) (begun : swept s = true) : Act s { s with stored := s.stored.erase entry }

inductive Kept : Store → Prop where
  | opened : Kept ⟨⟨[], [], 0, 0⟩, [], false, false, 0⟩
  | step {s s' : Store} (run : Kept s) (act : Act s s') : Kept s'

/-- **A sweep that stopped is found again**: nothing takes back what allowed it. -/
theorem the_sweep_lasts {s s' : Store} (act : Act s s') (begun : swept s = true) : swept s' = true := by
  obtain ⟨admitted, closed, free⟩ := swept_iff.mp begun
  cases act with
  | write _ _ => exact swept_iff.mpr ⟨admitted, closed, free⟩
  | join opened => rw [closed] at opened; cases opened
  | leave =>
    refine swept_iff.mpr ⟨admitted, closed, ?_⟩
    show s.readers - 1 = 0
    omega
  | admit => exact swept_iff.mpr ⟨rfl, closed, free⟩
  | close => exact swept_iff.mpr ⟨admitted, rfl, free⟩
  | sweep _ _ => exact swept_iff.mpr ⟨admitted, closed, free⟩

theorem whole_or_swept {s : Store} (run : Kept s) : Run s.ledger ∧ (swept s = true ∨ s.stored = s.ledger.live) := by
  induction run with
  | opened => exact ⟨.opened, .inr rfl⟩
  | step _ act ih =>
    obtain ⟨ran, kept⟩ := ih
    have lasts := the_sweep_lasts act
    cases act with
    | write step _ => exact ⟨.step ran step, .inr rfl⟩
    | join _ => exact ⟨ran, kept.elim (fun begun => .inl (lasts begun)) (fun whole => .inr whole)⟩
    | leave => exact ⟨ran, kept.elim (fun begun => .inl (lasts begun)) (fun whole => .inr whole)⟩
    | admit => exact ⟨ran, kept.elim (fun begun => .inl (lasts begun)) (fun whole => .inr whole)⟩
    | close => exact ⟨ran, kept.elim (fun begun => .inl (lasts begun)) (fun whole => .inr whole)⟩
    | sweep _ begun => exact ⟨ran, .inl (lasts begun)⟩

/-- Whether a deletion takes the erase at `p` as finished, where `rule` says that the sweep may have begun. -/
def finishedBy (rule : Store → Bool) (s : Store) (p : Nat) : Bool :=
  decide (p ∉ s.stored) && (rule s || accounts s.ledger.entries s.ledger.gone s.stored.length)

/-- **No erase that somebody still needs is taken as finished**, whichever entries were lost. -/
theorem a_finished_erase_is_owed_to_nobody {s : Store} (ran : Run s.ledger) (once : s.stored.Nodup)
    (subset : ∀ p, p ∈ s.stored → p ∈ s.ledger.live) {p : Nat} (marked : p ∈ s.ledger.live)
    (finished : finishedBy swept s p = true) : s.readers = 0 := by
  unfold finishedBy at finished
  rw [Bool.and_eq_true, Bool.or_eq_true] at finished
  obtain ⟨absent, begun | admitted⟩ := finished
  · exact (swept_iff.mp begun).2.2
  · exact absurd (an_admitted_listing_is_whole ran once subset admitted p marked) (of_decide_eq_true absent)

/-- **A disposal, a resumed one too, is never held**, and neither is a live ledger that lost nothing. -/
theorem a_disposal_is_not_held {s : Store} (run : Kept s) {p : Nat} (absent : p ∉ s.stored) :
    finishedBy swept s p = true := by
  obtain ⟨ran, begun | whole⟩ := whole_or_swept run
  · simp [finishedBy, absent, begun]
  · have all := a_whole_ledger_is_read ran
    rw [← whole] at all
    simp [finishedBy, absent, all]

/-! ## One history for each guard -/

/-- The erases at three, five and seven are marked. -/
def three : Ledger := ⟨[7, 5, 3], [], 3, 0⟩

theorem three_runs : Run three :=
  .step (.step (.step .opened (.mark 3)) (.mark 5)) (.mark 7)

/-- **The older rule.** The entry at five is gone and the one at the mark is listed, so a reader took the ledger as whole and
the rows of the erase at five came back. The count refuses it. -/
theorem the_newest_entry_alone_hides_a_missing_one :
    Run three ∧ 5 ∈ three.live ∧ 7 ∈ [7, 3] ∧ 5 ∉ [7, 3] ∧ accounts three.entries three.gone [7, 3].length = false :=
  ⟨three_runs, by decide, by decide, by decide, by decide⟩

/-- The entry at three is gone and the one at five, whose number is two, is retired. A head that took over that number would
make the listing of seven whole again. The head counts what it retired, so the ledger stays refused. -/
theorem a_retirement_over_a_gap_hides_it :
    accounts three.entries 2 [7].length = true ∧ accounts three.entries 1 [7].length = false ∧ follow 0 [2, 3] = none :=
  ⟨by decide, by decide, by decide⟩

/-- The entry at five was lost while one relative still reads the ledger. -/
def beside (admitted closed : Bool) : Store := ⟨three, [7, 3], admitted, closed, 1⟩

/-- **Each flag alone.** `close_to_readers` closes the register while relatives read, and a declared loss is admitted while
forks live. With one of them as the rule, or with no check, the erase at five counts as finished and its files go. -/
theorem one_flag_is_not_a_sweep :
    5 ∈ three.live ∧ finishedBy (fun s => s.closed) (beside false true) 5 = true
      ∧ finishedBy (fun s => s.admitted) (beside true false) 5 = true ∧ finishedBy (fun _ => true) (beside false false) 5 = true
      ∧ finishedBy swept (beside false true) 5 = false ∧ finishedBy swept (beside true false) 5 = false
      ∧ finishedBy swept (beside true true) 5 = false :=
  ⟨by decide, by decide, by decide, by decide, by decide, by decide, by decide⟩

#print axioms a_whole_ledger_is_read
#print axioms an_admitted_listing_is_whole
#print axioms opened_in_order
#print axioms the_newest_entry_alone_hides_a_missing_one
#print axioms a_retirement_over_a_gap_hides_it
#print axioms readers_block_sweep
#print axioms the_sweep_lasts
#print axioms a_finished_erase_is_owed_to_nobody
#print axioms a_disposal_is_not_held
#print axioms one_flag_is_not_a_sweep

end RTDB.Erase.LedgerCount
