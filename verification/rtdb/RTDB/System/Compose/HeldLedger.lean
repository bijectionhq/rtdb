import RTDB.Erase.Lifetime
import RTDB.System.Compose.EraseMark
import RTDB.System.Compose.LineageChain

/-!
# A read opens its masks from marks that it reads afresh

See spec/erasure.allium.

A read asks the mark of every database of its chain and opens the entries that the mark counts. `ErasureReader::refresh`
keeps a ledger that it holds already where `alreadyHolds` says so, and otherwise reads the entries past the held ones.

* `a_refreshed_ledger_holds_every_counted_entry`: either way it holds each entry that the mark counts.
* `a_refreshed_chain_hides_what_a_view_hides`: so the masks of the chain are at least those of `Lifetime.Step.open_`.
* `an_acknowledged_erase_is_in_every_opened_mask`: and an erase that was acknowledged before is among them.
* `a_new_reader_holds_every_counted_entry`: a process that lost everything reads the same, which is `Lifetime.Step.crash`.
* `a_child_reads_every_ledger_of_its_parent`, `a_birth_keeps_every_mask`: a database born of another one reads at least the
  ledgers that its parent reads, and hides at least what its parent hides, which is `Lifetime.Step.birth`.
* `the_later_reading_holds_both`: of two refreshes that overlap the later reading of a ledger stays, and it holds every entry
  that either of their marks counts. So the premise `refreshed` stays true of what a refresh answers from, `settle`.
* `a_dropped_ledger_shows_its_erase`: a refresh that answers from a chain without one of its databases shows an erased subject.
* `a_remembered_mark_leaves_an_entry_out`: with a mark from before the erase, the held ledger is kept without its entry.

Premises, each at its use: `listed` is `LedgerCount.an_admitted_listing_is_whole`; `raised` says that an erase is entered
before its mark is raised (`EraseMark.told_is_read`) and that the register was read after that, which a lease of the mark
does not give; `above` is `DbHead::with_ancestors`, by which a child records its parent and then the parent's ancestors, and
`holds` and `closed` are the contract of `closure` (Verus `lineage_chain`); `held` starts empty, and later entries lie above the held ones (`LedgerCount.opened_in_order`).
-/

namespace RTDB.System.Compose.HeldLedger

open RTDB.Erase
open RTDB.System.Compose.EraseMark

structure Entry where
  position : Nat
  subject : Nat

/-- Lean form of `already_holds` (`masking_mark/decision.rs`): the ledger held through `newest` needs no read. -/
def alreadyHolds (newest mark retired : Option Nat) : Bool := mayPass newest mark && mayPass newest retired

/-- `held` has every entry of the ledger through `newest`. -/
def Holds (ledger held : List Entry) (newest : Option Nat) : Prop :=
  ∀ e ∈ ledger, reachesTo newest e.position = true → e ∈ held

theorem nothing_is_held_through_nothing (ledger : List Entry) : Holds ledger [] none := by
  intro e _ reached
  simp [reachesTo] at reached

/-- An entry that is written later lies above the held ones, so what is held stays whole. -/
theorem a_later_entry_leaves_it_whole {ledger held : List Entry} {newest : Option Nat} {later : Entry}
    (holds : Holds ledger held newest) (above : reachesTo newest later.position = false) :
    Holds (later :: ledger) held newest := by
  intro e member reached
  rcases List.mem_cons.mp member with rfl | old
  · rw [above] at reached
    cases reached
  · exact holds e old reached

theorem reached_through {newest mark : Option Nat} {position : Nat} (passed : mayPass newest mark = true)
    (counted : reachesTo mark position = true) : reachesTo newest position = true := by
  obtain ⟨m, rfl, below⟩ := reaches_iff.mp counted
  obtain ⟨n, rfl, over⟩ := reaches_iff.mp (show reachesTo newest m = true from passed)
  exact reaches_iff.mpr ⟨n, rfl, Nat.le_trans below over⟩

/-- What the reader holds after a refresh that found `listing`. -/
def refresh (held listing : List Entry) (newest mark retired : Option Nat) : List Entry :=
  if alreadyHolds newest mark retired then held
  else held ++ listing.filter fun e => !reachesTo newest e.position

/-- **A refreshed ledger holds every entry that the mark counts.** -/
theorem a_refreshed_ledger_holds_every_counted_entry {ledger held listing : List Entry}
    {newest mark retired : Option Nat} (holds : Holds ledger held newest)
    (listed : ∀ e ∈ ledger, reachesTo mark e.position = true → e ∈ listing) :
    Holds ledger (refresh held listing newest mark retired) mark := by
  intro e member counted
  unfold refresh
  cases enough : alreadyHolds newest mark retired with
  | true =>
    rw [ite_eq_left rfl]
    have passed : mayPass newest mark = true := by
      unfold alreadyHolds at enough
      exact (Bool.and_eq_true_iff.mp enough).1
    exact holds e member (reached_through passed counted)
  | false =>
    rw [ite_eq_right Bool.false_ne_true]
    cases reached : reachesTo newest e.position with
    | true => exact List.mem_append_left _ (holds e member reached)
    | false =>
      exact List.mem_append_right _ (List.mem_filter.mpr ⟨listed e member counted, by rw [reached]; rfl⟩)

/-- **A crash carries nothing across.** The reader that a new process opens holds no ledger, and still holds each entry that the
mark counts. -/
theorem a_new_reader_holds_every_counted_entry {ledger listing : List Entry} {mark retired : Option Nat}
    (listed : ∀ e ∈ ledger, reachesTo mark e.position = true → e ∈ listing) :
    Holds ledger (refresh [] listing none mark retired) mark :=
  a_refreshed_ledger_holds_every_counted_entry (nothing_is_held_through_nothing ledger) listed

/-- **A child reads every ledger that its parent reads.** The losses are those that the child's walk found. -/
theorem a_child_reads_every_ledger_of_its_parent {parent child : Nat} {chain ofParent ofChild : Nat → Prop}
    {lost : Nat → Nat → Prop} (above : ∀ a, a = parent ∨ ofParent a → ofChild a)
    (holds : ∀ a, ofChild a → RTDB.System.Compose.LineageChain.Knows child chain a)
    (closed : ∀ a b, lost a b →
      (RTDB.System.Compose.LineageChain.Knows child chain a ↔ RTDB.System.Compose.LineageChain.Knows child chain b))
    {issuer : Nat}
    (joined : RTDB.System.Compose.LineageChain.Joined lost (fun a => a = parent ∨ ofParent a) issuer) :
    RTDB.System.Compose.LineageChain.Knows child chain issuer := by
  refine RTDB.System.Compose.LineageChain.chain_reads_all holds closed ?_
  induction joined with
  | start first => exact .start (Or.inr (above _ first))
  | successor _ link ih => exact .successor ih link
  | predecessor _ link ih => exact .predecessor ih link

/-- **What the parent hides at the birth, the child hides.** -/
theorem a_birth_keeps_every_mask {s : Lifetime.State} {parent child subject : Nat} (hidden : subject ∈ s.mask parent) :
    subject ∈ (s.bear parent child).mask child := by
  obtain ⟨m, raised, inChain, same⟩ := Lifetime.mem_mask.mp hidden
  refine Lifetime.mem_mask.mpr ⟨m, raised, ?_, same⟩
  simp [Lifetime.State.bear, inChain]

/-- What a read applies: the subjects of every ledger of its chain. -/
def opened (chain : List Nat) (held : Nat → List Entry) : List Nat :=
  chain.flatMap fun db => (held db).map Entry.subject

/-- **The masks that a read opens are at least those of `Lifetime.Step.open_`.** -/
theorem a_refreshed_chain_hides_what_a_view_hides {s : Lifetime.State} {db : Nat} {ledger held : Nat → List Entry}
    {mark : Nat → Option Nat}
    (raised : ∀ m ∈ s.marks, m.db ∈ s.chain db →
      ∃ e ∈ ledger m.db, e.subject = m.subject ∧ reachesTo (mark m.db) e.position = true)
    (refreshed : ∀ issuer ∈ s.chain db, Holds (ledger issuer) (held issuer) (mark issuer)) {subject : Nat}
    (hidden : subject ∈ s.mask db) : subject ∈ opened (s.chain db) held := by
  obtain ⟨m, stands, inChain, same⟩ := Lifetime.mem_mask.mp hidden
  obtain ⟨e, entered, names, counted⟩ := raised m stands inChain
  exact List.mem_flatMap.mpr ⟨m.db, inChain,
    List.mem_map.mpr ⟨e, refreshed m.db inChain e entered counted, names.trans same⟩⟩

/-- **An erase that was acknowledged is in every mask opened later.** -/
theorem an_acknowledged_erase_is_in_every_opened_mask {start s t : Lifetime.State} {issuer subject db : Nat}
    {ledger held : Nat → List Entry} {mark : Nat → Option Nat} (fresh : Lifetime.Fresh start)
    (before : Lifetime.Reach start s) (acked : (issuer, subject) ∈ s.acked) (after : Lifetime.Reach s t)
    (inFamily : issuer ∈ t.chain db)
    (raised : ∀ m ∈ t.marks, m.db ∈ t.chain db →
      ∃ e ∈ ledger m.db, e.subject = m.subject ∧ reachesTo (mark m.db) e.position = true)
    (refreshed : ∀ issuer ∈ t.chain db, Holds (ledger issuer) (held issuer) (mark issuer)) :
    subject ∈ opened (t.chain db) held :=
  a_refreshed_chain_hides_what_a_view_hides raised refreshed
    (Lifetime.acknowledged_erase_hides_from_every_later_view fresh before acked after inFamily)

/-- Lean form of `later` (`masking_mark/decision.rs`): the ledger read through `newest` takes the place of the one held
through `held`. -/
def later (newest retired held heldRetired : Option Nat) : Bool :=
  !mayPass held newest || (mayPass newest held && !mayPass heldRetired retired)

theorem passes_or_passes (a b : Option Nat) : mayPass a b = true ∨ mayPass b a = true := by
  cases a with
  | none => exact Or.inr rfl
  | some a =>
    cases b with
    | none => exact Or.inl rfl
    | some b =>
      rcases Nat.le_total b a with below | below
      · exact Or.inl (decide_eq_true below)
      · exact Or.inr (decide_eq_true below)

theorem a_later_one_reaches_as_far {newest retired held heldRetired : Option Nat}
    (won : later newest retired held heldRetired = true) : mayPass newest held = true := by
  rcases passes_or_passes held newest with passed | passed
  · unfold later at won
    rw [passed] at won
    simp only [Bool.not_true, Bool.false_or] at won
    exact (Bool.and_eq_true_iff.mp won).1
  · exact passed

theorem one_that_is_not_later_is_reached {newest retired held heldRetired : Option Nat}
    (lost : later newest retired held heldRetired = false) : mayPass held newest = true := by
  cases passed : mayPass held newest with
  | true => rfl
  | false =>
    unfold later at lost
    rw [passed] at lost
    simp at lost

/-- What `LedgerCache::settle` keeps of one ledger that two refreshes read. -/
def settle (mine held : List Entry) (newest retired heldNewest heldRetired : Option Nat) : List Entry :=
  if later newest retired heldNewest heldRetired then mine else held

theorem reaching_further_holds_more {ledger own : List Entry} {newest mark : Option Nat} (holds : Holds ledger own newest)
    (passed : mayPass newest mark = true) : Holds ledger own mark :=
  fun e member counted => holds e member (reached_through passed counted)

/-- **Of two readings of one ledger the later one holds what either mark counts.** -/
theorem the_later_reading_holds_both {ledger mine held : List Entry} {newest retired heldNewest heldRetired : Option Nat}
    (own : Holds ledger mine newest) (other : Holds ledger held heldNewest) :
    Holds ledger (settle mine held newest retired heldNewest heldRetired) newest ∧
      Holds ledger (settle mine held newest retired heldNewest heldRetired) heldNewest := by
  unfold settle
  cases won : later newest retired heldNewest heldRetired with
  | true =>
    rw [ite_eq_left rfl]
    exact ⟨own, reaching_further_holds_more own (a_later_one_reaches_as_far won)⟩
  | false =>
    rw [ite_eq_right Bool.false_ne_true]
    exact ⟨reaching_further_holds_more other (one_that_is_not_later_is_reached won), other⟩

/-- **A ledger that another refresh dropped is missed.** Database 1 is born of a line with database 2, whose erase names
subject 7. An answer from the ledger of database 1 alone shows it. -/
theorem a_dropped_ledger_shows_its_erase :
    7 ∈ opened [1, 2] (fun db => if db = 2 then [⟨5, 7⟩] else []) ∧
      7 ∉ opened [1] (fun db => if db = 2 then [⟨5, 7⟩] else []) := by
  decide

/-- **A remembered mark leaves an entry out.** The erase at 5 was entered and its mark raised over it. A reader that takes
the mark from before, at 3, keeps the ledger that it holds through 3. -/
theorem a_remembered_mark_leaves_an_entry_out :
    alreadyHolds (some 3) (some 3) none = true ∧ alreadyHolds (some 3) (some 5) none = false := by
  decide

end RTDB.System.Compose.HeldLedger
