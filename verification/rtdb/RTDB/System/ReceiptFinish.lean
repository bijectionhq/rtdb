import RTDB.System.PublishedRestore

set_option autoImplicit false

/-!
# A rewind that is finished from its receipt

The receipt of a rewind is stored once a fence closed the private segment over its record. From then on every writer
finishes the rewind from the receipt and the parked base, and asks no keeper of that segment
(`writer/src/pipeline/restore.rs` `finish_from_receipt`).

`finish_as_record` says that this gives the fold of the record. `finish_brings_nothing_back` says that no reader of the
finished head gets a row that the first writer had erased. `one_finish` says that a restore whose mark is gone, because it
was shown or given up, is never pending again. So a later finisher can neither park nor show it.

## Premises

| Premise | What supplies it |
| --- | --- |
| The receipt holds what the record was made of (`Written`) | `restore_sections` makes the sections of the record and of a finish from the same arguments. A replayed record gives its custody dependency to the receipt. |
| A later reading of a ledger has every entry of an earlier one (`Ledger` is one relation) | An erase ledger only grows, and each entry keeps its position. A ledger that lost an entry is refused by its own reader. |
| The finisher read at least the erases of the receipt (`covers`) | `LedgerMark::covers`, asked before anything is folded or written. The link area `ledger_reach` ties the two. |
| Readers leave out what the ledgers that they read erase | `Erasure::masked`. Not proved here. |
| A write replaces the object that it was judged on | `PublishedRestore.History`. |

Logkeeper's rule for a sealed checkpoint checks the fence and the seal in the receipt again. The erase mark has no
signature of its own. One that is too high only refuses the finish. One that is too low removes this check, and then the
finisher's own reading of the ledgers still decides what is left out.

The digest of the census can differ between two finishers, since a census leaves out erased rows. `Rows` does not have it.

Lean was not run on this file.
-/

namespace RTDB.System.ReceiptFinish

open RTDB.System.PublishedRestore (Object History)

variable {Issuer Row Base Restore Custody Q : Type}

/-- The newest entry that a reading of each ledger found (`LedgerMark`). -/
abbrev Mark (Issuer : Type) := Issuer → Option Nat

/-- `ledger issuer entry row`: that entry erases the row. -/
abbrev Ledger (Issuer Row : Type) := Issuer → Nat → Row → Prop

/-- `LedgerMark::covers`. -/
def covers (now applied : Mark Issuer) : Prop :=
  ∀ issuer newest, applied issuer = some newest → ∃ later, now issuer = some later ∧ newest ≤ later

def erased (ledger : Ledger Issuer Row) (mark : Mark Issuer) (row : Row) : Prop :=
  ∃ issuer newest entry, mark issuer = some newest ∧ entry ≤ newest ∧ ledger issuer entry row

theorem erased_stays {ledger : Ledger Issuer Row} {now applied : Mark Issuer} (reads : covers now applied) {row : Row}
    (gone : erased ledger applied row) : erased ledger now row := by
  obtain ⟨issuer, newest, entry, read, low, erases⟩ := gone
  obtain ⟨later, again, above⟩ := reads issuer newest read
  exact ⟨issuer, later, entry, again, Nat.le_trans low above, erases⟩

theorem covers_trans {a b c : Mark Issuer} (first : covers a b) (second : covers b c) : covers a c := by
  intro issuer newest read
  obtain ⟨middle, there, low⟩ := second issuer newest read
  obtain ⟨last, here, high⟩ := first issuer middle there
  exact ⟨last, here, Nat.le_trans low high⟩

/-- What a rewind is made of. -/
structure Made (Base Restore Custody : Type) where
  base : Base
  restore : Restore
  custody : Option Custody

structure Receipt (Issuer Restore Custody : Type) where
  restore : Restore
  custody : Option Custody
  applied : Mark Issuer

/-- `receipt` was stored for the record made of `made`, by a writer that had read the ledgers up to `read`. -/
structure Written (receipt : Receipt Issuer Restore Custody) (made : Made Base Restore Custody) (read : Mark Issuer) :
    Prop where
  restore : receipt.restore = made.restore
  custody : receipt.custody = made.custody
  applied : receipt.applied = read

/-- `finish_from_receipt`: the rewind over the parked `base`. -/
def finish (receipt : Receipt Issuer Restore Custody) (base : Base) : Made Base Restore Custody :=
  { base := base, restore := receipt.restore, custody := receipt.custody }

/-- The rows that a rewind leaves, before any erase is taken away. -/
abbrev Rows (Base Restore Custody Row : Type) := Made Base Restore Custody → Row → Prop

/-- What a reader who read the ledgers up to `mark` gets. -/
def shown (rows : Rows Base Restore Custody Row) (ledger : Ledger Issuer Row) (made : Made Base Restore Custody)
    (mark : Mark Issuer) (row : Row) : Prop := rows made row ∧ ¬ erased ledger mark row

/-- **A finish from the receipt is the rewind of the record.** -/
theorem finish_as_record {receipt : Receipt Issuer Restore Custody} {made : Made Base Restore Custody} {read : Mark Issuer}
    (written : Written receipt made read) : finish receipt made.base = made := by
  unfold finish
  rw [written.restore, written.custody]

/-- **A finish brings no erased row back.** `reader` is any reading at least as late as the finisher's. -/
theorem finish_brings_nothing_back {rows : Rows Base Restore Custody Row} {ledger : Ledger Issuer Row}
    {receipt : Receipt Issuer Restore Custody} {made : Made Base Restore Custody} {read now reader : Mark Issuer}
    (written : Written receipt made read) (checked : covers now receipt.applied) (later : covers reader now) {row : Row}
    (seen : shown rows ledger (finish receipt made.base) reader row) : shown rows ledger made read row := by
  rw [finish_as_record written] at seen
  rw [written.applied] at checked
  exact ⟨seen.1, fun gone => seen.2 (erased_stays (covers_trans later checked) gone)⟩

/-- **A restore is decided once.** After the write that takes its mark away, no finisher holds its turn again. -/
theorem one_finish {Final : Q → Prop} {obj : Nat → Object Q} (h : History Final obj) {pending ended turn : Nat}
    (order : pending ≤ ended) (held : (obj pending).turn = some turn) (gone : (obj ended).turn ≠ some turn) {later : Nat}
    (after : ended ≤ later) : (obj later).turn ≠ some turn := by
  have never := h.lost order held gone (later - ended)
  have here : ended + (later - ended) = later := by omega
  rw [here] at never
  exact never

/-- Negative control: a finisher that read less than the receipt's writer shows the row that entry 5 erased. -/
example : ∃ (ledger : Ledger Unit Unit) (read now : Mark Unit),
    ¬ covers now read ∧ erased ledger read () ∧ ¬ erased ledger now () := by
  refine ⟨fun _ entry _ => entry = 5, fun _ => some 5, fun _ => some 4, ?_, ⟨(), 5, 5, rfl, Nat.le_refl 5, rfl⟩, ?_⟩
  · intro reads
    obtain ⟨later, read, above⟩ := reads () 5 rfl
    cases read
    exact absurd above (by decide)
  · intro gone
    obtain ⟨_, newest, entry, read, low, five⟩ := gone
    cases read
    have five : entry = 5 := five
    omega

#print axioms finish_as_record
#print axioms finish_brings_nothing_back
#print axioms one_finish

end RTDB.System.ReceiptFinish
