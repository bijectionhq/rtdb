import RTDB.System.OpenedHead

set_option autoImplicit false

/-!
# One decision for each slot, over a whole execution

Production has no intake number. No frame carries one, and nothing outside a test ever asked whether an intake
coordinate was new. What makes a request apply once is its retry key and the receipt that the decision leaves.
`one_decision_per_slot` is that fact, in the shape of an intake law: once the settled history decided a slot
at a position, each later history decides it there and nowhere else.

The two instants can have any number of writers between them, with crashes, takeovers and restores in place. The
theorem looks only at the log. A record that a restore undid still decides its slot, because the record is
still in the log.

A slot can also stop answering. Once the retry bound of a head reached the horizon of a key, each lookup of that
key is refused as expired (`lapsed_is_refused`). A head that a recovery leaves has at least the bound of each
earlier head of the same log (`recovery_keeps_the_bound`), so the key stays refused
(`lapsed_stays_refused`). A refused key decides nothing, so a compacted receipt is never decided again.

## What a slot is

The slot is the retry key **with** the receipt namespace of the principal and the place where the receipt is
anchored. It is not the key alone. Two native requests of one principal that use one key under two anchors
have two slots, and both can commit. A caller of these theorems who wants "once for each key" has to show
that the anchor is a function of the key. Typed submissions and SQL commits are always at Home. In a cell,
Control binds a native key to its first anchor. A node outside a cell takes no anchor.

A new database is another log. The child of a filtered fork copies no receipt, so a key that its parent
decided is fresh there (`OpenedHead.Control.a_filtered_child_decides_again`).

## The premises

| Premise | Owner | What supplies it |
| --- | --- | --- |
| `Judges` at the later instant | RTDB, transactions | Verus `decided_once` and link area `decided_once` (`judged_of_lookup`) for one lookup. `OpenedHead.decides_after_opening` for a writer that opened a root. That each decision is staged right after its lookup is a reading of `decide_group` and `stage_ordered`. |
| `kept` | Operator | Past a declared loss, only the positions up to its durable point. Without a loss it holds of itself. |
| `Recovered` | As `RecoveredState` says | `recovered_state`. |
| The root's retry floor, for `recovery_keeps_the_bound` and `lapsed_stays_refused` | Recovery lane | It is part of `Recovered`: the opened root holds the fold of the history to its cut, its floor included. Replay refuses a merge record whose floor is above the one that its state folded (`tx/src/replay.rs`), so a root with a floor that is too low is found while the record of the merge is still in the log. The root also keeps the highest floor that its merges reclaimed under, and a root whose head records a lower one opens nowhere (`head_image_with`), so it is found after the record was trimmed as well. |
| `ChainInjective`, `Reachable`, `Built` | As `LogCalls` says | |

Lean was not run on this file.
-/

namespace RTDB.System.OneDecision

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeRun (Built Ledger)
open _root_.Logkeeper.ReplacedWriter (inRun)
open RTDB.Core.DecidedOnce (Reached Covers)
open RTDB.Log.Logkeeper (journal journalCovered journal_head_iff journal_getElem?_some journal_interval)
open CommitStep (Judges Looked Answer Durable)
open OpenedHead (Head raise raise_covers)
open WriterReplacement (Execution)

variable {W R D X A Y : Type} {H : ChainHash D R} {d0 : D}

section
variable (decides : R → Option A) (asked : A → Y)

/-- The settled history of `s` holds a decision of slot `k` at position `p`. -/
def DecidedAt (s : Sys Nat W R X) (k : Y) (p : Nat) : Prop :=
  0 < p ∧ ∃ r a, (journal s).history[p - 1]? = some r ∧ decides r = some a ∧ asked a = k

end

section
variable {decides : R → Option A} {asked : A → Y} {horizon : Y → Option Int}

/-- A settled decision is a durable record. -/
theorem DecidedAt.durable {s : Sys Nat W R X} (inv : Inv s) {k : Y} {p : Nat}
    (decided : DecidedAt decides asked s k p) :
    0 < p ∧ ∃ r a, Durable s p r ∧ decides r = some a ∧ asked a = k := by
  obtain ⟨pos, r, a, there, decision, slot⟩ := decided
  refine ⟨pos, r, a, ⟨?_, ?_⟩, decision, slot⟩
  · obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp there
    refine (journal_head_iff inv p).mp ?_
    show p ≤ (journal s).history.length
    omega
  · have record := journal_getElem?_some there
    rw [Nat.sub_add_cancel pos] at record
    exact record

/-- One history decides a slot at one position. -/
theorem DecidedAt.alone (hash : ChainInjective H) {s : Sys Nat W R X} (reach : Reachable H d0 s)
    (judges : Judges decides asked horizon s) {k : Y} {p q : Nat}
    (first : DecidedAt decides asked s k p) (second : DecidedAt decides asked s k q) : p = q := by
  have inv := reachable_inv hash reach
  obtain ⟨posP, r, a, atP, decisionP, slotP⟩ := first.durable inv
  obtain ⟨posQ, r', b, atQ, decisionQ, slotQ⟩ := second.durable inv
  have same : decides (history s q) = some b := by
    rw [atQ.record]
    exact decisionQ
  exact ((atP.answered hash reach judges posP).alone a decisionP q b posQ atQ.covered same
    (slotQ.trans slotP.symm)).symm

/-- A settled decision stays where it is, unless a declared loss gave its position up. -/
theorem DecidedAt.stays (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {k : Y} {p : Nat} (decided : DecidedAt decides asked s k p)
    (kept : ∀ S L, t.lost S = some L → p ≤ L.through) : DecidedAt decides asked t k p := by
  obtain ⟨pos, r, a, there, decision, slot⟩ := decided
  refine ⟨pos, r, a, ?_, decision, slot⟩
  obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp there
  rcases journal_interval hash reach run with ⟨⟨suffix, whole⟩, _⟩ | ⟨S, loss, lost, cut, ⟨suffix, whole⟩, _⟩
  · rw [← whole, List.getElem?_append_left inside]
    exact there
  · have low := kept S loss lost
    have size : (journal t).history.length = loss.through := cut
    have short : p - 1 < (journal t).history.length := by omega
    rw [← whole, List.getElem?_append_left short] at there
    exact there

/-- **One decision for each slot**, across writers, crashes and restores in place. This stands where a contract
would ask that an intake resolves to one position. -/
theorem one_decision_per_slot (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) (judges : Judges decides asked horizon t) {k : Y} {first last : Nat}
    (initial : DecidedAt decides asked s k first) (kept : ∀ S L, t.lost S = some L → first ≤ L.through) :
    DecidedAt decides asked t k last ↔ first = last := by
  have still := initial.stays hash reach run kept
  constructor
  · intro again
    exact still.alone hash (run.reachable reach) judges again
  · intro same
    rw [← same]
    exact still

/-- The same between two instants of one execution. -/
theorem one_decision_in_run (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X}
    {earlier later m : Nat} (b : Built H d0 t m G) (order : earlier ≤ later) (inside : later ≤ m)
    (judges : Judges decides asked horizon (inRun t G later)) {k : Y} {first last : Nat}
    (initial : DecidedAt decides asked (inRun t G earlier) k first)
    (kept : ∀ S L, (inRun t G later).lost S = some L → first ≤ L.through) :
    DecidedAt decides asked (inRun t G later) k last ↔ first = last :=
  one_decision_per_slot hash (b.reachable (Nat.le_trans order inside)) (b.between order inside) judges
    initial kept

/-! ## A key whose bound was reached -/

/-- A head whose bound covers one that reached the horizon of `k` refuses `k` as expired. -/
theorem lapsed_is_refused {f : Nat → R} {n : Nat} {k : Y} {present : Nat → Prop} {held floor : Option Int}
    {answer : Answer} (lapsed : Reached (horizon k) held) (covers : Covers floor held)
    (looked : Looked decides asked horizon f n k present floor answer) : answer = .expired := by
  have still : Reached (horizon k) floor := lapsed.mono covers
  cases looked with
  | expired _ => rfl
  | row _ _ live _ _ _ _ _ => exact absurd still live
  | fresh live _ => exact absurd still live

variable {witnessed : R → Option Int} {drops : R → Nat → Prop}

/-- Folding records never lowers the bound. -/
theorem fold_covers : ∀ (later : List R) (h : Head),
    Covers (later.foldl (OpenedHead.take decides witnessed drops) h).floor h.floor
  | [], _ => fun x held => ⟨x, held, Int.le_refl x⟩
  | r :: rest, h => by
    intro x held
    obtain ⟨y, one, low⟩ := raise_covers h.floor (witnessed r) x held
    obtain ⟨z, all, high⟩ := fold_covers rest (OpenedHead.take decides witnessed drops h r) y one
    exact ⟨z, all, Int.le_trans low high⟩

/-- The head that a recovery leaves covers the bound of each head that stood on the first `n` records since the
birth of the database. -/
theorem recovery_keeps_the_bound {K : Type} {s : Sys Nat W R X} {origin n : Nat}
    {image : Compose.CrashRecovery.Image Head K} {birth : Head} {disk : Compose.CrashRecovery.Disk R K} {root : K}
    {later : List R}
    (done : RecoveredState.Recovered s origin image (OpenedHead.take decides witnessed drops) birth disk root
      later) (within : n ≤ s.frontier - origin) :
    Covers (later.foldl (OpenedHead.take decides witnessed drops) (image.state root)).floor
      ((RecoveredState.span (history s) origin n).foldl (OpenedHead.take decides witnessed drops) birth).floor := by
  have split := RecoveredState.span_append (history s) n origin (s.frontier - origin - n)
  rw [show n + (s.frontier - origin - n) = s.frontier - origin by omega] at split
  rw [done.state, split, List.foldl_append]
  exact fold_covers _ _

/-- **A lapsed key stays refused.** A head of the log had a bound that reached the horizon of `k`. Each head that a
recovery leaves, and each one that folds more records after it, refuses `k`. -/
theorem lapsed_stays_refused {K : Type} {s : Sys Nat W R X} {origin n : Nat}
    {image : Compose.CrashRecovery.Image Head K} {birth : Head} {disk : Compose.CrashRecovery.Disk R K} {root : K}
    {later more : List R}
    (done : RecoveredState.Recovered s origin image (OpenedHead.take decides witnessed drops) birth disk root
      later) (within : n ≤ s.frontier - origin) {k : Y}
    (lapsed : Reached (horizon k)
      ((RecoveredState.span (history s) origin n).foldl (OpenedHead.take decides witnessed drops) birth).floor)
    {f : Nat → R} {size : Nat} {present : Nat → Prop} {answer : Answer}
    (looked : Looked decides asked horizon f size k present
      (more.foldl (OpenedHead.take decides witnessed drops)
        (later.foldl (OpenedHead.take decides witnessed drops) (image.state root))).floor answer) :
    answer = .expired :=
  lapsed_is_refused (lapsed.mono (recovery_keeps_the_bound done within)) (fold_covers more _) looked

end

#print axioms DecidedAt.durable
#print axioms DecidedAt.alone
#print axioms DecidedAt.stays
#print axioms one_decision_per_slot
#print axioms one_decision_in_run
#print axioms lapsed_is_refused
#print axioms recovery_keeps_the_bound
#print axioms lapsed_stays_refused

end RTDB.System.OneDecision
