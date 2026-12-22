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
earlier head that stood on settled records of the same log (`recovery_keeps_the_bound`), so the key stays refused
(`lapsed_stays_refused`, and `lapsed_in_run` between two instants of one execution). A refused key decides nothing, so
a compacted receipt is never decided again.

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
| `Judges` at the later instant | RTDB, transactions | Verus `decided_once` and link area `decided_once` (`judged_of_lookup`) for one lookup. `OpenedHead.decides_after_opening` for a writer that opened a root. That each decision is staged right after its lookup is a type (`receipts/vacant.rs`). The source rule `decision-lookup` binds a decision that moves to a later position. |
| `kept` | Operator | Past a declared loss, only the positions up to its durable point. Without a loss it holds of itself. |
| `Recovered` | As `RecoveredState` says | `recovered_state`. |
| The root's retry floor, for `recovery_keeps_the_bound`, `lapsed_stays_refused` and `lapsed_in_run` | Recovery lane | No premise of its own. It is part of `Recovered`: the opened root holds the fold of the history to its cut, its floor included. That the bytes of the root decode to that fold is what `RecoveredState` asks of every other field too. Production also tests it where a lower floor would let a key be decided twice: a root whose head records a lower floor than its merges reclaimed under opens nowhere (`head_image_with`), and `checked_root_remembers` says what that test is worth by itself. |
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

/-- Folding one record never lowers the bound of a head. -/
theorem take_rises (h : Head) (r : R) :
    Covers (OpenedHead.take decides witnessed drops h r).floor h.floor :=
  raise_covers h.floor (witnessed r)

section
variable {St : Type} {step : St → R → St} {bound : St → Option Int}

/-- Folding more records never lowers a bound that no single record lowers. -/
theorem fold_covers (rises : ∀ h r, Covers (bound (step h r)) (bound h)) : ∀ (later : List R) (h : St),
    Covers (bound (later.foldl step h)) (bound h)
  | [], _ => fun x held => ⟨x, held, Int.le_refl x⟩
  | r :: rest, h => by
    intro x held
    obtain ⟨y, one, low⟩ := rises h r x held
    obtain ⟨z, all, high⟩ := fold_covers rises rest (step h r) y one
    exact ⟨z, all, Int.le_trans low high⟩

/-- The state that a recovery leaves covers the bound of each state that stood on the first `n` records since the
birth of the database. -/
theorem recovery_keeps_the_bound {K : Type} {s : Sys Nat W R X} {origin n : Nat}
    {image : Compose.CrashRecovery.Image St K} {birth : St} {disk : Compose.CrashRecovery.Disk R K} {root : K}
    {later : List R} (done : RecoveredState.Recovered s origin image step birth disk root later)
    (rises : ∀ h r, Covers (bound (step h r)) (bound h)) (within : n ≤ s.frontier - origin) :
    Covers (bound (later.foldl step (image.state root)))
      (bound ((RecoveredState.span (history s) origin n).foldl step birth)) := by
  have split := RecoveredState.span_append (history s) n origin (s.frontier - origin - n)
  rw [show n + (s.frontier - origin - n) = s.frontier - origin by omega] at split
  rw [done.state, split, List.foldl_append]
  exact fold_covers rises _ _

/-- **A lapsed key stays refused.** A state on the log had a bound that reached the horizon of `k`. Each state that a
recovery leaves, and each one that folds more records after it, refuses `k`. -/
theorem lapsed_stays_refused {K : Type} {s : Sys Nat W R X} {origin n : Nat}
    {image : Compose.CrashRecovery.Image St K} {birth : St} {disk : Compose.CrashRecovery.Disk R K} {root : K}
    {later more : List R} (done : RecoveredState.Recovered s origin image step birth disk root later)
    (rises : ∀ h r, Covers (bound (step h r)) (bound h)) (within : n ≤ s.frontier - origin) {k : Y}
    (lapsed : Reached (horizon k) (bound ((RecoveredState.span (history s) origin n).foldl step birth)))
    {f : Nat → R} {size : Nat} {present : Nat → Prop} {answer : Answer}
    (looked : Looked decides asked horizon f size k present
      (bound (more.foldl step (later.foldl step (image.state root)))) answer) :
    answer = .expired :=
  lapsed_is_refused (lapsed.mono (recovery_keeps_the_bound done rises within)) (fold_covers rises more _) looked

/-- Two histories that agree on some positions hold the same records there. -/
theorem span_agree (f g : Nat → R) : ∀ (n start : Nat), (∀ p, start < p → p ≤ start + n → f p = g p) →
    RecoveredState.span f start n = RecoveredState.span g start n
  | 0, _, _ => rfl
  | n + 1, start, same => by
    show f (start + 1) :: RecoveredState.span f (start + 1) n = g (start + 1) :: RecoveredState.span g (start + 1) n
    rw [same (start + 1) (by omega) (by omega),
      span_agree f g n (start + 1) (fun p low high => same p (by omega) (by omega))]

/-- The settled history up to `n` stays as it is, unless a declared loss gave some of it up. -/
theorem settled_stays (hash : ChainInjective H) {s t : Sys Nat W R X} (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {n : Nat} (settled : journalCovered s n)
    (kept : ∀ S L, t.lost S = some L → n ≤ L.through) :
    journalCovered t n ∧ ∀ p, 0 < p → p ≤ n → history t p = history s p := by
  have within : n ≤ (journal s).history.length := (journal_head_iff (reachable_inv hash reach) n).mpr settled
  have stays : n ≤ (journal t).history.length ∧
      ∀ p, 0 < p → p ≤ n → (journal t).history[p - 1]? = (journal s).history[p - 1]? := by
    rcases journal_interval hash reach run with ⟨⟨suffix, whole⟩, _⟩ | ⟨S, loss, lost, cut, ⟨suffix, whole⟩, _⟩
    · refine ⟨?_, fun p pos low => ?_⟩
      · rw [← whole, List.length_append]
        omega
      · rw [← whole]
        exact List.getElem?_append_left (by omega)
    · have size : (journal t).history.length = loss.through := cut
      have room := kept S loss lost
      refine ⟨by omega, fun p pos low => ?_⟩
      rw [← whole]
      exact (List.getElem?_append_left (by omega)).symm
  refine ⟨(journal_head_iff (reachable_inv hash (run.reachable reach)) n).mp stays.1, fun p pos low => ?_⟩
  obtain ⟨r, here⟩ : ∃ r, (journal s).history[p - 1]? = some r := ⟨_, List.getElem?_eq_getElem (by omega)⟩
  have one := journal_getElem?_some here
  have two := journal_getElem?_some ((stays.2 p pos low).trans here)
  rw [Nat.sub_add_cancel pos] at one two
  exact two.trans one.symm

/-- **The same between two instants of one execution.** A state on `n` settled records at `earlier` had a bound that
reached the horizon of `k`. Whatever happened since, a recovery at `later` leaves a state that refuses `k`, and so does
each state after it. No loss is a premise: the head is hot at `later`, and a declared loss ends the log. -/
theorem lapsed_in_run (hash : ChainInjective H) {t : Execution W R X} {G : Nat → Ledger Nat R X}
    {earlier later m : Nat} (b : Built H d0 t m G) (order : earlier ≤ later) (inside : later ≤ m) {K : Type}
    {origin n T : Nat} {image : Compose.CrashRecovery.Image St K} {birth : St}
    {disk : Compose.CrashRecovery.Disk R K} {root : K} {rest more : List R}
    (done : RecoveredState.Recovered (inRun t G later) origin image step birth disk root rest)
    (hot : (inRun t G later).head = .hot T)
    (unused : ∀ g, (inRun t G later).gen T = some g → (inRun t G later).wlen T + 1 = g.base)
    (settled : journalCovered (inRun t G earlier) (origin + n))
    (rises : ∀ h r, Covers (bound (step h r)) (bound h)) {k : Y}
    (lapsed : Reached (horizon k)
      (bound ((RecoveredState.span (history (inRun t G earlier)) origin n).foldl step birth)))
    {f : Nat → R} {size : Nat} {present : Nat → Prop} {answer : Answer}
    (looked : Looked decides asked horizon f size k present
      (bound (more.foldl step (rest.foldl step (image.state root)))) answer) :
    answer = .expired := by
  have inv := reachable_inv hash (b.reachable inside)
  obtain ⟨still, same⟩ := settled_stays hash (b.reachable (Nat.le_trans order inside)) (b.between order inside)
    settled (fun S L lost => by
      have clash := hot.symm.trans (inv.lost_ok S L lost).1
      cases clash)
  have low : origin + n ≤ (inRun t G later).frontier :=
    RecoveredState.covered_below inv hot unused still
  have equal : RecoveredState.span (history (inRun t G later)) origin n =
      RecoveredState.span (history (inRun t G earlier)) origin n :=
    span_agree _ _ n origin fun p above high => same p (by omega) high
  rw [← equal] at lapsed
  exact lapsed_stays_refused done rises (by omega) lapsed looked

end

/-- **What the check at the opening of a root is worth.** `reclaimed` is the highest bound under which a merge of the
image took receipts out. Each receipt is in the image, or was due at that bound. If the bound of the head covers
`reclaimed`, which `head_image_with` checks, the head remembers each decision. So even a head whose bound is lower than
it was reports no reclaimed key as absent. It needs neither `Trims.covers` nor an exact bound. -/
theorem checked_root_remembers {f : Nat → R} {n : Nat} {shows : Nat → Prop} {floor reclaimed : Option Int}
    (taken : ∀ p a, 0 < p → p ≤ n → decides (f p) = some a → shows p ∨ Reached (horizon (asked a)) reclaimed)
    (opens : Covers floor reclaimed) : CommitStep.Remembers decides asked horizon f n shows floor := by
  intro p a pos within there
  rcases taken p a pos within there with shown | due
  · exact .inl shown
  · exact .inr (due.mono opens)

end

#print axioms DecidedAt.durable
#print axioms DecidedAt.alone
#print axioms DecidedAt.stays
#print axioms one_decision_per_slot
#print axioms one_decision_in_run
#print axioms lapsed_is_refused
#print axioms recovery_keeps_the_bound
#print axioms lapsed_stays_refused
#print axioms settled_stays
#print axioms lapsed_in_run
#print axioms checked_root_remembers

end RTDB.System.OneDecision
