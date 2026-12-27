import RTDB.Reclaim.RestorableFloor
import RTDB.System.PublishedPoint

set_option autoImplicit false

/-!
# What a dropped log record leaves behind

A log record is needed by two kinds of reader. A recovery needs its effect, and a root gives that
(`PublishedPoint.published_point`). A receipt, a retry, a certificate and an export need the frame itself,
and a root holds no frame (`a_root_accounts_for_no_frame`). The archive keeps the frames as packs.
`nothing_lost` joins the two: **when the key of an installed segment goes, every record that the segment had
acknowledged stays below a live root, and its frame stays in a pack until the restorable floor and every
retry that it answers have passed.**

| Premise | What supplies it |
| --- | --- |
| `Accounts` | `CollectionRecords::drop_journalled_segment` sends a fresh drop only with a `KeptRecords` that covers the segment, and `KeptRecords::of` is its one maker. Verus proves `accounted` for each of its positions (link area `segment_collection`). A resend reads no second account, so `seen` can lie far before the deletion. |
| `Filed.collect`, field `letGo` | `Archive::evidence_bound` and the deletion of packs below its bound, as `letPackGo` models them. |
| `Filed.collect`, field `whole` | `Archive::evidence_bound` and `Archive::forget_deleted` take only a prefix of the index that `whole_prefix` returns. Verus proves that its packs hold every position from the last mark, or from the pack that starts the log, to the new mark (link area `segment_collection`). That the pack with the birth begins at `start` is the format of the log. |
| `reads` of `Passed` | Commit times never fall along the log, and `Archive::last_time` reads the last one of the pack. |

After the host gave up the whole history, its packs go without these conditions, and nothing is stated.
The key sweep before a barrier (`authorize_pre_barrier_retirement`) cannot name the segment of a key. It takes
`AccountedHistory`, which `whole_through` gives only if packs hold every position through the barrier. That the pack at
a position of the installed chain comes from the installed segment there is read from the source: only a seated writer
files packs, of batches that its quorum sealed, and the index refuses a second pack at one position.

Lean was not run on this file.
-/

namespace RTDB.System.DroppedRecord

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.NativeMoves (Backed)
open _root_.Logkeeper.ReplacedWriter (CallsAt)
open _root_.Logkeeper.Licence (Later Stable)
open Multi.RegisteredDrop (Past Newest)
open RTDB.Serve.RestorableFloor (FloorObservation Pack letPackGo retirePack
  a_retired_pack_is_strictly_below_its_own_committed_floor a_pack_let_go_answers_no_live_retry)
open WriterReplacement (Execution)
open LogCalls (Performed)
open PublishedPoint (Kept Owed)

/-- What decides when a frame is no longer needed. `start` is the first position of the database's own log,
`decided p` the commit time of a decision at `p`, and `witnessed` a lower bound on now that the keepers gave. -/
structure Terms where
  database : Nat
  start : Nat
  retention : Int
  decided : Nat → Option Int
  witnessed : Int → Prop

/-- Collection let a pack go that reaches `p`. -/
def Terms.Passed (c : Terms) (p : Nat) : Prop :=
  ∃ (seen : FloorObservation) (lower last : Option Int) (pack : Pack),
    letPackGo c.database seen c.retention lower last pack = true ∧ pack.database = c.database ∧
      p ≤ pack.last ∧ (∀ t, c.decided p = some t → ∃ l, last = some l ∧ t ≤ l) ∧
      ∀ now, lower = some now → c.witnessed now

/-- No restore reaches a frame that is gone, and no retry of its decision is still answered. -/
theorem Terms.Passed.over {c : Terms} {p : Nat} (passed : c.Passed p) :
    (∃ head : RTDB.Serve.RestorableFloor.Head, head.database = c.database ∧ p < head.floor.position) ∧
      ∀ t horizon, c.decided p = some t → horizon ≤ t + c.retention →
        ∃ now, c.witnessed now ∧ horizon ≤ now := by
  obtain ⟨seen, lower, last, pack, gone, own, low, reads, shown⟩ := passed
  constructor
  · have retired : retirePack c.database seen pack = true := by
      simp only [letPackGo, Bool.and_eq_true] at gone
      exact gone.1
    obtain ⟨head, _, same, below⟩ :=
      a_retired_pack_is_strictly_below_its_own_committed_floor c.database seen pack retired
    exact ⟨head, same.trans own, Nat.lt_of_le_of_lt low below⟩
  · intro t horizon made promised
    obtain ⟨l, rfl, before⟩ := reads t made
    obtain ⟨now, given, past⟩ := a_pack_let_go_answers_no_live_retry c.database seen c.retention l t
      horizon lower pack before promised gone
    exact ⟨now, shown now given, past⟩

/-- The archive's index: the packs by segment, first and last position, and the mark up to which collection
let packs go. -/
structure Index where
  packs : Nat → Nat → Nat → Prop
  retired : Nat

def Index.empty : Index := ⟨fun _ _ _ => False, 0⟩

def Index.Holds (s : Index) (S p : Nat) : Prop := ∃ a b, s.packs S a b ∧ a ≤ p ∧ p ≤ b

/-- `accounted` of `seal_archive/kept.rs`. -/
def Index.Accounted (s : Index) (S p : Nat) : Prop := p ≤ s.retired ∨ s.Holds S p

/-- One change of the index: a stored pack is filed, or collection takes packs out. -/
inductive Filed (c : Terms) (s : Index) : Index → Prop
  | file (S a b : Nat) :
      Filed c s ⟨fun T x y => s.packs T x y ∨ (T = S ∧ x = a ∧ y = b), s.retired⟩
  | collect (out : Nat → Nat → Nat → Prop) (mark : Nat)
      (letGo : ∀ T x y, out T x y → s.packs T x y → ∀ p, x ≤ p → p ≤ y → c.Passed p)
      (whole : ∀ p, c.start ≤ p → s.retired < p → p ≤ mark →
        ∃ T x y, out T x y ∧ s.packs T x y ∧ x ≤ p ∧ p ≤ y) :
      Filed c s ⟨fun T x y => s.packs T x y ∧ ¬ out T x y, mark⟩

/-- The mark passes only what collection let go. Position zero names no record. -/
def Marked (c : Terms) (s : Index) : Prop := ∀ p, c.start ≤ p → 0 < p → p ≤ s.retired → c.Passed p

theorem markedStable (c : Terms) : Stable (Filed c) (Marked c) := by
  intro s t held move
  cases move with
  | file _ _ _ => exact held
  | collect out mark letGo whole =>
    intro p own positive below
    by_cases old : p ≤ s.retired
    · exact held p own positive old
    · obtain ⟨T, x, y, gone, there, low, high⟩ := whole p own (Nat.lt_of_not_le old) below
      exact letGo T x y gone there p low high

/-- The frame at `p` of `S` is in a pack, or nobody needs it. -/
def Answered (c : Terms) (S p : Nat) (s : Index) : Prop := s.Holds S p ∨ c.Passed p

theorem answeredStable (c : Terms) (S p : Nat) : Stable (Filed c) (Answered c S p) := by
  intro s t held move
  rcases held with ⟨a, b, there, low, high⟩ | passed
  · cases move with
    | file _ _ _ => exact Or.inl ⟨a, b, Or.inl there, low, high⟩
    | collect out mark letGo whole =>
      by_cases gone : out S a b
      · exact Or.inr (letGo S a b gone there p low high)
      · exact Or.inl ⟨a, b, ⟨there, gone⟩, low, high⟩
  · exact Or.inr passed

/-- What one reading of the index accounts for stays answered. -/
theorem account_lasts {c : Terms} {s t : Index} (made : Later (Filed c) Index.empty s)
    (later : Later (Filed c) s t) {S p : Nat} (own : c.start ≤ p) (positive : 0 < p)
    (kept : s.Accounted S p) : Answered c S p t := by
  have marked : Marked c s :=
    (markedStable c).later (fun _ _ some_ none_ => absurd some_ (Nat.not_lt_of_le none_)) made
  refine (answeredStable c S p).later ?_ later
  rcases kept with below | held
  · exact Or.inr (marked p own positive below)
  · exact Or.inl held

section
variable {W R D X : Type} {H : ChainHash D R} {d0 : D} {E : Type} [DecidableEq E]
variable {policy : _root_.Logkeeper.QuorumMeet.Policy} {t : Execution W R X}
  {c : CallsAt Nat Nat W R D X} {Produces : LogCalls.Operation → Nat → Prop}
  {past : Nat → Past E} {givenUp : Nat → Prop} {n m S p : Nat}

/-- The index beside the log. -/
structure Filing (terms : Terms) (index : Nat → Index) (givenUp : Nat → Prop) : Prop where
  born : Later (Filed terms) Index.empty (index 0)
  moves : ∀ i j, i ≤ j → ¬ givenUp j → Later (Filed terms) (index i) (index j)

/-- Each deletion of the key of an installed segment read an account of the segment, from its base to its end. -/
def Accounts (t : Execution W R X) (index : Nat → Index) (base : Nat → Nat) (givenUp : Nat → Prop) : Prop :=
  ∀ n S, n < t.length → (t.state n).erased S = false → (t.state (n + 1)).erased S = true → ¬ givenUp n →
    ∃ seen sr, seen ≤ n ∧ (t.state n).sealed S = some sr ∧
      ∀ q, base S ≤ q → q ≤ sr.E → (index seen).Accounted S q

omit [DecidableEq E] in
/-- **Nothing that is still needed goes with a segment.** The key of `S` went at event `n`. For every position
that a quorum had admitted on `S`, at every later instant, a recovery has a live root that reaches it, and its
frame is in a pack or was let go once nobody could ask for it. -/
theorem nothing_lost (performed : Performed policy H d0 t c Produces) (back : Backed H d0 t c)
    (kept : Kept past givenUp) (owed : Owed t c past givenUp)
    {terms : Terms} {index : Nat → Index} {base : Nat → Nat} (filing : Filing terms index givenUp)
    (accounts : Accounts t index base givenUp) (inside : n < t.length)
    (before : (t.state n).erased S = false) (after : (t.state (n + 1)).erased S = true)
    (later : n ≤ m) (held : ¬ givenUp m) (admitted : Committed (t.state n) S p)
    (ours : terms.start ≤ base S) (positive : 0 < base S) (own : base S ≤ p) :
    (∃ top, Newest (past m).shelf.registered top ∧ (past m).shelf.stored top ∧
      (past m).covered top.cut ∧ ¬ (past m).released top.cut ∧ p ≤ top.cut) ∧
      Answered terms S p (index m) := by
  refine ⟨PublishedPoint.published_point performed back kept owed inside before after later held admitted, ?_⟩
  have open_ : ∀ i, i ≤ m → ¬ givenUp i := fun i low given => held (kept.final i m low given)
  obtain ⟨seen, sr, early, closed, account⟩ := accounts n S inside before after (open_ n later)
  have low := PublishedPoint.acknowledged_below performed back (Nat.le_of_lt inside) closed admitted
  have reached : seen ≤ m := Nat.le_trans early later
  have made : Later (Filed terms) Index.empty (index seen) :=
    filing.born.trans (filing.moves 0 seen (Nat.zero_le seen) (open_ seen reached))
  exact account_lasts made (filing.moves seen m reached held) (Nat.le_trans ours own)
    (Nat.lt_of_lt_of_le positive own) (account p own low)

end

/-! ## Controls -/

/-- A root alone does not let a record go: the empty archive accounts for no frame, however far a root reaches. -/
theorem a_root_accounts_for_no_frame (S p : Nat) (positive : 0 < p) : ¬ Index.empty.Accounted S p := by
  intro kept
  rcases kept with below | ⟨_, _, there, _⟩
  · exact Nat.not_lt_of_le below positive
  · exact there

/-- Neither the first nor the last pack answers for a gap between them. -/
theorem a_gap_is_not_accounted :
    ¬ (⟨fun S a b => S = 7 ∧ ((a = 1 ∧ b = 5) ∨ (a = 8 ∧ b = 9)), 0⟩ : Index).Accounted 7 6 := by
  intro kept
  rcases kept with below | ⟨a, b, ⟨_, span⟩, low, high⟩
  · change 6 ≤ 0 at below
    omega
  · rcases span with ⟨_, last⟩ | ⟨first, _⟩ <;> omega

#print axioms account_lasts
#print axioms nothing_lost

end RTDB.System.DroppedRecord
