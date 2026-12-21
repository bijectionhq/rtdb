import RTDB.Core.Resolve
import RTDB.Core.ChangePosting
import RTDB.Transaction.StagedPresent

set_option autoImplicit false

namespace RTDB.Transaction.GuardCorrespondence

open RTDB.Core RTDB.Core.Resolve RTDB.Core.ChangePosting
open RTDB.Transaction.StagedPresent

/-- A fixed resolved predicate at one predecessor.
The stage test covers the entire remaining valid tail.
Materialized rows may include unchanged images from a changed key.
Every other current image must have a posting after the original read.
For a full seek, mark every key changed and retain the original base evidence.
This specialization uses public non-expiring rows and a stage at or after since.

The range lowering is conservative.
Each relevant retained image has
an actual touching operation in its own slot.
Completeness of the image stream including removals, stable scope,
definition, mask, restore and wholesale checks belong to the producer.
Neither a prefetch nor an empty terminal answer supplies those facts. -/
theorem prepared_window {S V Row Key : Type}
    (port : ProgramPort S V) (machine : Machine S (Batch V))
    (projection : Guard.TouchProjection) (h : List (Option (Entry V))) (floor : Pos)
    (r c : Time) (key : RetryKey) (selection arm : List Guard) (program : ProposedOp V)
    (pos : Pos) (batch : { b : Batch V // b.ops ≠ [] ∨ b.key.isSome = true })
    (digest : Digest) (observed : ReadBack)
    (prepared : prepareSubmissionWithEraseRanges port machine projection h floor c (some key)
      (.guardedWrite (selection ++ arm) program) = .ok (.writes pos batch))
    (g : Guard) (member : g ∈ selection ∨ g ∈ arm)
    (valid : Row → Span) (matchesRow stage current : Row → Prop)
    (rowKey : Row → Key) (changed : Key → Prop)
    (ordered : r ≤ c)
    (empty : ∀ x, stage x → matchesRow x → r < (valid x).hi → False)
    (stable : ∀ x, ¬ changed (rowKey x) → (current x ↔ stage x))
    {full kept : List (Pos × Row)} (summary : Summary g.since full kept)
    (origin : ∀ x, current x → changed (rowKey x) → stage x ∨
      ∃ i, (i, x) ∈ full ∧ g.since < i ∧ i ≤ h.length)
    (lowered : ∀ i x, (i, x) ∈ kept → g.since < i → i ≤ h.length → matchesRow x →
      (∃ t, r ≤ t ∧ t ≤ c ∧ (valid x).mem t) →
      ∃ b : Batch V, h[i - 1]? = some (some (.batch b)) ∧
        ∃ op ∈ b.ops, Guard.opTouches projection g op = true) :
    pos = h.length + 1 ∧ batch.val = ⟨c, batch.val.ops, some key, none⟩ ∧
    floor ≤ g.since ∧ g.since < pos ∧
    ¬ seen g.since (pos - 1) (fun x => matchesRow x ∧ ∃ t, r ≤ t ∧ t ≤ c ∧ (valid x).mem t) full ∧
    ¬ (∃ x, current x ∧ matchesRow x ∧ (valid x).mem c) ∧
    ¬ (∃ x, current x ∧ matchesRow x ∧ Moved (valid x) r c) ∧
    (((Pipeline.mk h []).stage ⟨h.length, digest, batch.val⟩).bind (fun p => p.publish observed) =
      some ⟨h ++ [some (.batch batch.val)], []⟩ ↔ confirms pos digest observed = true) := by
  obtain ⟨next, stamp, admitted, _, publish⟩ :=
    keyed_ordered_effect port machine projection h floor c key (selection ++ arm)
      program pos batch digest observed prepared
  have included := List.mem_append.mpr member
  obtain ⟨bounds, quiet⟩ := (guard_exact _ _ _ _).mp admitted
  obtain ⟨live, past⟩ := bounds g included
  let relevant := fun x => matchesRow x ∧ ∃ t, r ≤ t ∧ t ≤ c ∧ (valid x).mem t
  have clear : ¬ seen g.since h.length relevant full := by
    intro hit
    obtain ⟨i, x, keptAt, later, before, selected⟩ :=
      (summary.seen_iff h.length relevant).mp hit
    obtain ⟨b, slot, op, written, touches⟩ := lowered i x keptAt later before selected.1 selected.2
    have miss := quiet g included _ i slot later (Nat.lt_succ_of_le before)
    have touch : b.ops.any (Guard.opTouches projection g) = true :=
      List.any_eq_true.mpr ⟨op, written, touches⟩
    exact Bool.noConfusion (touch.symm.trans miss)
  let suffix := fun x => current x ∧ changed (rowKey x)
  have impossibleAt (x : Row) (row : suffix x) (selected : matchesRow x)
      (t : Int) (lo : r ≤ t) (hi : t ≤ c) (hit : (valid x).mem t) : False := by
    rcases origin x row.1 row.2 with old | ⟨i, posted, later, before⟩
    · exact empty x old selected (Int.lt_of_le_of_lt lo hit.2)
    · exact clear ⟨i, x, posted, later, before, selected, t, lo, hi, hit⟩
  obtain ⟨presence, movement⟩ :=
    present_suffix valid matchesRow stage current suffix ordered empty
      (key_coverage rowKey changed stage current stable) (fun _ hx => hx.1)
  refine ⟨next, stamp, live, by omega, by simpa [next, relevant] using clear, ?_, ?_, publish⟩
  · intro hit
    obtain ⟨x, row, selected, liveAt⟩ := presence.mp hit
    exact impossibleAt x row selected c ordered (Int.le_refl _) liveAt
  · intro hit
    obtain ⟨x, row, selected, moved⟩ := movement.mp hit
    rcases moved with ⟨held, _⟩ | ⟨_, now⟩
    · exact impossibleAt x row selected r (Int.le_refl _) ordered held
    · exact impossibleAt x row selected c ordered (Int.le_refl _) now

/-- Range admission alone accepts a missing slot.
At that same slot a decoded touching operation precludes preparation.
A producer cannot discharge image coverage by discarding unreadable entries. -/
theorem missing_slot {V : Type} (projection : Guard.TouchProjection) (g : Guard)
    (start : g.since = 0) (b : Batch V) (op : Op V) (written : op ∈ b.ops)
    (hit : Guard.opTouches projection g op = true) :
    Guard.admitWithEraseRanges (V := V) projection [none] 0 [g] = .ok () ∧
    Guard.admitWithEraseRanges projection [some (.batch b)] 0 [g] ≠ .ok () := by
  constructor
  · rw [guard_exact]
    refine ⟨?_, ?_⟩
    · intro other mem
      obtain rfl := List.mem_singleton.mp mem
      simp [start]
    · intro other mem e i slot _ _
      have present := List.mem_of_getElem? slot
      obtain rfl := List.mem_singleton.mp present
      rfl
  · intro ok
    have miss := ((guard_exact _ _ _ _).mp ok).2 g (by simp) (some (.batch b)) 1
      rfl (by simp [start]) (by simp)
    have touch : b.ops.any (Guard.opTouches projection g) = true :=
      List.any_eq_true.mpr ⟨op, written, hit⟩
    exact Bool.noConfusion (touch.symm.trans miss)

open RTDB.Core.Resolve.Retained

/-- Hold the request, terminal intent, result, clock and position fixed.
ReadSet::dependencies includes nonmatching seek rows.
A single later erasure can distinguish two materializations exactly when
the corresponding unit belongs to just one receipt.
The authenticated unit projection and the ability to erase that unit
are external to this observation law. -/
theorem publish_after_erase {A : Type} (s : Retained.State A) (tx : Tx A)
    (intent u : Digest) (duration : Nat)
    (bound : tx.request.intent = some intent)
    (fresh : admissible s tx.request.slot)
    (live : lapsed s.floor tx.request.slot tx.time duration = false)
    (left right : List Digest) :
    observe (step (step s (.tx { tx with units := left })) (.erase u))
      (.publish tx.request.slot intent) duration true true =
    observe (step (step s (.tx { tx with units := right })) (.erase u))
      (.publish tx.request.slot intent) duration true true ↔
      left.contains u = right.contains u := by
  cases l : left.contains u <;> cases r : right.contains u <;>
    simp [observe, Query.slot, step, fresh, fresh.1, redact, Option.filter_some,
      l, r, live, compareBody, bound]

/-- The old reader returned an optional result for its caller to dispatch.
The new reader returns the selected result directly.
The validation result includes absence of a certificate (false) and read misses (error).
Results may carry the entire read trace, including misses, and the continuation may
bind those reads into a receipt and perform arbitrarily many later observations. -/
theorem fill_slot {E R O : Type} (eligible : Except E Bool)
    (suffix ordinary : Except E R) (finish : Except E R → O) :
    let candidate : Except E (Option R) := match eligible with
      | .error e => .error e
      | .ok false => .ok none
      | .ok true => match suffix with
        | .error e => .error e
        | .ok rows => .ok (some rows)
    finish (match candidate with
      | .error e => .error e
      | .ok none => ordinary
      | .ok (some rows) => .ok rows) =
    finish (match eligible with
      | .error e => .error e
      | .ok false => ordinary
      | .ok true => suffix) := by
  cases eligible with
  | error => rfl
  | ok valid => cases valid <;> cases suffix <;> rfl

/-- Selection seeks and suffix reads contribute to the same attachment in either
order. Include chosen-arm reads and all other common dependencies in rest.
The lists represent membership before canonical set encoding, for a non-erasing
publication with no widening. Each order has its own request and intent.
Even a changed intent cannot distinguish a redacted decision from another
decision at the same position, and no subsequent event reopens its slot. -/
theorem mixed_publication {A : Type} (s : Retained.State A) (tx : Tx A)
    (intent u : Digest) (duration : Nat)
    (bound : tx.request.intent = some intent)
    (fresh : admissible s tx.request.slot)
    (live : lapsed s.floor tx.request.slot tx.time duration = false)
    (seek suffix rest : List Digest) (hit : u ∈ seek) (unique : u ∉ suffix ++ rest) :
    ∀ units ∈ [seek ++ suffix ++ rest, suffix ++ seek ++ rest],
      let published := step s (.tx { tx with units := units })
      let hidden := step published (.erase u)
      observe published (.publish tx.request.slot intent) duration true true =
        .original tx.pos tx.decision ∧
      (∀ requested, observe hidden (.publish tx.request.slot requested) duration true true =
        .unverifiable tx.pos) ∧
      (∀ later : List (Event A), ¬ admissible (later.foldl step hidden) tx.request.slot) ∧
      observe (step (step s (.tx { tx with units := suffix ++ rest })) (.erase u))
        (.publish tx.request.slot intent) duration true true = .original tx.pos tx.decision := by
  intro units member published hidden
  have included : u ∈ units := by
    simp only [List.mem_cons, List.not_mem_nil, or_false] at member
    rcases member with rfl | rfl <;> simp [hit]
  refine ⟨?_, ?_, ?_, ?_⟩
  · simp [published, observe, Query.slot, step, fresh, fresh.1, live, compareBody, bound]
  · intro requested
    simp [hidden, published, observe, Query.slot, step, fresh, fresh.1, redact,
      Option.filter_some, included, live]
  · intro later
    exact not_fresh_again s { tx with units := units } (.erase u :: later) fresh
  · have absent : ∀ xs : List Digest, u ∉ xs →
        observe (step (step s (.tx { tx with units := xs })) (.erase u))
          (.publish tx.request.slot intent) duration true true = .original tx.pos tx.decision := by
      intro xs miss
      have missed : xs.contains u = false := by
        cases h : xs.contains u with
        | false => rfl
        | true => exact False.elim (miss (List.contains_iff_mem.mp h))
      simp [observe, Query.slot, step, fresh, fresh.1, redact, Option.filter_some,
        missed, live, compareBody, bound]
    exact absent _ unique

end RTDB.Transaction.GuardCorrespondence
