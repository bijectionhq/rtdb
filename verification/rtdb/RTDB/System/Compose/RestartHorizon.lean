import RTDB.System.Compose.RestartDepth

set_option autoImplicit false

/-!
Bounded observation of action acceptance on the served deployment.
A remaining budget of d actions caps every demand multiplicity at d.
This cap is exact on head-only queues. A fresh issuer is visible at
depth three, with no restriction on the multiplicity of older calls.
-/

namespace RTDB.System.Compose.RestartDepth

variable {V : Type} {b : Backend V}

def clipped (d : Nat) (p q : List Request) : Prop :=
  ∀ r, min d (p.count r) = min d (q.count r)

variable {d n : Nat} {p q : List Request}

theorem clipped.symm (h : clipped d p q) : clipped d q p := fun r => (h r).symm

theorem clipped.shrink (h : clipped d p q) (le : n ≤ d) : clipped n p q := by
  intro r
  have := h r
  omega

theorem clipped.append (h : clipped d p q) (added : List Request) :
    clipped d (p ++ added) (q ++ added) := by
  intro r
  have := h r
  rw [List.count_append,List.count_append]
  omega

theorem clipped.member (h : clipped (d+1) p q) (r : Request) : r ∈ p ↔ r ∈ q := by
  rw [← List.count_pos_iff, ← List.count_pos_iff]
  have := h r
  omega

theorem clipped.erase (h : clipped (d+1) p q) (r : Request) :
    clipped d (p.erase r) (q.erase r) := by
  intro a
  have := h a
  rw [List.count_erase,List.count_erase]
  split <;> omega

/-- A step removes at most one request. A replica step can add any
finite number of requests. Neither case needs multiplicities above
the remaining observation budget. -/
theorem clipped.step (unit : ∀ s a t, (b.requires s a t).length ≤ 1) {s t : State b}
    (h : clipped (d+1) s.pending q) {a : Action b} (edge : Next s a t) :
    ∃ r, clipped d t.pending r ∧ Next { s with pending := q } a { t with pending := r } := by
  have keep := h.shrink (Nat.le_succ d)
  cases edge with
  | idle => exact ⟨_,keep,.idle _⟩
  | @log act log pending move used =>
    have size := unit s.log act log
    cases needs : b.requires s.log act log with
    | nil =>
      rw [needs,Request.consume] at used
      cases used
      exact ⟨q,keep,.log move (by rw [needs]; rfl)⟩
    | cons r rs =>
      rw [needs] at size
      have empty : rs = [] := by simpa using size
      subst rs
      rw [needs,Request.consume] at used
      split at used
      · rename_i present
        rw [Request.consume] at used
        cases used
        refine ⟨_,h.erase r,.log move ?_⟩
        rw [needs,Request.consume,ite_eq_left ((h.member r).mp present)]
        rfl
      contradiction
  | restart was => exact ⟨_,keep,.restart was⟩
  | crash was => exact ⟨_,keep,.crash was⟩
  | @replica db node boot apps cmd was allowed room =>
    let sent := (cmd.step (apps db) s.nextProposal).2.map (Request.mk db ⟨node,boot⟩)
    exact ⟨_,keep.append sent,.replica (s := { s with pending := q }) was allowed room⟩
  | ledger was allowed applied ready =>
    exact ⟨_,keep,.ledger (s := { s with pending := q }) was allowed applied ready⟩
  | object was write => exact ⟨_,keep,.object was write⟩

private theorem preserve (unit : ∀ s a t, (b.requires s a t).length ≤ 1)
    {s : State b} (h : clipped d s.pending q) {w : List (Action b)} (size : w.length ≤ d)
    (legal : accepts s w) : accepts { s with pending := q } w := by
  induction w generalizing s d q with
  | nil => trivial
  | cons a rest ih =>
    obtain ⟨u,edge,later⟩ := legal
    have le : rest.length+1 ≤ d := size
    obtain ⟨r,same,first⟩ := (h.shrink le).step unit edge
    exact ⟨_,first,ih same (Nat.le_refl _) later⟩

theorem capped (unit : ∀ s a t, (b.requires s a t).length ≤ 1)
    {s : State b} (h : clipped d s.pending q) : agrees d s { s with pending := q } := by
  intro w size
  exact ⟨preserve unit h size, preserve (s := { s with pending := q }) unit h.symm size⟩

open Reacquisition
open ControlReplay (HeadCall)

variable {W X D : Type} [DecidableEq W] {H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)} {d0 : D}
  {db : DatabaseId} {recovery : Nat}

section ServedKeeper

local notation "B" => backend W X H d0 db recovery

/-- All sample counts below the depth are determined by the accepted
words. Every request is a head inquiry on the served database. -/
theorem counts {s t : State B} (left : heads db s.pending) (right : heads db t.pending)
    (same : agrees d s t) : clipped d s.pending t.pending := by
  intro r
  by_cases call : ∃ c : HeadCall, ∃ seen, c.request db seen = r
  · obtain ⟨c,seen,rfl⟩ := call
    have test (k : Nat) (le : k ≤ d) := (samples s c seen k).symm.trans
      ((same (List.replicate k (.log (.answer (c.request db seen)))) (by simpa using le)).trans
        (samples t c seen k))
    exact Nat.le_antisymm
      (Nat.le_min.mpr ⟨Nat.min_le_left ..,(test _ (Nat.min_le_left ..)).mp (Nat.min_le_right ..)⟩)
      (Nat.le_min.mpr ⟨Nat.min_le_left ..,(test _ (Nat.min_le_left ..)).mpr (Nat.min_le_right ..)⟩)
  rw [List.count_eq_zero.mpr (fun h => call (left r h)),
    List.count_eq_zero.mpr (fun h => call (right r h))]

/-- At rest, no pending head inquiry is the initial one for the very
next boot of the same node. No condition is imposed on older tickets. -/
def unused (db : DatabaseId) (s : State b) : Prop :=
  ∀ n i, s.nodes n = .stopped i → (first n i).request db 0 ∉ s.pending

private theorem matching {s t : State B} (off : down s.nodes) (other : down t.nodes)
    (clean : unused db s) (queue : clipped d s.pending t.pending)
    (same : agrees d s t) (enough : 3 ≤ d) : s.nodes = t.nodes := by
  funext n
  obtain ⟨i,left⟩ := off n
  obtain ⟨j,right⟩ := other n
  let c := first n i
  have empty : c.request db 0 ∉ t.pending :=
    mt ((queue.shrink (show 0 + 1 ≤ d from by omega)).member _).mpr (clean n i left)
  have law := (restart_samples left c 0 1).symm.trans
    ((same (.restart n :: .replica db n .head ::
      List.replicate 1 (.log (.answer (c.request db 0)))) (by simpa using enough)).trans
      (restart_samples right c 0 1))
  have bound : 1 ≤ (t.pending ++ [(first n j).request db 0]).count (c.request db 0) :=
    law.mp (by simp [c])
  have eq : c.request db 0 = (first n j).request db 0 := by
    have mem := List.count_pos_iff.mp bound
    simpa [empty] using mem
  have serial : i+1 = j+1 := congrArg (fun x : Request => x.issuer.boot) eq
  rw [left,right,Nat.add_right_cancel serial]

/-- At depth zero all counters are hidden. At depths one and two only
the capped multiset is seen. Starting at three, all stopped counters
become visible, even when no replies are ever delivered. -/
theorem bounded {s t : State B} (off : down s.nodes) (other : down t.nodes)
    (clean : unused db s)
    (left : heads db s.pending) (right : heads db t.pending)
    (log : s.log = t.log) (disk : s.store = t.store) (counter : s.nextProposal = t.nextProposal)
    (d : Nat) :
    agrees d s t ↔ clipped d s.pending t.pending ∧ (3 ≤ d → s.nodes = t.nodes) := by
  constructor
  · intro same
    have queue := counts left right same
    exact ⟨queue,matching off other clean queue same⟩
  · rintro ⟨queue,serial⟩ w size
    have single : ∀ l a u, ((B).requires l a u).length ≤ 1 := by
      intro l a u
      change Move at a
      cases a <;> exact Nat.le_of_ble_eq_true rfl
    have equal : { s with nodes := t.nodes, pending := t.pending } = t := by
      rw [log,disk,counter]
    have switched : accepts s w ↔ accepts { s with nodes := t.nodes } w := by
      by_cases long : 3 ≤ d
      · rw [← serial long]
      · exact hidden s t.nodes off other w (by omega)
    have spent := capped (s := { s with nodes := t.nodes }) single queue w size
    rw [switched,spent]
    exact (congrArg (fun u => accepts u w) equal).to_iff

end ServedKeeper

#print axioms clipped.member
#print axioms clipped.step
#print axioms capped
#print axioms counts
#print axioms bounded

end RTDB.System.Compose.RestartDepth

