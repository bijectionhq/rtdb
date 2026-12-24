import RTDB.Serve.InheritedRestore
import RTDB.System.Multi.Logkeeper
import RTDB.Writer.Tenure

set_option autoImplicit false

namespace RTDB.System.Multi.HistoryA

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Composition

noncomputable section

def basis : StreamBasis := ⟨40, by decide⟩

def digest (p : Nat) : Core.Digest := Vector.replicate 32 (UInt8.ofNat p)

/-- Symbolic X-1 opening dictionary of this imported stream. The sealed
    coordinates are indexed by digest independently of the reader's cut. -/
def coordinates (d : Core.Digest) : Option FrameCoordinates :=
  if d ∈ [digest 1, digest 2, digest 3, digest 4, digest 5, digest 6]
  then some ⟨0, 40, 0⟩ else none

def openFrame {V : Type} (_ : Nat) (bytes : Option (Core.Framed V)) :
    Option (FrameCoordinates × Core.Framed V) := do
  let f ← bytes
  let header ← coordinates f.stored.digest
  return (header, f)

variable {R : Type}

/-- A symbolic digest. It keeps every record, so a run may hash any input. -/
def hash : ChainHash (List R) R := .all fun d r => r :: d

theorem inj : ChainInjective (hash (R := R)) :=
  .of_all fun _ _ _ _ h => (List.cons.inj h).symm

/-- Every comparison of two chains is available over the symbolic digest. -/
theorem compared (d0 : List R) (f g : Nat → R) (n : Nat) : Compared hash d0 f g n :=
  .inr ⟨fun _ _ => trivial, fun _ _ => trivial⟩

theorem sameChain {d0 : List R} {f g : Nat → R} {n : Nat}
    (same : chainTo hash d0 f n = chainTo hash d0 g n) : SameChain hash d0 f g n :=
  ⟨same, compared d0 f g n⟩

def genesis : Genesis Nat Nat where
  writer := 1
  base := 1
  members := [1, 2, 3]
  lastAllowed := 7
  maxRecords := 7
  validCutoff := by decide
  nodup := by decide

def votes (k : Nat) := decide (k = 1 ∨ k = 2)

/-- What holds of the two voters holds of every member that votes. -/
theorem votes_hold {P : Nat → Prop} {members : List Nat} (one : P 1) (two : P 2) :
    ∀ k ∈ members, votes k = true → P k := by
  intro k _ h
  unfold votes at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact one
  · exact two

private theorem majority : Quorum genesis.members votes := by
  unfold Quorum
  decide

private abbrev State (R : Type) := Sys Nat Nat R Nat

/-- Keep each concrete state definitionally available to the next step.
    The path carries the exact tenure and per-operation sync updates. -/
private structure Point (R : Type) where
  s : State R
  wf : WriterFaithfulTenure s
  sync : AppendOp (List R) → Nat → Option Nat
  run : HistoryRun hash [] id s wf sync

private def Point.Next (a b : Point R) : Prop :=
  HistoryStep hash [] a.s a.wf a.sync b.s b.wf b.sync

private structure Path (a : Point R) where
  b : Point R
  steps : HistoryRunSteps hash [] a.s a.wf a.sync b.s b.wf b.sync
  cut : Nat → Point R
  doneAt : ∀ i, b.s.now ≤ i → cut i = b
  edge : ∀ i, a.s.now ≤ i → i < b.s.now → (cut i).Next (cut (i+1))

private def start (a : Point R) : Path a :=
  ⟨a, .refl _ _, fun _ => a, fun _ _ => rfl, fun _ lo hi => False.elim (Nat.not_lt.mpr lo hi)⟩

variable {a : Point R}

private def push (x : Path a) {s : State R} {wf : WriterFaithfulTenure s}
    {sync : AppendOp (List R) → Nat → Option Nat}
    (h : HistoryStep hash [] x.b.s x.b.wf x.b.sync s wf sync) : Path a :=
  let b : Point R := ⟨s, wf, sync, x.b.run.extend ((HistoryRunSteps.refl _ _).tail h)⟩
  let cut := fun i => if i ≤ x.b.s.now then x.cut i else b
  have tick : b.s.now = x.b.s.now + 1 := h.tick
  ⟨b, x.steps.tail h, cut,
    fun i hi => by simp only [cut, show ¬ i ≤ x.b.s.now by omega, ite_false], by
      intro i lo hi
      unfold cut
      simp only [show i ≤ x.b.s.now by omega, ite_true]
      by_cases earlier : i < x.b.s.now
      · simp only [show i + 1 ≤ x.b.s.now from earlier, ite_true]
        exact x.edge i lo earlier
      simp only [show ¬ i + 1 ≤ x.b.s.now by omega, ite_false]
      rw [x.doneAt i (Nat.le_of_not_lt earlier)]
      exact h⟩

private def initial (row : Nat → R) : Point R :=
  ⟨Sys.init (fun _ => row 0) (fun _ _ => row 0),
    WriterFaithfulTenure.init (fun _ => row 0) (fun _ _ => row 0) id
    (fun _ _ h => h), fun _ _ => none,
    ⟨fun _ => row 0, fun _ _ => row 0, fun _ _ h => h, .refl _ _⟩⟩

private def birth (row : Nat → R) : Path (initial row) :=
  let x := start (initial row)
  let y := push x (.other inj x.b.run.syncTrace.reachable
    (.createKey _ 1 1 (some 0) rfl (by simp [x, start, initial, Sys.init])) rfl
    (fun _ _ _ => rfl) (fun _ _ h => h) (fun _ _ _ h => by cases h)
    (fun _ _ => Nat.le_refl _) (fun _ _ _ _ => rfl) rfl (fun _ h => .inl h))
  push y (.other inj y.b.run.syncTrace.reachable (.genesis _ 1 genesis (fun _ => row 0) rfl (by decide)) rfl
    (fun _ _ h => False.elim (h rfl)) (fun _ _ h => by cases h)
    (by
      intro t g _ hg
      change upd (fun _ => none) 1 (some genesis) t = some g at hg
      by_cases ht : t = 1
      · subst t
        have same : genesis = g := Option.some.inj hg
        subst g
        exact ⟨by decide, fun _ => rfl⟩
      · simp [upd, ht] at hg)
    (fun _ h => False.elim (h rfl)) (fun _ _ h => False.elim (h rfl)) rfl
    (fun _ h => .inl h))

private def member (x : Path a) (k : Nat) (hg : x.b.s.gen 1 = some genesis)
    (hk : k ∈ genesis.members) (alive : x.b.s.gone k 1 = false)
    (fresh : x.b.s.created k 1 = false) : Path a :=
  push x (.other inj x.b.run.syncTrace.reachable (.createMember _ k 1 genesis hg hk alive fresh)
    rfl (fun _ _ _ => rfl) (fun _ _ h => h)
    (fun t g h e => by change x.b.s.gen t = some g at e; rw [h] at e; cases e)
    (fun _ _ => Nat.le_refl _) (fun _ _ _ _ => rfl) rfl (fun _ h => .inl h))

private def wake (row : Nat → R) : Path (initial row) :=
  let y := member (birth row) 1 rfl (by decide) rfl rfl
  let x := member y 2 rfl (by decide) rfl rfl
  push x (.newEpochWake inj x.b.run.syncTrace.reachable 1 0 1 (fun _ => row 0) genesis rfl rfl rfl rfl (sameChain rfl)
    ⟨⟨1, rfl⟩, fun _ h => (Option.some.inj h).symm⟩ (fun _ _ h => by cases h))

private def write (x : Path a) (r : R) (hg : x.b.s.gen 1 = some genesis)
    (installed : x.b.s.installed 1 = some 4) (fits : x.b.s.wlen 1 + 1 ≤ 7) : Path a :=
  push x (.other inj x.b.run.syncTrace.reachable (.write _ 1 r genesis 4 hg installed fits)
    rfl (fun _ _ _ => rfl) (fun _ _ h => h)
    (fun t g h e => by change x.b.s.gen t = some g at e; rw [h] at e; cases e)
    (by
      intro t _
      by_cases he : t = 1
      · subst t
        exact Nat.le_succ _
      · simp [upd, he])
    (by
      intro t p _ bound
      apply chainTo_congr
      intro n _ hn
      change (if t = 1 ∧ n = x.b.s.wlen 1 + 1 then r else x.b.s.log t n) = _
      rw [ite_eq_right]
      rintro ⟨rfl, eq⟩
      omega)
    rfl (fun _ h => .inl h))

private def accept (x : Path a) (k p : Nat) (hg : x.b.s.gen 1 = some genesis)
    (hk : k ∈ genesis.members) (hp : x.b.s.Present k 1) (hf : x.b.s.fenced k 1 = false)
    (next : p = x.b.s.acc k 1 + 1) (within : p ≤ x.b.s.wlen 1) : Path a := by
  classical
  let op : AppendOp (List R) := ⟨1, p, chainTo hash [] (x.b.s.log 1) p⟩
  let times := fun o i => if o = op ∧ i = k then some x.b.s.now else x.b.sync o i
  exact push x (.accept (syncTime' := times) inj x.b.run.syncTrace.reachable k 1 1 p
    (x.b.s.log 1 p) genesis hg hk rfl hp hf next within rfl
    (ite_eq_left ⟨rfl, rfl⟩) (fun _ _ h => ite_eq_right h))

private def commit (x : Path a) (p : Nat) (hg : x.b.s.gen 1 = some genesis)
    (installed : x.b.s.installed 1 = some 4) (lo : 1 ≤ p) (mono : x.b.s.wcommit 1 ≤ p)
    (one : p ≤ x.b.s.aacc 1 1) (two : p ≤ x.b.s.aacc 2 1) : Path a :=
  let counted : ∀ k ∈ genesis.members, votes k = true → p ≤ x.b.s.aacc k 1 := by
    intro k _ h
    unfold votes at h
    rcases of_decide_eq_true h with rfl | rfl
    · exact one
    · exact two
  push x (.other inj x.b.run.syncTrace.reachable
    (.commit _ 1 p votes genesis 4 hg installed majority counted lo mono)
    rfl (fun _ _ _ => rfl) (fun _ _ h => h)
    (fun t g h e => by change x.b.s.gen t = some g at e; rw [h] at e; cases e)
    (fun _ _ => Nat.le_refl _) (fun _ _ _ _ => rfl) rfl
    (by
      intro f h
      rcases List.mem_cons.mp h with rfl | old
      · exact .inr ⟨rfl, genesis, hg, counted⟩
      · exact .inl old))

variable (row : Nat → R)

/- A one-record append on segment 1. Grant the observer even a durable
admission by 3 (the injected sync error alone promises less). No reply
from 3 counts toward the writer's commit. The same signed packet is sent
before either of the other members runs. -/
private def hit : Path (initial row) :=
  let m := member (wake row) 3 rfl (by decide) rfl rfl
  let w := write m (row 1) rfl rfl (show 1 ≤ 7 by decide)
  accept w 3 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 1)

private def secondVote : Path (initial row) :=
  accept (hit row) 1 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 1)

private def answered : Path (initial row) :=
  let both := accept (secondVote row) 2 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 1)
  commit both 1 rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl _) (Nat.le_refl _)

private def minority : Path (initial row) :=
  let w := write (answered row) (row 2) rfl rfl (show 2 ≤ 7 by decide)
  accept w 1 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 2)

def survivors (k : Nat) := decide (k = 2 ∨ k = 3)

private theorem survivingQuorum : Quorum genesis.members survivors := by
  unfold Quorum
  decide

/-- Give the reader the entire first record, including its opening, and
both fence lengths. Only member 1's private suffix is out of view. -/
def fenceView (s : Sys Nat Nat R Nat) := (s.log 1 1, s.acc 2 1, s.acc 3 1)

private theorem fencePair (x : Path (initial row))
    (hg : x.b.s.gen 1 = some genesis)
    (two : x.b.s.Present 2 1) (three : x.b.s.Present 3 1)
    (lo : x.b.s.aacc 2 1 ≤ 1) (hi : x.b.s.aacc 3 1 ≤ 1) (held : 1 ≤ x.b.s.acc 3 1) :
    ∃ s, Reachable hash [] s ∧ Cert s 1 survivors 1 ∧ fenceView s = fenceView x.b.s ∧
      s.aacc = x.b.s.aacc ∧ s.gen = x.b.s.gen ∧ s.wcommit = x.b.s.wcommit ∧ s.log = x.b.s.log := by
  have twoDone := x.b.run.syncTrace.reachable.step (Step.fence _ 2 1 genesis hg (by decide) two)
  have both := twoDone.step (Step.fence _ 3 1 genesis hg (by decide) three)
  refine ⟨_, both, ⟨genesis, hg, survivingQuorum, ?_, 3, by decide, rfl, held⟩, rfl, rfl, rfl, rfl, rfl⟩
  intro k _ h
  unfold survivors at h
  rcases of_decide_eq_true h with rfl | rfl
  · exact ⟨rfl, lo⟩
  · exact ⟨rfl, hi⟩

/-- Two independent ambiguities. First, a quorum may have admitted the
hit even though the writer never counted a commit. Second, if the hit
was another command, the target can have reached member 1 at the next
slot or never have been appended. Both fences recover exactly slot 1.
No assumption of successful installation, availability or client reply. -/
def AfterSyncCuts : Prop :=
  ∃ a b c d : Sys Nat Nat R Nat,
    (∀ s ∈ [a,b,c,d], Reachable hash [] s ∧ Cert s 1 survivors 1) ∧
    fenceView a = (row 1, 0, 1) ∧ fenceView b = fenceView a ∧
    a.wcommit 1 = 0 ∧ b.wcommit 1 = 0 ∧ ¬ Committed a 1 1 ∧ Committed b 1 1 ∧
    fenceView c = (row 1, 1, 1) ∧ fenceView d = fenceView c ∧
    c.aacc 1 1 = 1 ∧ d.aacc 1 1 = 2 ∧ d.log 1 2 = row 2

theorem after_sync_cuts : AfterSyncCuts row := by
  obtain ⟨a, ra, ca, va, aa, ga, wa, _⟩ := fencePair row (hit row) rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩
    (Nat.zero_le _) (Nat.le_refl _) (Nat.le_refl _)
  obtain ⟨b, rb, cb, vb, ab, gb, wb, _⟩ := fencePair row (secondVote row) rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩
    (Nat.zero_le _) (Nat.le_refl _) (Nat.le_refl _)
  obtain ⟨c, rc, cc, vc, ac, _, _, _⟩ := fencePair row (answered row) rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩
    (Nat.le_refl _) (Nat.le_refl _) (Nat.le_refl _)
  obtain ⟨d, rd, cd, vd, ad, _, _, ld⟩ := fencePair row (minority row) rfl ⟨rfl,rfl⟩ ⟨rfl,rfl⟩
    (Nat.le_refl _) (Nat.le_refl _) (Nat.le_refl _)
  refine ⟨a,b,c,d,?_,va,vb.trans va.symm,?_,?_,?_,?_,vc,vd.trans vc.symm,?_,?_,?_⟩
  · intro s hs
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hs
    rcases hs with rfl | rfl | rfl | rfl
    · exact ⟨ra,ca⟩
    · exact ⟨rb,cb⟩
    · exact ⟨rc,cc⟩
    · exact ⟨rd,cd⟩
  · rw [wa]; rfl
  · rw [wb]; rfl
  · rintro ⟨g, hg, q, quorum, counted⟩
    rw [ga] at hg
    have same : genesis = g := Option.some.inj hg
    subst g
    obtain ⟨k, hk, yes, firstTwo⟩ := quorum_intersect quorum majority
    have bound := counted k hk yes
    rw [aa] at bound
    unfold votes at firstTwo
    rcases of_decide_eq_true firstTwo with rfl | rfl <;> exact Nat.not_succ_le_zero 0 bound
  · refine ⟨genesis, by rw [gb]; rfl, fun k => decide (k = 1 ∨ k = 3), ?_, ?_⟩
    · unfold Quorum
      decide
    · intro k _ h
      rw [ab]
      rcases of_decide_eq_true h with rfl | rfl <;> exact Nat.le_refl 1
  · rw [ac]; rfl
  · rw [ad]; rfl
  · rw [ld]; rfl

/-- An uninterrupted acceptance sequence per holder, then one writer
    observation at the packet end. No fence or fact between acceptances. -/
private def first : Path (initial row) :=
  let w := write (wake row) (row 1) rfl rfl (show 1 ≤ 7 by decide)
  let x := accept w 1 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 1)
  let y := accept x 2 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 1)
  commit y 1 rfl rfl (by decide) (Nat.zero_le _) (Nat.le_refl _) (Nat.le_refl _)

private def votes3 : Path (initial row) :=
  let w := write (first row) (row 2) rfl rfl (show 2 ≤ 7 by decide)
  let z := write w (row 3) rfl rfl (show 3 ≤ 7 by decide)
  let x := accept z 1 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 2)
  let y := accept x 1 3 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 3)
  let u := accept y 2 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 2)
  accept u 2 3 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 3)

private def throughThree : Path (initial row) :=
  commit (votes3 row) 3 rfl rfl (by decide) (show 1 ≤ 3 by decide) (Nat.le_refl _) (Nat.le_refl _)

private def before : Point R := (throughThree row).b

def fact1 : Fact Nat := ⟨1, 1, votes, 8, .writer⟩
def fact3 : Fact Nat := ⟨1, 3, votes, 15, .writer⟩
def fact6 : Fact Nat := ⟨1, 6, votes, 32, .writer⟩

def batch1 : BatchSeal (List R) := ⟨1, 0, [], [row 1], [row 1], 1⟩

/-- The symbolic plaintext commitment represents the ordered records of
    this packet only. The chain includes all preceding packets. -/
def batch3 : BatchSeal (List R) :=
  ⟨3, 1, [row 1], [row 3, row 2, row 1], [row 2, row 3], 3⟩

def batch6 : BatchSeal (List R) :=
  ⟨6, 3, (batch3 row).chain, [row 6, row 5, row 4, row 3, row 2, row 1],
    [row 4, row 5, row 6], 6⟩

def root : Checkpoint (List R) R :=
  ⟨3, (batch3 row).chain, row, .committed 1 (batch3 row)⟩

private theorem verified3 (s : State R) (hg : s.gen 1 = some genesis)
    (chain : chainTo hash [] (s.log 1) 3 = (batch3 row).chain)
    (fact : fact3 ∈ s.facts) (kept : s.lost 1 = none) :
    (root row).Verified hash [] s :=
  ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, hg, show 1 ≤ 3 by decide⟩, chain.symm,
      .inr ⟨fact3, fact, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by rw [kept] at h; cases h⟩, compared _ _ _ _⟩

private def trim (x : Path a) (k : Nat) (hg : x.b.s.gen 1 = some genesis)
    (hk : k ∈ genesis.members) (hp : x.b.s.Present k 1)
    (chain : chainTo hash [] (x.b.s.log 1) 3 = (batch3 row).chain)
    (fact : fact3 ∈ x.b.s.facts) (kept : x.b.s.lost 1 = none)
    (accepted : 3 ≤ x.b.s.acc k 1) (floor : x.b.s.trimBase k 1 = 1) : Path a :=
  push x (.other inj x.b.run.syncTrace.reachable
    (.trim _ k 1 (root row) 3 genesis hg hk hp (verified3 row _ hg chain fact kept)
      (Nat.le_refl _) accepted (by rw [floor]; decide))
    rfl (fun _ _ _ => rfl) (fun _ _ h => h)
    (fun t g h e => by change x.b.s.gen t = some g at e; rw [h] at e; cases e)
    (fun _ _ => Nat.le_refl _) (fun _ _ _ _ => rfl) rfl (fun _ h => .inl h))

/-- Log::trim queries every member. A quorum commit alone would leave
    the laggard needing the prefix. This is a keeper execution under a
    verified checkpoint. RTDB publication is a separate input, since
    append_root would consume another physical slot. -/
private def caughtUp : Path (before row) :=
  let z := member (start (before row)) 3 rfl (by decide) rfl rfl
  let x := accept z 3 1 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (show 1 ≤ 3 by decide)
  let y := accept x 3 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 2)
  accept y 3 3 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 3)

theorem all_answer_before_trim :
    ∀ k ∈ genesis.members, (caughtUp row).b.s.Present k 1 ∧ (caughtUp row).b.s.acc k 1 = 3 := by
  intro k hk
  simp [genesis] at hk
  rcases hk with rfl | rfl | rfl <;> exact ⟨⟨rfl, rfl⟩, rfl⟩

private def later : Path (before row) :=
  let t := trim row (caughtUp row) 1 rfl (by decide) ⟨rfl, rfl⟩ rfl
    List.mem_cons_self rfl (Nat.le_refl _) rfl
  let u := trim row t 2 rfl (by decide) ⟨rfl, rfl⟩ rfl List.mem_cons_self rfl (Nat.le_refl _) rfl
  let v := trim row u 3 rfl (by decide) ⟨rfl, rfl⟩ rfl List.mem_cons_self rfl (Nat.le_refl _) rfl
  let w := write v (row 4) rfl rfl (show 4 ≤ 7 by decide)
  let y := write w (row 5) rfl rfl (show 5 ≤ 7 by decide)
  let z := write y (row 6) rfl rfl (Nat.le_succ 6)
  let i := accept z 1 4 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (show 4 ≤ 6 by decide)
  let j := accept i 1 5 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 5)
  let k := accept j 1 6 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 6)
  let l := accept k 2 4 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (show 4 ≤ 6 by decide)
  let m := accept l 2 5 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 5)
  let n := accept m 2 6 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 6)
  commit n 6 rfl rfl (by decide) (show 3 ≤ 6 by decide) (Nat.le_refl _) (Nat.le_refl _)

private def point (t : Nat) := if t < 15 then before row else (later row).b

def states (t : Nat) : Sys Nat Nat R Nat := (point row t).s

theorem stable {t : Nat} (h : 15 ≤ t) : states row t = states row 15 := by
  unfold states point
  rw [ite_eq_right (Nat.not_lt.mpr h)] <;> rfl

theorem initial_cut {t : Nat} (h : t < 15) : states row t = states row 0 := by
  unfold states point
  rw [ite_eq_left h] <;> rfl

private theorem adjacent (t : Nat) :
    HistoryRunSteps hash [] (point row t).s (point row t).wf (point row t).sync
      (point row (t+1)).s (point row (t+1)).wf (point row (t+1)).sync := by
  unfold point
  by_cases early : t+1 < 15
  · rw [ite_eq_left early, ite_eq_left (show t < 15 by omega)]
    exact .refl _ _
  · rw [ite_eq_right early]
    by_cases h : t < 15
    · rw [ite_eq_left h]
      exact (later row).steps
    · rw [ite_eq_right h]
      exact .refl _ _

def line : Log.Logkeeper.Timeline hash [] id (states row) where
  prefixAt t := ⟨(point row t).wf, (point row t).sync, (point row t).run⟩
  adjacent := adjacent row

theorem ack3 : fact3 ∈ (states row 0).facts := List.mem_cons_self
theorem ack6 : fact6 ∈ (states row 15).facts := List.mem_cons_self

/-- Cuts count completed keeper transitions, including creation.
The second path starts at the *same* point that closed the first. -/
private def nativePoint (n : Nat) : Point R :=
  if n < 16 then (throughThree row).cut n else (later row).cut n

private theorem nextPoint {n : Nat} (h : n < 33) :
    (nativePoint row n).Next (nativePoint row (n+1)) := by
  unfold nativePoint
  by_cases early : n + 1 < 16
  · simp only [show n < 16 by omega, early, ite_true]
    exact (throughThree row).edge n (Nat.zero_le _) (show n < 16 by omega)
  simp only [early, ite_false]
  by_cases last : n < 16
  · simp only [last, ite_true]
    have eq : n = 15 := by omega
    subst n
    exact (throughThree row).edge 15 (Nat.zero_le _) (show 15 < 16 by decide)
  simp only [last, ite_false]
  exact (later row).edge n (Nat.le_of_not_lt last) h

private theorem finished {n : Nat} (h : 33 ≤ n) : nativePoint row n = (later row).b := by
  unfold nativePoint
  simp only [show ¬ n < 16 by omega, ite_false]
  exact (later row).doneAt n h

def native (n : Nat) : Sys Nat Nat R Nat := (nativePoint row n).s

/-- Only the terminal extension stutters.
Projection onto another participant can insert further reflexive intervals. -/
def nativeLine : Log.Logkeeper.Timeline hash [] id (native row) where
  prefixAt n := ⟨(nativePoint row n).wf, (nativePoint row n).sync, (nativePoint row n).run⟩
  adjacent n := by
    change HistoryRunSteps hash [] (nativePoint row n).s (nativePoint row n).wf
      (nativePoint row n).sync (nativePoint row (n+1)).s (nativePoint row (n+1)).wf
      (nativePoint row (n+1)).sync
    by_cases h : n < 33
    · exact (HistoryRunSteps.refl _ _).tail (nextPoint row h)
    rw [finished row (Nat.le_of_not_lt h), finished row (show 33 ≤ n + 1 by omega)]
    exact .refl _ _

theorem native_step {n : Nat} (h : n < 33) :
    HistoryStep hash [] (native row n) ((nativeLine row).prefixAt n).tenure
      ((nativeLine row).prefixAt n).sync (native row (n+1))
      ((nativeLine row).prefixAt (n+1)).tenure ((nativeLine row).prefixAt (n+1)).sync :=
  nextPoint row h

theorem native_now {n : Nat} (h : n ≤ 33) : (native row n).now = n := by
  induction n with
  | zero => rfl
  | succ n ih => exact (native_step row h).tick.trans (congrArg Nat.succ (ih (by omega)))

theorem native_ticket {n k p : Nat} (h : n < 33)
    (hg : (native row (n+1)).gen 1 = some genesis) (lo : 1 ≤ p)
    (old : (native row n).aacc k 1 < p) (held : p ≤ (native row (n+1)).aacc k 1) :
    (∀ d, ((nativeLine row).prefixAt n).sync ⟨1, p, d⟩ k = none) ∧
    ((nativeLine row).prefixAt (n+1)).sync
      ⟨1, p, chainTo hash [] ((native row (n+1)).log 1) p⟩ k = some n := by
  obtain ⟨absent, ticket⟩ := (native_step row h).sync_crossing inj
    ((nativeLine row).prefixAt n).rooted.syncTrace hg lo old held
  exact ⟨absent, ticket.trans (congrArg some (native_now row (Nat.le_of_lt h)))⟩

theorem native_empty : (native row 0).facts = [] ∧ (native row 0).wlen 1 = 0 := ⟨rfl, rfl⟩

theorem native_writes :
    (native row 6).log 1 1 = row 1 ∧ (native row 10).log 1 2 = row 2 ∧
    (native row 11).log 1 3 = row 3 ∧ (native row 24).log 1 4 = row 4 ∧
    (native row 25).log 1 5 = row 5 ∧ (native row 26).log 1 6 = row 6 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem native_three : native row 16 = states row 0 := rfl
theorem native_six : native row 33 = states row 15 := rfl

theorem native_before_three : fact3 ∉ (native row 15).facts := by
  change fact3 ∉ [fact1]
  simp [fact3, fact1]

theorem native_before_six : fact6 ∉ (native row 32).facts := by
  change fact6 ∉ [fact3, fact1]
  simp [fact6, fact3, fact1]

/-- Every sample has already passed a cut at which both holders have
accepted through three but the writer has yet to record the fact. -/
theorem sample_not_start (t : Nat) : states row t ≠ native row 0 ∧ states row t ≠ native row 15 := by
  have seen := (((line row).interval (Nat.zero_le t)).syncExtends inj
    ((line row).prefixAt 0).rooted.syncTrace).keepsFacts fact3 (ack3 row)
  constructor
  · intro eq
    rw [eq, (native_empty row).1] at seen
    cases seen
  · intro eq
    rw [eq] at seen
    exact native_before_three row seen

section Packets

open _root_.Logkeeper.Plain (HashInput Input merkle)

/-- HistoryA commits to the ordered list itself.
This projection is only used on the two known packet shapes. -/
def plain : HashInput R (List R) → List R
  | .empty => []
  | .leaf _ r => [r]
  | .node l r => l ++ r

def signed (writer segment : Nat) (b : BatchSeal (List R)) : Prop :=
  writer = 1 ∧ segment = 1 ∧ b ∈ [batch1 row, batch3 row, batch6 row]

def inputs3 : List (Input R R) := [⟨row 2, row 2⟩, ⟨row 3, row 3⟩]
def inputs6 : List (Input R R) := [⟨row 4, row 4⟩, ⟨row 5, row 5⟩, ⟨row 6, row 6⟩]

def expectation (b : BatchSeal (List R)) : AppendExpectationModel (List R) :=
  ⟨1, b.previousLast + 1, b.last, b.plainRoot, some (b.previous, b.chain), none⟩

def stamp (b : BatchSeal (List R)) (k : Nat) : SignedAcceptance (List R) :=
  ⟨k, true, b.last, b.chain, 0, ⟨0, 0, 0, by decide, by decide, by decide, by decide⟩, 0⟩

def reports (b : BatchSeal (List R)) := [stamp b 1, stamp b 2]

private theorem counted (b : BatchSeal (List R)) : acceptingSet (reports b) = votes := by
  funext k
  simp [acceptingSet, reports, stamp, votes]

private theorem batchHashed {C : Type} (log : Nat → R)
    (stored : List (_root_.Logkeeper.Plain.Stored R C)) (b : BatchSeal (List R))
    (votes : List (SignedAcceptance (List R))) : BatchHashed hash [] log stored b [] votes :=
  ⟨fun _ _ => trivial, (fun _ h => by cases h), fun _ _ _ _ => trivial⟩

private def checkedBatch (auth : Nat → Nat → BatchSeal (List R) → Prop)
    {gen : Nat → Option (Genesis Nat Nat)} (named : gen 1 = some genesis)
    (b : BatchSeal (List R)) (xs : List (Input R R)) (issued : auth 1 1 b)
    (size : 0 < xs.length) (limit : xs.length ≤ 4096)
    (span : b.last = b.previousLast + 1 + xs.length - 1) (allowed : b.last ≤ 6)
    (rootEq : b.plainRoot = merkle plain
      ((_root_.Logkeeper.Plain.atPositions (b.previousLast + 1) (xs.map Input.commitment)).map
        (fun e => plain (.leaf e.1 e.2))))
    (chain : b.chain = (_root_.Logkeeper.Plain.encrypt (fun _ r => r) (b.previousLast + 1) xs).foldl
      (fun d r => hash d r.bytes) b.previous) :
    VerifiedBatch hash plain (fun _ r => r) auth gen (expectation b) xs b [] (reports b) where
  gen := genesis
  hasGen := named
  nonempty := size
  maxRecords := limit
  atInRange := Nat.succ_le_succ (Nat.zero_le _)
  lastEq := span
  lastAllowed := Nat.le_trans allowed (Nat.le_succ 6)
  expectedPlainRoot := rootEq
  linkWrites := by intro l h; cases h
  sealAuthentic := issued
  sealPrevLast := rfl
  sealLast := rfl
  sealChain := chain
  sealPlainRoot := rfl
  sealedChainMatches := by
    intro p c eq
    exact Prod.mk.inj (Option.some.inj eq)
  linksValid := .nil _
  uniqueKeepers := by change [1, 2].Nodup; decide
  quorumCount := by change 3 / 2 < 2; decide
  acceptancesValid := by
    intro a ha
    simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
    rcases ha with rfl | rfl
    · exact ⟨show 1 ∈ [1, 2, 3] by decide, rfl, rfl, .inl ⟨rfl, rfl⟩, fun _ h => by cases h⟩
    · exact ⟨show 2 ∈ [1, 2, 3] by decide, rfl, rfl, .inl ⟨rfl, rfl⟩, fun _ h => by cases h⟩

private def checked3 : VerifiedBatch hash plain (fun _ r => r) (signed row)
    (votes3 row).b.s.gen (expectation (batch3 row)) (inputs3 row) (batch3 row) [] (reports (batch3 row)) :=
  checkedBatch (signed row) (gen := (votes3 row).b.s.gen) rfl (batch3 row) (inputs3 row)
    ⟨rfl, rfl, List.mem_cons_of_mem _ List.mem_cons_self⟩
    (show 0 < 2 by decide) (show 2 ≤ 4096 by decide) rfl (show 3 ≤ 6 by decide)
    (by
      change [row 2, row 3] = merkle plain [[row 2], [row 3]]
      rw [merkle]
      change [row 2, row 3] = plain (.node (merkle plain [[row 2]]) (merkle plain [[row 3]]))
      rw [merkle, merkle] <;> rfl) rfl

/-- Lift the exact accepting edge only as far as the writer's input cut. -/
private theorem heldTicket {n cut k p : Nat} {d : List R}
    (h : n < 33) (le : n + 1 ≤ cut)
    (hg : (native row (n+1)).gen 1 = some genesis) (lo : 1 ≤ p)
    (old : (native row n).aacc k 1 < p) (held : p ≤ (native row (n+1)).aacc k 1)
    (chain : chainTo hash [] ((native row (n+1)).log 1) p = d) :
    ((nativeLine row).prefixAt cut).sync ⟨1, p, d⟩ k = some n := by
  subst d
  exact (((nativeLine row).interval le).syncExtends inj
    ((nativeLine row).prefixAt (n+1)).rooted.syncTrace).keepsSync _ _ _
      (native_ticket row (k := k) (p := p) h hg lo old held).2

theorem native_reports_three :
    ((nativeLine row).prefixAt 15).sync ⟨1, 3, (batch3 row).chain⟩ 1 = some 12 ∧
    ((nativeLine row).prefixAt 15).sync ⟨1, 3, (batch3 row).chain⟩ 2 = some 14 :=
  ⟨heldTicket row (cut := 15) (k := 1) (p := 3) (show 12 < 33 by decide) (by decide) rfl (by decide)
     (show 2 < 3 by decide) (Nat.le_refl 3) rfl,
   heldTicket row (cut := 15) (k := 2) (p := 3) (show 14 < 33 by decide) (by decide) rfl (by decide)
     (show 2 < 3 by decide) (Nat.le_refl 3) rfl⟩

/-- The suffix was written in full before the first holder advanced.
Each member then crossed the three positions in order, without an
intermediate writer fact. -/
theorem native_suffix {p : Nat} (lo : 4 ≤ p) (hi : p ≤ 6) :
    let op : AppendOp (List R) := ⟨1, p, chainTo hash [] ((native row 26).log 1) p⟩
    ((nativeLine row).prefixAt 32).sync op 1 = some (p + 22) ∧
    ((nativeLine row).prefixAt 32).sync op 2 = some (p + 25) := by
  dsimp only
  constructor
  · refine heldTicket row (n := p + 22) (cut := 32) (k := 1) (p := p)
      (by omega) (by omega) ?_ (by omega) ?_ ?_ ?_ <;>
      rcases (show p = 4 ∨ p = 5 ∨ p = 6 by omega) with rfl | rfl | rfl <;>
      first | rfl | exact Nat.le_refl _ | exact Nat.lt_succ_self _
  · refine heldTicket row (n := p + 25) (cut := 32) (k := 2) (p := p)
      (by omega) (by omega) ?_ (by omega) ?_ ?_ ?_ <;>
      rcases (show p = 4 ∨ p = 5 ∨ p = 6 by omega) with rfl | rfl | rfl <;>
      first | rfl | exact Nat.le_refl _ | exact Nat.lt_succ_self _

theorem native_reports_six :
    ((nativeLine row).prefixAt 32).sync ⟨1, 6, (batch6 row).chain⟩ 1 = some 28 ∧
    ((nativeLine row).prefixAt 32).sync ⟨1, 6, (batch6 row).chain⟩ 2 = some 31 :=
  native_suffix row (show 4 ≤ 6 by decide) (Nat.le_refl 6)

/-- Recover both the predecessor and every stored row from the two
pre-report tickets. The observed writer fact is not an input. -/
private theorem priorOpening {cut left right : Nat} {b : BatchSeal (List R)}
    {xs : List (Input R R)}
    (v : VerifiedBatch hash plain (fun _ r => r) (signed row) (native row cut).gen
      (expectation b) xs b [] (reports b))
    (ordered : (native row cut).wcommit 1 ≤ b.last)
    (tickets : ((nativeLine row).prefixAt cut).sync ⟨1, b.last, b.chain⟩ 1 = some left ∧
      ((nativeLine row).prefixAt cut).sync ⟨1, b.last, b.chain⟩ 2 = some right) :
    b.previous = chainTo hash [] ((native row cut).log 1) ((expectation b).atPos - 1) ∧
    (let stored := _root_.Logkeeper.Plain.encrypt (fun _ r => r) (expectation b).atPos xs
     ∀ i (hi : i < stored.length),
       (native row cut).log 1 ((expectation b).atPos + i) = (stored[i]'hi).bytes) := by
  have released : ∀ a ∈ reports b, ∃ t,
      ((nativeLine row).prefixAt cut).sync ⟨1, a.accepted, a.chain⟩ a.keeper = some t := by
    intro a ha
    simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
    rcases ha with rfl | rfl
    · exact ⟨left, tickets.1⟩
    · exact ⟨right, tickets.2⟩
  obtain ⟨_, _, ⟨ev⟩⟩ := VerifiedBatch.commit (s := native row cut) (clock := Int.ofNat)
    v inj (batchHashed _ _ _ _) ((nativeLine row).prefixAt cut).tenure ((nativeLine row).prefixAt cut).rooted.syncTrace
    (fun _ _ h => Int.ofNat_le.mpr h) ordered released
  exact ⟨ev.prevChainMatches, ev.logMatchesEncrypted⟩

private def checked6 : VerifiedBatch hash plain (fun _ r => r) (signed row)
    (native row 32).gen (expectation (batch6 row)) (inputs6 row) (batch6 row) [] (reports (batch6 row)) :=
  checkedBatch (signed row) (gen := (native row 32).gen) rfl (batch6 row) (inputs6 row)
    ⟨rfl, rfl, List.mem_cons_of_mem _ (List.mem_cons_of_mem _ List.mem_cons_self)⟩
    (show 0 < 3 by decide) (show 3 ≤ 4096 by decide) rfl (Nat.le_refl 6)
    (by
      change [row 4, row 5, row 6] = merkle plain [[row 4], [row 5], [row 6]]
      rw [merkle]
      have h3 : Logkeeper.Plain.split 3 = 2 := by decide
      have h2 : Logkeeper.Plain.split 2 = 1 := by decide
      simp only [List.length_cons, List.length_nil, h3, List.take_succ_cons, List.take_zero,
        List.drop_succ_cons, List.drop_zero]
      rw [merkle]
      simp only [List.length_cons, List.length_nil, h2, List.take_succ_cons, List.take_zero,
        List.drop_succ_cons, List.drop_zero, merkle, plain]
      rfl) rfl

def evidence3 : VerifiedAppendEvidence hash [] plain (fun _ r => r) (signed row)
    (states row 12) ((line row).prefixAt 12).tenure ((line row).prefixAt 12).sync Int.ofNat
    (expectation (batch3 row)) (inputs3 row) (batch3 row) [] (reports (batch3 row)) fact3 where
  toVerifiedBatch := checked3 row
  prevChainMatches := (priorOpening row (cut := 15) (checked3 row)
    (show 1 ≤ 3 by decide) (native_reports_three row)).1
  logMatchesEncrypted := (priorOpening row (cut := 15) (checked3 row)
    (show 1 ≤ 3 by decide) (native_reports_three row)).2
  trace := (native_step row (show 15 < 33 by decide)).liftSyncTrace
    ((nativeLine row).prefixAt 15).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  factRecorded := ack3 row
  factWriter := rfl
  factSeg := rfl
  factEnd := rfl
  factMatchesAcceptances := fun k _ => congrFun (counted (batch3 row)).symm k

def evidence6 : VerifiedAppendEvidence hash [] plain (fun _ r => r) (signed row)
    (states row 22) ((line row).prefixAt 22).tenure ((line row).prefixAt 22).sync Int.ofNat
    (expectation (batch6 row)) (inputs6 row) (batch6 row) [] (reports (batch6 row)) fact6 where
  toVerifiedBatch := checked6 row
  prevChainMatches := (priorOpening row (cut := 32) (checked6 row)
    (show 3 ≤ 6 by decide) (native_reports_six row)).1
  logMatchesEncrypted := (priorOpening row (cut := 32) (checked6 row)
    (show 3 ≤ 6 by decide) (native_reports_six row)).2
  trace := (native_step row (show 32 < 33 by decide)).liftSyncTrace
    ((nativeLine row).prefixAt 32).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  factRecorded := ack6 row
  factWriter := rfl
  factSeg := rfl
  factEnd := rfl
  factMatchesAcceptances := fun k _ => congrFun (counted (batch6 row)).symm k

theorem prior3 : PacketRun hash [] ((states row 12).log 1) 0 1 [batch1 row] :=
  .append (batch1 row) .start (show 0 < 1 by decide) rfl rfl

theorem prior6 : PacketRun hash [] ((states row 22).log 1) 0 3 [batch3 row, batch1 row] :=
  .append (batch3 row) (.append (batch1 row) .start (show 0 < 1 by decide) rfl rfl)
    (show 1 < 3 by decide) rfl rfl

open _root_.Logkeeper.WriterPipeline (observe)

/-- Two distinct local histories before fact3. These are transition
indices, independent of any keeper timestamp embedded in the WAL. -/
theorem voter_times3 :
    let sync := ((nativeLine row).prefixAt 15).sync
    sync ⟨1, 1, [row 1]⟩ 1 = some 6 ∧
    sync ⟨1, 2, [row 2, row 1]⟩ 1 = some 11 ∧
    sync ⟨1, 3, (batch3 row).chain⟩ 1 = some 12 ∧
    sync ⟨1, 1, [row 1]⟩ 2 = some 7 ∧
    sync ⟨1, 2, [row 2, row 1]⟩ 2 = some 13 ∧
    sync ⟨1, 3, (batch3 row).chain⟩ 2 = some 14 := by
  obtain ⟨left, right⟩ := native_reports_three row
  exact ⟨heldTicket row (cut := 15) (k := 1) (p := 1) (show 6 < 33 by decide)
      (by decide) rfl (Nat.le_refl 1) (Nat.lt_succ_self 0) (Nat.le_refl 1) rfl,
    heldTicket row (cut := 15) (k := 1) (p := 2) (show 11 < 33 by decide)
      (by decide) rfl (Nat.le_succ 1) (Nat.lt_succ_self 1) (Nat.le_refl 2) rfl, left,
    heldTicket row (cut := 15) (k := 2) (p := 1) (show 7 < 33 by decide)
      (by decide) rfl (Nat.le_refl 1) (Nat.lt_succ_self 0) (Nat.le_refl 1) rfl,
    heldTicket row (cut := 15) (k := 2) (p := 2) (show 13 < 33 by decide)
      (by decide) rfl (Nat.le_succ 1) (Nat.lt_succ_self 1) (Nat.le_refl 2) rfl, right⟩

/-- Every counted stamp has its own predecessor and interior member
strictly before its stamped tip, even after trim and later appends. -/
theorem voter_coverage3 {n : Nat} (cut : 15 ≤ n)
    (a : SignedAcceptance (List R)) (ha : a ∈ reports (batch3 row)) :
    let sync := ((nativeLine row).prefixAt n).sync
    a.keeper ∈ genesis.members ∧ fact3.A a.keeper = true ∧
    a.accepted = 3 ∧ a.chain = (batch3 row).chain ∧
    ∃ prior member tip, prior < member ∧ member < tip ∧ tip < fact3.time ∧
      sync ⟨1, 1, (batch3 row).previous⟩ a.keeper = some prior ∧
      sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some member ∧
      sync ⟨1, a.accepted, a.chain⟩ a.keeper = some tip := by
  have keep := (((nativeLine row).interval cut).syncExtends inj
    ((nativeLine row).prefixAt 15).rooted.syncTrace).keepsSync
  obtain ⟨a1, a2, a3, b1, b2, b3⟩ := voter_times3 row
  simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
  rcases ha with rfl | rfl
  · exact ⟨List.mem_cons_self, rfl, rfl, rfl, 6, 11, 12, by decide, by decide,
      show 12 < 15 by decide, keep _ _ _ a1, keep _ _ _ a2, keep _ _ _ a3⟩
  · exact ⟨List.mem_cons_of_mem _ List.mem_cons_self, rfl, rfl, rfl, 7, 13, 14,
      by decide, by decide, show 14 < 15 by decide, keep _ _ _ b1, keep _ _ _ b2, keep _ _ _ b3⟩

/-- Both keeper reports cross their own WAL boundary.
The writer receiver can still disappear after the very same commit. -/
def Reported3 (encode : Nat → SignedAcceptance (List R) → List UInt8) : Prop :=
  let b := batch3 row
  let flight := Receipt.pairFlight (stamp b 1) (stamp b 2) encode
  Quorum genesis.members fact3.A ∧ Committed (states row 12) 1 2 ∧
  (∀ a ∈ reports b, ∃ t,
    ((line row).prefixAt 12).sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some t ∧
    t < fact3.time ∧ Receipt.ReportOrigin 1 (encode 1 a) (flight a.keeper)
      a.keeper a.keeper true (fun k => (k, k)) a.keeper) ∧
  observe false (some .committed) = none ∧ observe true none = some .unknown ∧
  observe true (some .committed) = some .committed

/-- Apply the producer before the writer step.
The two accept transitions supply the exact stamped tips in this symbolic run.
An encoder here labels the pushes, without claiming native decoding or authenticity. -/
theorem reported3 (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    Reported3 row encode := by
  let cut := (votes3 row).b
  let b := batch3 row
  let left := stamp b 1
  let right := stamp b 2
  have sent := Receipt.pair_reports left right encode rfl rfl
  have released : ∀ a ∈ reports b,
      ∃ t, cut.sync ⟨1, a.accepted, a.chain⟩ a.keeper = some t := by
    intro a ha
    obtain ⟨_, _, _, _, _, _, tip, _, _, _, _, _, ticket⟩ :=
      voter_coverage3 row (Nat.le_refl 15) a ha
    exact ⟨tip, ticket⟩
  obtain ⟨_, _, ev, quorum, _, synced⟩ :=
    VerifiedBatch.reported_member (s := cut.s) (clock := Int.ofNat) (checked3 row)
      inj (batchHashed _ _ _ _) cut.wf cut.run.syncTrace (fun _ _ h => Int.ofNat_le.mpr h) (show 1 ≤ 3 by decide)
      (fun _ k => k) (fun a => a.keeper) (fun k => (k, k)) encode
      (Receipt.pairFlight left right encode) (fun _ => true) sent
      (fun a ha _ _ _ _ => released a ha) 0 (show 0 < 2 by decide)
  obtain ⟨committed, cancelled, interrupted, delivered⟩ :=
    ev.lost_receiver inj 0 (show 0 < 2 by decide)
  have same : recordBatch cut.s (expectation b) (reports b) = states row 12 := by
    unfold recordBatch writerFact
    rw [counted]
    rfl
  rw [same] at committed
  rw [counted] at quorum
  exact ⟨quorum, committed, synced, cancelled, interrupted, delivered⟩

/-- The selected keeper comes from the actual stamped list. Count lost
identities on this genesis, including a loss outside the voting pair.
The original writer receiver may disappear at the same fact. -/
theorem surviving_report (lost : Nat → Bool) (budget : genesis.members.countP lost ≤ 1) :
    ∃ a ∈ reports (batch3 row), lost a.keeper = false ∧
      fact3 ∈ (native row 16).facts ∧ observe false (some .committed) = none ∧
      a.accepted = 3 ∧ a.chain = (batch3 row).chain ∧
      let sync := ((nativeLine row).prefixAt 16).sync
      ∃ prior member tip, prior < member ∧ member < tip ∧ tip < fact3.time ∧
        sync ⟨1, 1, (batch3 row).previous⟩ a.keeper = some prior ∧
        sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some member ∧
        sync ⟨1, a.accepted, a.chain⟩ a.keeper = some tip := by
  have quorum := majority
  unfold Quorum at quorum
  change 3 < 2 * genesis.members.countP votes at quorum
  have fewer : genesis.members.countP lost < genesis.members.countP votes := by omega
  obtain ⟨k, _, yes, live⟩ := AcknowledgedPrefix.survivor fewer
  rw [← counted (batch3 row)] at yes
  have mem : k ∈ (reports (batch3 row)).map SignedAcceptance.keeper := of_decide_eq_true yes
  obtain ⟨a, ha, eq⟩ := List.mem_map.mp mem
  obtain ⟨_, _, endAt, chain, times⟩ :=
    voter_coverage3 row (n := 16) (by decide) a ha
  have ack : fact3 ∈ (native row 16).facts := by rw [native_three]; exact ack3 row
  exact ⟨a, ha, by rw [eq]; exact live, ack, rfl, endAt, chain, times⟩

/-- Neither the claim alone nor the interior member can be the end of
a subsequent fence. The extending run supplies persistence of fact3. -/
theorem acknowledged_floor {s : Sys Nat Nat R Nat} {wf : WriterFaithfulTenure s}
    {st : AppendOp (List R) → Nat → Option Nat} {F : Nat → Bool} {last : Nat}
    (run : HistoryRunSteps hash [] (states row 0) ((line row).prefixAt 0).tenure
      ((line row).prefixAt 0).sync s wf st) (cert : Cert s 1 F last) : 3 ≤ last := by
  have trace := ((line row).prefixAt 0).rooted.syncTrace
  have fact := (run.syncExtends inj trace).keepsFacts fact3 (ack3 row)
  exact AcknowledgedPrefix.cert_floor inj (run.steps.reachable trace.reachable) fact cert

/-- Beyond the budget, even retaining a genesis member need not retain
a single counted opening. This says nothing about uncounted copies. -/
theorem both_voters_lost :
    genesis.members.countP votes = 2 ∧ votes 3 = false ∧
    ∀ a ∈ reports (batch3 row), votes a.keeper = true := by
  refine ⟨by decide, rfl, ?_⟩
  intro a ha
  simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
  rcases ha with rfl | rfl <;> rfl

section OrdinaryPacket

open _root_.Logkeeper.WalPrefix _root_.Logkeeper.Keeper.DoubleBuffer

/-- The selected ordinary opening. The framing checks alone cannot
authenticate the seal or open the ciphertext. -/
structure PacketPort (row : Nat → R) (p : Ordinary) (c : Codec) where
  valid : p.Valid c
  segment : p.segment = 1
  generation : c.generation = 1
  unpacked : c.writePacked = false
  fits : 36 + (p.body c).length ≤ c.extent
  read : _root_.Logkeeper.Plain.Stored (List UInt8) (List UInt8) → Option R
  left : read p.left = some (row 2)
  right : read p.right = some (row 3)
  authenticate : Nat → List UInt8 → Option (BatchSeal (List R))
  sealOpened : authenticate p.segment p.sealBytes = some (batch3 row)

/-- Inputs of the two aligned writes. The serializer can be partial.
Only the two issued messages and the signed batch need to be in its domain.
The digest and payload interpretations remain external X-1 boundaries.
Digest resolution compares the signed history and cannot supply cold rows. -/
structure PacketInput (row : Nat → R) where
  payload : Ordinary.Payload R
  seals : _root_.Logkeeper.Plain.Payload.SealPort (List R)
  signature : Nat
  sequence : Nat
  timeBits : Nat
  genesisBytes : List UInt8
  genesisId : List UInt8 → Option Nat
  leftEncoded : (payload.encode (row 2)).isSome = true
  rightEncoded : (payload.encode (row 3)).isSome = true
  issued : seals.Signed 1 (batch3 row) signature
  sequenceFits : 0 < sequence ∧ sequence < 256 ^ 8
  timeFits : timeBits < 256 ^ 8
  identified : genesisId genesisBytes = some 1

namespace PacketInput

variable {row} (input : PacketInput row)

/-- Choose a stable plain opening with room for one maximal body after
the file and ticket headers. This constructs a model extent only. -/
def codec : Codec := ⟨1, 36 + 268435456, 36 + 268435456, 1, false, input.genesisId⟩

def packet : Ordinary :=
  input.payload.packet (row 2) (row 3) 1 (input.seals.wire (batch3 row))
    input.signature input.sequence input.timeBits input.genesisBytes

def port (limit : (input.packet.body input.codec).length ≤ 268435456) :
    PacketPort row input.packet input.codec where
  valid := input.payload.valid (row 2) (row 3) (input.seals.wire (batch3 row))
    input.signature input.sequence input.timeBits input.genesisBytes (c := input.codec)
    input.leftEncoded input.rightEncoded (by change 1 < 256 ^ 16; decide) rfl rfl
    input.sequenceFits input.timeFits input.identified limit
  segment := rfl
  generation := rfl
  unpacked := rfl
  fits := Nat.add_le_add_left limit 36
  read := input.payload.read 1
  left := input.payload.left (row 2) (row 3) 1 (input.seals.wire (batch3 row))
    input.signature input.sequence input.timeBits input.genesisBytes input.leftEncoded
  right := input.payload.right (row 2) (row 3) 1 (input.seals.wire (batch3 row))
    input.signature input.sequence input.timeBits input.genesisBytes input.rightEncoded
  authenticate := input.seals.authenticate
  sealOpened := input.seals.opened (batch3 row) input.signature input.issued rfl rfl rfl

end PacketInput

variable {p : Ordinary} {c : Codec}

/-- The two cuts index observations, not the writer clock or a caller schedule.
The later trim and suffix extend the very same sync map. -/
theorem packet_steps :
    HistoryRunSteps hash [] (states row 12) ((line row).prefixAt 12).tenure
      ((line row).prefixAt 12).sync (states row 22) ((line row).prefixAt 22).tenure
      ((line row).prefixAt 22).sync :=
  (later row).steps

/-- This schedule aligns both keepers’ local advance fields on distinct openings.
The list in the seal chain runs backwards, the decoded records run forwards. -/
def Recorded3 (port : PacketPort row p c) : Prop :=
  Reported3 row (fun _ _ => p.body c) ∧
  fact3 ∈ (states row 22).facts ∧
  ∀ a ∈ reports (batch3 row),
    let g := Receipt.pairFlight (stamp (batch3 row) 1) (stamp (batch3 row) 2)
      (fun _ _ => p.body c) a.keeper
    (a.keeper = 1 ∨ a.keeper = 2) ∧ a.accepted = 3 ∧ a.chain = [row 3, row 2, row 1] ∧
    g.origin = a.keeper ∧ g.generation = c.generation ∧
    ∃ t disk,
      ((line row).prefixAt 12).sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some t ∧
      ((line row).prefixAt 22).sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some t ∧
      t < fact3.time ∧ Positioned c.writePacked g 24 (36 + (p.body c).length) (g.image c 24) disk ∧
      Encoded c disk 24 (p.body c) ∧ changeAt disk 24 = p.change ∧
      port.authenticate 1 p.sealBytes = some (batch3 row) ∧
      (Ordinary.members c (slice disk 36 (p.body c).length)).map
        (fun records => records.map fun r => (r.position, port.read r)) =
        some [(2, some (row 2)), (3, some (row 3))]

theorem recorded3 (port : PacketPort row p c) : Recorded3 row port := by
  have logical := reported3 row (fun _ _ => p.body c)
  have retained := (packet_steps row).syncExtends inj ((line row).prefixAt 12).rooted.syncTrace
  refine ⟨logical, retained.keepsFacts fact3 (ack3 row), ?_⟩
  intro a ha
  obtain ⟨t, sync, early, _⟩ := logical.2.2.1 a ha
  obtain ⟨_, generation, owner, disk, issued, encoded, change, decoded⟩ :=
    Receipt.ordinary_pair (stamp (batch3 row) 1) (stamp (batch3 row) 2) rfl rfl
      port.valid port.segment port.generation port.unpacked port.fits a ha
  have metadata : (a.keeper = 1 ∨ a.keeper = 2) ∧ a.accepted = 3 ∧
      a.chain = [row 3, row 2, row 1] := by
    simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
    rcases ha with rfl | rfl
    · exact ⟨Or.inl rfl, rfl, rfl⟩
    · exact ⟨Or.inr rfl, rfl, rfl⟩
  refine ⟨metadata.1, metadata.2.1, metadata.2.2, owner, generation, t, disk, sync,
    retained.keepsSync _ _ _ sync, early, issued, encoded, change, ?_, ?_⟩
  · rw [← port.segment]
    exact port.sealOpened
  · rw [decoded]
    simp only [Option.map_some, List.map_cons, List.map_nil, port.valid.leftPos,
      port.valid.rightPos, port.left, port.right]

/-- An empty push can label both logical returns, but cannot be the stored body
of even one decodable WAL frame. -/
theorem empty_report :
    Reported3 row (fun _ _ => []) ∧ ∀ codec : Codec, ¬ Encodable codec [] := by
  refine ⟨reported3 row (fun _ _ => []), ?_⟩
  rintro codec ⟨change, eq, positive, _⟩
  have len := congrArg List.length eq
  unfold stored at len
  split at len <;> simp only [List.length_nil, List.length_append] at len <;> omega

/-- A fixed decoder cannot attach the same WAL body to two different members
at offset zero, even when both batches have the same endpoints. -/
theorem same_body_member {other : Nat → R} {q : Ordinary}
    (a : PacketPort row p c) (b : PacketPort other q c)
    (reader : a.read = b.read) (same : p.body c = q.body c) : row 2 = other 2 := by
  have decoded := Ordinary.roundtrip a.valid
  rw [same, Ordinary.roundtrip b.valid] at decoded
  have left := (List.cons.inj (Option.some.inj decoded)).1
  have opened := a.left
  rw [reader, ← left, b.left] at opened
  exact (Option.some.inj opened).symm

end OrdinaryPacket

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Keeper.Checkpoint
  _root_.Logkeeper.Ideal.WalNamespace _root_.Logkeeper.Ideal.WalRestart
  _root_.Logkeeper.WalPrefix in
/-- Keep the reporting queue and ticket under the same existential.
A selected manifest can consume that ticket through the checkpoint or read it from a retained file.
The physical projection of the completed groups into this file remains an input. -/
theorem Reported3.selected {encode : Nat → SignedAcceptance (List R) → List UInt8}
    (reported : Reported3 row encode) {a : SignedAcceptance (List R)}
    (voter : a ∈ reports (batch3 row)) :
    let b := batch3 row
    let g := Receipt.pairFlight (stamp b 1) (stamp b 2) encode a.keeper
    let sent := encode 1 a
    ∃ (t : Nat) (q : Queue) (i : Nat),
      ((line row).prefixAt 12).sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some t ∧ t < fact3.time ∧
      q.origin = a.keeper ∧ q.durable ≤ i ∧ g.visible[i - q.durable]? = some sent ∧
      let out := q.finishFlight g
      Receipt.Ordered 1 sent i out ∧ i + 1 ≤ out.durable ∧
      ∀ {State : Type} (f : Segment State) {initialEnd : Nat} {prior : List Nat},
        Frames (readTicket f.codec f.old) 24 prior initialEnd →
        f.cut = frameEnd initialEnd (Receipt.bodies out 0) (out.durable - 0) →
        f.cut ≤ f.codec.extent →
        f.synced = ticketNotes f.codec prior (Receipt.bodies out 0) (out.durable - 0) →
        Receipt.Writes out 0 initialEnd f.codec f.old →
        ∀ {files directory : List (Segment State)}, f ∈ files →
          files.Pairwise (fun x y => x.codec.generation < y.codec.generation) →
          ∀ {base : NamedCut} {visible readback : Option NamedCut} {barrier : ParentResult},
            stabilized visible barrier readback = some base →
            retained base.bounds.1 directory = retained base.bounds.1 files →
            protectedWrites (retained base.bounds.1 files) →
            ∀ {isFloor : Nat → Bool} {rootEnd : Nat × Nat} {heads : List SelectedHead}
              {priorRepair : Option (NamedCut × Nat × Nat)}
              {returned : Option (NamedCut × (Nat × Nat) × List SelectedHead)} {opened : List Nat},
              reopenSelected isFloor base rootEnd heads priorRepair returned directory = some opened →
              barrier = .returned ∧ rootEnd.2 = base.predecessorEnd ∧
              ((f ∈ covered base.bounds.1 files ∧ (installedBodies f)[prior.length + i]? = some sent) ∨
               (f ∈ retained base.bounds.1 directory ∧
                 Receipt.bodyAt f.codec f.disk (prior.length + i) 24 = some sent)) := by
  intro b g sent
  obtain ⟨t, sync, early, q, i, push, active, moved, countedVote, owns⟩ :=
    reported.2.2.1 a voter
  obtain ⟨staged, _, _, _, body, got⟩ := push.reported_member active moved countedVote
  have ordered := push.later (finish_step (b := g) staged active moved)
  have released : i + 1 ≤ (q.finishFlight g).durable := by
    unfold learned at got
    split at got
    · rename_i h
      exact ((_root_.Logkeeper.Keeper.GroupCommit.reply_iff_release
        (reach_inv ordered.position.1).durable_le).mp h.2).2.2.1
    · contradiction
  refine ⟨t, q, i, sync, early, (Prod.mk.inj owns).1,
    (Receipt.reports_iff.mp countedVote).2.1, body, ordered, released, ?_⟩
  intro State f initialEnd prior earlier cut extent notes writes files directory member sorted
    base visible readback barrier pin names protectedFiles isFloor rootEnd heads priorRepair
    returned opened ok
  obtain ⟨parent, link, _, _, located⟩ := Receipt.Ordered.selected_member f
    (seg := 1) (sent := sent) (q := q.finishFlight g) (priorTickets := 0) (n := i)
    (by rw [Nat.zero_add]; exact ordered)
    earlier cut extent notes writes (by rw [Nat.zero_add]; exact released)
    member sorted pin names protectedFiles ok
  exact ⟨parent, link, located⟩

namespace PacketInput

open _root_.Logkeeper.Keeper.DoubleBuffer _root_.Logkeeper.Keeper.Checkpoint
  _root_.Logkeeper.Ideal.WalNamespace _root_.Logkeeper.Ideal.WalRestart
  _root_.Logkeeper.WalPrefix

variable {row} (input : PacketInput row)

/-- Read the selected ticket with the sending decoder.
A second valid interpretation must agree even on fields omitted by members. -/
def Identifies (ticket : Option (List UInt8)) : Prop :=
  ticket = some (input.packet.body input.codec) ∧
  (ticket.bind (Ordinary.members input.codec)).map
    (fun records => records.map fun r => (r.position, input.payload.read 1 r)) =
      some [(2, some (row 2)), (3, some (row 3))] ∧
  ∀ (other : Ordinary) (first : Nat), other.ValidAt input.codec first →
    ticket = some (other.body input.codec) → other = input.packet ∧
      input.seals.authenticate other.segment other.sealBytes = some (batch3 row)

theorem identifies (limit : (input.packet.body input.codec).length ≤ 268435456)
    {ticket : Option (List UInt8)} (hit : ticket = some (input.packet.body input.codec)) :
    input.Identifies ticket := by
  let port := input.port limit
  refine ⟨hit, ?_, ?_⟩
  · rw [hit, Option.bind_some, Ordinary.roundtrip port.valid]
    change some [(input.packet.left.position, port.read input.packet.left),
      (input.packet.right.position, port.read input.packet.right)] = _
    rw [port.valid.leftPos, port.valid.rightPos, port.left, port.right]
  · intro other first valid read
    have eq := Ordinary.body_injective valid port.valid (Option.some.inj (read.symm.trans hit))
    refine ⟨eq, ?_⟩
    rw [eq]
    exact port.sealOpened

/-- A new release puts this flight at the head of the receipt list.
The pinned name in Writes then determines the file generation. -/
theorem released_generation {q : Queue} {g : Flight} {initialEnd : Nat} {c : Codec} {old : Bytes}
    (advanced : q.durable < (q.finishFlight g).durable)
    (writes : Receipt.Writes (q.finishFlight g) 0 initialEnd c old) :
    c.generation = g.generation := by
  obtain ⟨_, pinned, groups⟩ := writes
  cases frontier : q.frontier with
  | none => simp [Queue.finishFlight, frontier] at advanced
  | some cut =>
    simp only [Queue.finishFlight, frontier] at advanced groups
    split at advanced
    · rename_i ok
      simp only [ok] at groups
      have positive : 0 < cut := Nat.lt_of_le_of_lt (Nat.zero_le _) advanced
      have name := (groups q.durable cut g (List.mem_cons_self ..) positive).1
      exact (Prod.mk.inj (Option.some.inj (name.symm.trans ok.2.2.1))).1
    · exact (Nat.lt_irrefl _ advanced).elim

/-- The selected queue ordinal belongs to the reporting keeper.
The file mapping at that ordinal determines the generation.
Covered bytes are historical checkpoint inputs, not a read after deletion. -/
theorem selected (limit : (input.packet.body input.codec).length ≤ 268435456)
    {a : SignedAcceptance (List R)} (voter : a ∈ reports (batch3 row)) :
    let sent := input.packet.body input.codec
    let b := batch3 row
    let g := Receipt.pairFlight (stamp b 1) (stamp b 2) (fun _ _ => sent) a.keeper
    ∃ (t : Nat) (q : Queue) (i : Nat),
      ((line row).prefixAt 12).sync ⟨1, 2, [row 2, row 1]⟩ a.keeper = some t ∧ t < fact3.time ∧
      q.origin = a.keeper ∧ g.origin = q.origin ∧ g.generation = input.codec.generation ∧
      q.durable ≤ i ∧ g.visible[i - q.durable]? = some sent ∧
      let out := q.finishFlight g
      Receipt.Ordered 1 sent i out ∧ i + 1 ≤ out.durable ∧
      ∀ {State : Type} (f : Segment State) {initialEnd : Nat} {prior : List Nat},
        Frames (readTicket f.codec f.old) 24 prior initialEnd →
        f.cut = frameEnd initialEnd (Receipt.bodies out 0) (out.durable - 0) →
        f.cut ≤ f.codec.extent →
        f.synced = ticketNotes f.codec prior (Receipt.bodies out 0) (out.durable - 0) →
        Receipt.Writes out 0 initialEnd f.codec f.old →
        ∀ {files directory : List (Segment State)}, f ∈ files →
          files.Pairwise (fun x y => x.codec.generation < y.codec.generation) →
          ∀ {base : NamedCut} {visible readback : Option NamedCut} {barrier : ParentResult},
            stabilized visible barrier readback = some base →
            retained base.bounds.1 directory = retained base.bounds.1 files →
            protectedWrites (retained base.bounds.1 files) →
            ∀ {isFloor : Nat → Bool} {rootEnd : Nat × Nat} {heads : List SelectedHead}
              {priorRepair : Option (NamedCut × Nat × Nat)}
              {returned : Option (NamedCut × (Nat × Nat) × List SelectedHead)} {opened : List Nat},
              reopenSelected isFloor base rootEnd heads priorRepair returned directory = some opened →
              barrier = .returned ∧ rootEnd.2 = base.predecessorEnd ∧
              f.codec.generation = input.codec.generation ∧
              ((input.codec.generation ≤ base.bounds.1 ∧ f ∈ covered base.bounds.1 files ∧
                input.Identifies ((installedBodies f)[prior.length + i]?)) ∨
               (base.bounds.1 < input.codec.generation ∧ f ∈ retained base.bounds.1 directory ∧
                input.Identifies (Receipt.bodyAt f.codec f.disk (prior.length + i) 24))) := by
  intro sent b g
  have recorded := recorded3 row (input.port limit)
  obtain ⟨_, _, _, owner, generation, _⟩ := recorded.2.2 a voter
  obtain ⟨t, q, i, sync, early, origin, le, visibleBody, ordered, released, locate⟩ :=
    Reported3.selected row recorded.1 voter
  refine ⟨t, q, i, sync, early, origin, owner.trans origin.symm, generation,
    le, visibleBody, ordered, released, ?_⟩
  intro State f initialEnd prior earlier cut extent notes writes files directory
    member sorted base visible readback barrier pin names protectedFiles isFloor rootEnd heads
    priorRepair returned opened ok
  obtain ⟨parent, link, located⟩ := locate f earlier cut extent notes writes member sorted
    pin names protectedFiles ok
  have advanced : q.durable < (q.finishFlight g).durable :=
    Nat.lt_of_le_of_lt le released
  have same : f.codec.generation = input.codec.generation :=
    (released_generation advanced writes).trans generation
  refine ⟨parent, link, same, ?_⟩
  rcases located with ⟨coveredFile, hit⟩ | ⟨retainedFile, hit⟩
  · have bound : f.codec.generation ≤ base.bounds.1 :=
      of_decide_eq_true (List.mem_filter.mp coveredFile).2
    exact Or.inl ⟨same ▸ bound, coveredFile, input.identifies limit hit⟩
  · have bound : base.bounds.1 < f.codec.generation :=
      of_decide_eq_true (List.mem_filter.mp retainedFile).2
    exact Or.inr ⟨same ▸ bound, retainedFile, input.identifies limit hit⟩

/-- Use the caller's positioned image, for example one with an independently
validated file header. Only the returned frame interval is forced to agree
with the constructed image. No assumption of equal headers is needed. -/
theorem positioned_pair (limit : (input.packet.body input.codec).length ≤ 268435456)
    {a : SignedAcceptance (List R)} (voter : a ∈ reports (batch3 row)) :
    let sent := input.packet.body input.codec
    let b := batch3 row
    let g := Receipt.pairFlight (stamp b 1) (stamp b 2) (fun _ _ => sent) a.keeper
    ∀ old disk, Positioned input.codec.writePacked g 24 (36 + sent.length)
        (g.image input.codec 24) old → PowerLoss old disk g.protectedEnd →
      Encoded input.codec disk 24 sent ∧
      input.payload.reader.ticket input.codec disk 24 = some ((2, row 2), (3, row 3)) ∧
      input.Identifies (some (slice disk 36 sent.length)) := by
  intro sent b g old disk placed power
  let port := input.port limit
  have recorded := recorded3 row port
  obtain ⟨_, _, _, _, _, _, original, _, _, _, issued, enc, _⟩ := recorded.2.2 a voter
  obtain ⟨_, _, _, report⟩ := recorded.1.2.2.1 a voter
  obtain ⟨_, _, _, _, _, _, _, barriers, _⟩ := report.opening
  have here : Encoded input.codec old 24 sent := enc.transfer fun k lo hi =>
    (placed.bytes barriers.2.1 k lo hi).trans (issued.bytes barriers.2.1 k lo hi).symm
  have recovered := (AcknowledgedPrefix.protected_frame report placed here power).2
  exact ⟨recovered, input.payload.ticket (row 2) (row 3) 1 (input.seals.wire b)
    input.signature input.sequence input.timeBits input.genesisBytes input.leftEncoded
    input.rightEncoded port.valid recovered port.fits,
    input.identifies limit (congrArg some recovered.bytes)⟩

/-- Before the next checkpoint, read the selected reporting store's own
ordinary frame. The cut is computed by its completion, not supplied by
the reader. X-3 covers the same unchanged allocation. The readable
extent and X-1 opening are those of this packet input. -/
theorem surviving_pair (limit : (input.packet.body input.codec).length ≤ 268435456)
    (lost : Nat → Bool) (budget : genesis.members.countP lost ≤ 1) :
    ∃ a ∈ reports (batch3 row), lost a.keeper = false ∧
      let sent := input.packet.body input.codec
      let b := batch3 row
      let g := Receipt.pairFlight (stamp b 1) (stamp b 2) (fun _ _ => sent) a.keeper
      Receipt.ReportOrigin 1 sent g a.keeper a.keeper true (fun k => (k,k)) a.keeper ∧
      g.origin = a.keeper ∧ g.generation = input.codec.generation ∧
      ∃ old, Positioned input.codec.writePacked g 24 (36 + sent.length)
          (g.image input.codec 24) old ∧
        ∀ disk, PowerLoss old disk g.protectedEnd →
          Encoded input.codec disk 24 sent ∧
          input.payload.reader.ticket input.codec disk 24 = some ((2, row 2), (3, row 3)) ∧
          input.Identifies (some (slice disk 36 sent.length)) := by
  obtain ⟨a, ha, live, _⟩ := surviving_report row lost budget
  refine ⟨a, ha, live, ?_⟩
  intro sent b g
  have recorded := recorded3 row (input.port limit)
  obtain ⟨_, _, _, owner, generation, _, old, _, _, _, placed, _⟩ := recorded.2.2 a ha
  obtain ⟨_, _, _, report⟩ := recorded.1.2.2.1 a ha
  exact ⟨report, owner, generation, old, placed,
    fun disk power => input.positioned_pair limit ha old disk placed power⟩

end PacketInput

end Packets

/-- The later observation can still select the old writer occurrence.
The keeper state alone cannot distinguish a lost reply from a late poll. -/
theorem late_writer {t : Nat} (late : 15 ≤ t) :
    (states row t).facts[0]? = some fact6 ∧ (states row t).facts[1]? = some fact3 ∧
    ∃ a b, Reachable hash [] a ∧ Step hash [] a b ∧ Steps hash [] b (states row t) ∧
      b.facts = fact6 :: a.facts ∧ a.now = 32 ∧ Quorum genesis.members fact6.A := by
  rw [stable row late]
  obtain ⟨a, b, _, _, reach, step, tail, added, time, _⟩ :=
    writer_origin ((line row).prefixAt 15).rooted.syncTrace.reachable (ack6 row) rfl
  exact ⟨rfl, rfl, a, b, reach, step, tail, added, time.symm, majority⟩

/-- On the option-frame alphabet used by the caller, a decoded borrowed
suffix gives each indexed physical digest. No lookup by digest is used. -/
theorem sentSlots {V W M C D X : Type}
    {H : ChainHash D (Option (Core.Framed V))} {d0 : D} {key : W → Nat}
    {a : Sys Nat W (Option (Core.Framed V)) X}
    (origin : Log.Logkeeper.Prefix H d0 key a)
    {plainHash : _root_.Logkeeper.Plain.HashInput C D → D}
    {sealPayload : Nat → M → Option (Core.Framed V)}
    {authentic : W → Nat → BatchSeal D → Prop}
    {expected : AppendExpectationModel D} {inputs : List (_root_.Logkeeper.Plain.Input M C)}
    {batch : BatchSeal D} {links packets : List (BatchSeal D)} {acks : List (SignedAcceptance D)}
    {clock : Nat → Int} {fact : Fact Nat}
    (ev : VerifiedAppendEvidence H d0 plainHash sealPayload authentic a
      origin.tenure origin.sync clock expected inputs batch links acks fact)
    (prior : PacketRun H d0 (a.log expected.segment) (ev.gen.base - 1) batch.previousLast packets)
    (index : Fin inputs.length) {frames : List (Core.Framed V)}
    (read : pageFrames basis openFrame batch.previousLast
      ((List.range (batch.last - batch.previousLast)).map fun n =>
        a.log expected.segment (batch.previousLast + n + 1)) = some frames) :
    let p := expected.atPos + index.val
    let sent := (frames.drop (index.val + 1)).map fun frame => frame.stored.digest
    let physical := (List.range (batch.last - batch.previousLast)).map fun n =>
      (a.log fact.seg (batch.previousLast + n + 1)).map fun frame => frame.stored.digest
    p + sent.length = fact.pos ∧ ∀ k (bound : k < sent.length),
      physical[p - (batch.previousLast + 1) + 1 + k]? = some (some sent[k]) := by
  intro p sent physical
  obtain ⟨held, endpoint, _, atSlot⟩ := decodedPacket origin ev prior index basis openFrame read
  refine ⟨endpoint, ?_⟩
  intro k bound
  obtain ⟨frame, opened, _, digestEq⟩ := atSlot k bound
  have raw : a.log expected.segment (p + 1 + k) = some frame := by
    change openFrame (p + 1 + k) (a.log expected.segment (p + 1 + k)) =
      some (basis.coordinates, frame) at opened
    cases h : a.log expected.segment (p + 1 + k) with
    | none => simp [openFrame, h] at opened
    | some f =>
      cases c : coordinates f.stored.digest <;> simp [openFrame, h, c] at opened
      exact congrArg some opened.2
  have lo : batch.previousLast < p := held.2.1
  have endAt : p + sent.length = batch.last := endpoint.trans (ev.sealLast.trans ev.factEnd).symm
  have fits : p - (batch.previousLast + 1) + 1 + k < physical.length := by
    simp only [physical, List.length_map, List.length_range]
    omega
  rw [List.getElem?_eq_getElem fits]
  dsimp only [physical]
  rw [List.getElem_map, List.getElem_range, ev.factSeg,
    show batch.previousLast + (p - (batch.previousLast + 1) + 1 + k) + 1 = p + 1 + k by omega,
    raw]
  exact congrArg some (congrArg some digestEq)

theorem installed3 :
    (root row).evidence.Installed hash [] (states row 0) 3 (root row).chain :=
  .writer 1 (batch3 row)
    ⟨⟨genesis, rfl, show 1 ≤ 3 by decide⟩, rfl,
      .inr ⟨fact3, ack3 row, rfl, rfl, Nat.le_refl _⟩⟩
    (Nat.le_refl _) (fun _ h => by cases h)

def «prefix» : Log.Logkeeper.VerifiedPage hash [] (states row 0) where
  checkpoint := root row
  verified := verified3 row _ rfl rfl (ack3 row) rfl
  after := 0
  records := [row 1, row 2, row 3]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 3 at hi
    have choices : i = 0 ∨ i = 1 ∨ i = 2 := by omega
    rcases choices with rfl | rfl | rfl
    · exact ⟨[], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 2, row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

def suffix : Log.Logkeeper.VerifiedPage hash [] (states row 15) where
  checkpoint := ⟨6, (batch6 row).chain, row, .committed 1 (batch6 row)⟩
  verified := ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, rfl, show 1 ≤ 6 by decide⟩, rfl, .inr ⟨fact6, ack6 row, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by cases h⟩, compared _ _ _ _⟩
  after := 3
  records := [row 4, row 5, row 6]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 3 at hi
    have choices : i = 0 ∨ i = 1 ∨ i = 2 := by omega
    rcases choices with rfl | rfl | rfl
    · exact ⟨(batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨row 4 :: (batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨row 5 :: row 4 :: (batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

theorem trimmed {p : Nat} (hi : p ≤ 3) : ¬ SegmentOpenable (states row 15) 1 p := by
  rintro ⟨_, _, g, hg, k, hk, _, _, floor, _⟩
  have same : genesis = g := Option.some.inj hg
  subst g
  simp [genesis] at hk
  rcases hk with rfl | rfl | rfl <;>
    exact Nat.not_succ_le_self 3 (Nat.le_trans (show 4 ≤ p from floor) hi)

theorem survives {p : Nat} (lo : 3 < p) (hi : p ≤ 6) : SegmentOpenable (states row 15) 1 p :=
  ⟨rfl, ⟨1, rfl⟩, genesis, rfl, 1, by decide, rfl, rfl, lo, hi⟩

/-- Take the same writes after catch-up without retiring the birth reader's input.
The commit clock moves back by exactly the three omitted trim transitions. -/
private def retainedPath : Path (before row) :=
  let w := write (caughtUp row) (row 4) rfl rfl (show 4 ≤ 7 by decide)
  let y := write w (row 5) rfl rfl (show 5 ≤ 7 by decide)
  let z := write y (row 6) rfl rfl (Nat.le_succ 6)
  let i := accept z 1 4 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (show 4 ≤ 6 by decide)
  let j := accept i 1 5 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 5)
  let k := accept j 1 6 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 6)
  let l := accept k 2 4 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (show 4 ≤ 6 by decide)
  let m := accept l 2 5 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_succ 5)
  let n := accept m 2 6 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 6)
  commit n 6 rfl rfl (by decide) (show 3 ≤ 6 by decide) (Nat.le_refl _) (Nat.le_refl _)

private def retainedPoint (t : Nat) := if t < 15 then before row else (retainedPath row).b

def untrimmed (t : Nat) : Sys Nat Nat R Nat := (retainedPoint row t).s

def untrimmedLine : Log.Logkeeper.Timeline hash [] id (untrimmed row) where
  prefixAt t := ⟨(retainedPoint row t).wf, (retainedPoint row t).sync, (retainedPoint row t).run⟩
  adjacent t := by
    change HistoryRunSteps hash [] (retainedPoint row t).s (retainedPoint row t).wf
      (retainedPoint row t).sync (retainedPoint row (t+1)).s (retainedPoint row (t+1)).wf
      (retainedPoint row (t+1)).sync
    unfold retainedPoint
    by_cases early : t+1 < 15
    · rw [ite_eq_left early, ite_eq_left (show t < 15 by omega)]
      exact .refl _ _
    · rw [ite_eq_right early]
      by_cases h : t < 15
      · rw [ite_eq_left h]
        exact (retainedPath row).steps
      · rw [ite_eq_right h]
        exact .refl _ _

def birthPage : Log.Logkeeper.VerifiedPage hash [] (untrimmed row 15) where
  checkpoint := ⟨6, (batch6 row).chain, row, .committed 1 (batch6 row)⟩
  verified := ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, rfl, show 1 ≤ 6 by decide⟩, rfl,
      .inr ⟨⟨1, 6, votes, 29, .writer⟩, List.mem_cons_self, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by cases h⟩, compared _ _ _ _⟩
  after := 0
  records := [row 1, row 2, row 3, row 4, row 5, row 6]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 6 at hi
    have choices : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl
    · exact ⟨[], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 2, row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨(batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨row 4 :: (batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨row 5 :: row 4 :: (batch3 row).chain, row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

theorem birth_records :
    (birthPage row).records = («prefix» row).records ++ (suffix row).records := rfl

theorem birth_open {p : Nat} (lo : 0 < p) (hi : p ≤ 6) :
    SegmentOpenable (untrimmed row 15) 1 p :=
  ⟨rfl, ⟨1, rfl⟩, genesis, rfl, 1, by decide, rfl, rfl, lo, hi⟩

/-- A takeover inheriting six rules out new votes by a fresh majority on
the predecessor, even if its earlier records can still be opened. -/
theorem retained_exclusivity {t : Sys Nat Nat R Nat}
    (run : Steps hash [] (untrimmed row 15) t) (hot : t.head = .hot 2)
    (frontier : t.frontier = 6) :
    ∀ {u}, Steps hash [] t u → (∀ p, Committed u 1 p → p ≤ 6) ∧
      ¬ Writer.Tenure.FreshQuorum u 1 := by
  have reach := ((untrimmedLine row).prefixAt 15).rooted.syncTrace.reachable
  obtain ⟨_, _, bound, future⟩ := Writer.Tenure.displaced inj reach run
    (S := 1) rfl hot (by decide)
  rw [frontier] at bound
  intro u later
  obtain ⟨limit, stopped⟩ := future later
  exact ⟨fun p committed => Nat.le_trans (limit p committed) bound, stopped⟩

theorem birth_separates :
    (birthPage row).checkpoint = (suffix row).checkpoint ∧
    SegmentOpenable (untrimmed row 15) 1 2 ∧ ¬ SegmentOpenable (states row 15) 1 2 :=
  ⟨rfl, birth_open row (by decide) (by decide), trimmed row (by decide)⟩

variable (fresh : R)

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Reserve seven positions at genesis. The first six positions and
their tickets do not depend on the seventh payload. -/
private def extendedPath : Path (before row) :=
  let w := write (retainedPath row) fresh rfl rfl (Nat.le_refl 7)
  let x := accept w 1 7 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 7)
  let y := accept x 2 7 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 7)
  commit y 7 rfl rfl (by decide) (Nat.le_succ 6) (Nat.le_refl _) (Nat.le_refl _)

private def retainedCut (n : Nat) : Point R :=
  if n < 16 then (throughThree row).cut n else (extendedPath row fresh).cut n

private theorem retainedEdge {n : Nat} (h : n < 34) :
    (retainedCut row fresh n).Next (retainedCut row fresh (n+1)) := by
  unfold retainedCut
  by_cases early : n + 1 < 16
  · simp only [show n < 16 by omega, early, ite_true]
    exact (throughThree row).edge n (Nat.zero_le _) (show n < 16 by omega)
  simp only [early, ite_false]
  by_cases last : n < 16
  · simp only [last, ite_true]
    have eq : n = 15 := by omega
    subst n
    exact (throughThree row).edge 15 (Nat.zero_le _) (show 15 < 16 by decide)
  simp only [last, ite_false]
  exact (extendedPath row fresh).edge n (Nat.le_of_not_lt last) h

private theorem retainedDone {n : Nat} (h : 34 ≤ n) : retainedCut row fresh n = (extendedPath row fresh).b := by
  unfold retainedCut
  simp only [show ¬ n < 16 by omega, ite_false]
  exact (extendedPath row fresh).doneAt n h

def continued (n : Nat) : Sys Nat Nat R Nat := (retainedCut row fresh n).s

def continuedLine : Log.Logkeeper.Timeline hash [] id (continued row fresh) where
  prefixAt n := ⟨(retainedCut row fresh n).wf, (retainedCut row fresh n).sync, (retainedCut row fresh n).run⟩
  adjacent n := by
    change HistoryRunSteps hash [] (retainedCut row fresh n).s (retainedCut row fresh n).wf
      (retainedCut row fresh n).sync (retainedCut row fresh (n+1)).s (retainedCut row fresh (n+1)).wf
      (retainedCut row fresh (n+1)).sync
    by_cases h : n < 34
    · exact (HistoryRunSteps.refl _ _).tail (retainedEdge row fresh h)
    rw [retainedDone row fresh (Nat.le_of_not_lt h), retainedDone row fresh (show 34 ≤ n + 1 by omega)]
    exact .refl _ _

theorem continued_step {n : Nat} (h : n < 34) :
    HistoryStep hash [] (continued row fresh n) ((continuedLine row fresh).prefixAt n).tenure
      ((continuedLine row fresh).prefixAt n).sync (continued row fresh (n+1))
      ((continuedLine row fresh).prefixAt (n+1)).tenure ((continuedLine row fresh).prefixAt (n+1)).sync :=
  retainedEdge row fresh h

theorem continued_now {n : Nat} (h : n ≤ 34) : (continued row fresh n).now = n := by
  induction n with
  | zero => rfl
  | succ n ih => exact (continued_step row fresh h).tick.trans (congrArg Nat.succ (ih (by omega)))

theorem continued_early {n : Nat} (h : n ≤ 16) : continued row fresh n = native row n := by
  rcases Nat.lt_or_eq_of_le h with early | rfl
  · simp only [continued, native, retainedCut, nativePoint, early, ite_true]
  · rfl

theorem continued_six : continued row fresh 30 = untrimmed row 15 := rfl

/-- The state before writing seven is independent of every possible
choice for that payload, including at a cut inside an earlier packet. -/
theorem continued_independent (other : R) {n : Nat} (early : n ≤ 30) :
    continued row fresh n = continued row other n := by
  have prior (v : R) : (extendedPath row v).cut n = (retainedPath row).cut n := by
    let w := write (retainedPath row) v rfl rfl (Nat.le_refl 7)
    let x := accept w 1 7 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 7)
    let y := accept x 2 7 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 7)
    calc
      (extendedPath row v).cut n = y.cut n := by
        change (if n ≤ 33 then y.cut n else (extendedPath row v).b) = y.cut n
        simp [show n ≤ 33 by omega]
      _ = x.cut n := by
        change (if n ≤ 32 then x.cut n else y.b) = x.cut n
        simp [show n ≤ 32 by omega]
      _ = w.cut n := by
        change (if n ≤ 31 then w.cut n else x.b) = w.cut n
        simp [show n ≤ 31 by omega]
      _ = (retainedPath row).cut n := by
        change (if n ≤ 30 then (retainedPath row).cut n else w.b) = (retainedPath row).cut n
        simp [early]
  unfold continued retainedCut
  rw [prior fresh, prior other]

private theorem continuedTicket {n k p cut : Nat} {d : List R}
    (h : n < 34) (le : n + 1 ≤ cut)
    (hg : (continued row fresh (n+1)).gen 1 = some genesis) (lo : 1 ≤ p)
    (old : (continued row fresh n).aacc k 1 < p)
    (held : p ≤ (continued row fresh (n+1)).aacc k 1)
    (chain : chainTo hash [] ((continued row fresh (n+1)).log 1) p = d) :
    ((continuedLine row fresh).prefixAt cut).sync ⟨1, p, d⟩ k = some n := by
  subst d
  have crossed := ((continued_step row fresh h).sync_crossing inj
    ((continuedLine row fresh).prefixAt n).rooted.syncTrace hg lo old held).2
  exact (((continuedLine row fresh).interval le).syncExtends inj
    ((continuedLine row fresh).prefixAt (n+1)).rooted.syncTrace).keepsSync _ _ _
      (crossed.trans (congrArg some (continued_now row fresh (Nat.le_of_lt h))))

def retainedFact : Fact Nat := ⟨1, 6, votes, 29, .writer⟩
def seventhFact : Fact Nat := ⟨1, 7, votes, 33, .writer⟩

/-- Both sync tickets already exist at each report input. Even the
second acceptance cannot be used as the writer's observation. -/
theorem continued_report :
    let line := continuedLine row fresh
    let op := AppendOp.mk 1 7 (fresh :: (batch6 row).chain)
    (line.prefixAt 29).sync ⟨1, 6, (batch6 row).chain⟩ 1 = some 25 ∧
    (line.prefixAt 29).sync ⟨1, 6, (batch6 row).chain⟩ 2 = some 28 ∧
    (continued row fresh 29).facts = [fact3, fact1] ∧
    (continued row fresh 30).facts = [retainedFact, fact3, fact1] ∧
    (continued row fresh 31).log 1 7 = fresh ∧
    (line.prefixAt 33).sync op 1 = some 31 ∧ (line.prefixAt 33).sync op 2 = some 32 ∧
    (continued row fresh 33).facts = [retainedFact, fact3, fact1] ∧
    (continued row fresh 34).facts = [seventhFact, retainedFact, fact3, fact1] ∧
    (continued row fresh 34).wcommit 1 = 7 :=
  ⟨continuedTicket row fresh (n := 25) (by decide) (by decide) rfl (by decide)
      (show 5 < 6 by decide) (Nat.le_refl 6) rfl,
   continuedTicket row fresh (n := 28) (by decide) (by decide) rfl (by decide)
      (show 5 < 6 by decide) (Nat.le_refl 6) rfl,
   rfl, rfl, rfl,
   continuedTicket row fresh (n := 31) (by decide) (by decide) rfl (by decide)
      (show 6 < 7 by decide) (Nat.le_refl 7) rfl,
   continuedTicket row fresh (n := 32) (by decide) (by decide) rfl (by decide)
      (show 6 < 7 by decide) (Nat.le_refl 7) rfl,
   rfl, rfl, rfl⟩

/-- In contrast, if the original seventh write succeeded, any later
effective local write at seven is that same segment and payload.
This statement compares ordered cuts, never independent continuations. -/
theorem seventh_binding {t : Sys Nat Nat R Nat} {S i : Nat} {g : Genesis Nat Nat}
    (run : Steps hash [] (continued row fresh 34) t) (installed : t.installed S = some i)
    (gen : t.gen S = some g) (localPos : g.base ≤ 7) (effective : Committed t S 7) :
    S = 1 ∧ g.writer = 1 ∧ t.log S 7 = fresh := by
  have reach := ((continuedLine row fresh).prefixAt 34).rooted.syncTrace.reachable
  have fact : seventhFact ∈ (continued row fresh 34).facts := List.mem_cons_self
  have commit : Committed (continued row fresh 34) 1 7 :=
    (reachable_inv inj reach).fact_committed fact
  obtain ⟨same, owner, record⟩ := Writer.Tenure.unique_append inj reach run
    (i := 4) (g := genesis) (S := 1) rfl installed rfl gen (show 1 ≤ 7 by decide)
    localPos commit effective
  exact ⟨same.symm, owner.symm, record.symm⟩

/- The sampled clock belongs to the caller. Each jump below consumes
an actual path, with separate keeper clocks for write, both accepts
and commit. In particular B has not been written at A's reply. -/
namespace Split

open _root_.Logkeeper.Plain (Input merkle)
open _root_.Logkeeper.WriterPipeline (observe)

private def paidVotes : Path (first row).b :=
  let w := write (start (first row).b) (row 2) rfl rfl (show 2 ≤ 7 by decide)
  let x := accept w 1 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 2)
  accept x 2 2 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 2)

private def paid : Path (first row).b :=
  commit (paidVotes row) 2 rfl rfl (by decide) (Nat.le_succ 1) (Nat.le_refl 2) (Nat.le_refl 2)

private def recordedVotes : Path (paid row).b :=
  let w := write (start (paid row).b) (row 3) rfl rfl (show 3 ≤ 7 by decide)
  let x := accept w 1 3 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 3)
  accept x 2 3 rfl (by decide) ⟨rfl, rfl⟩ rfl rfl (Nat.le_refl 3)

private def recorded : Path (paid row).b :=
  commit (recordedVotes row) 3 rfl rfl (by decide) (Nat.le_succ 2) (Nat.le_refl 3) (Nat.le_refl 3)

private def sample (t : Nat) : Point R :=
  if t < 3 then initial row else if t < 8 then (first row).b
  else if t < 12 then (paid row).b else (recorded row).b

def states (t : Nat) : Sys Nat Nat R Nat := (sample row t).s

private theorem adjacent (t : Nat) :
    HistoryRunSteps hash [] (sample row t).s (sample row t).wf (sample row t).sync
      (sample row (t+1)).s (sample row (t+1)).wf (sample row (t+1)).sync := by
  match t with
  | 0 | 1 | 3 | 4 | 5 | 6 | 8 | 9 | 10 => exact .refl _ _
  | 2 => exact (first row).steps
  | 7 => exact (paid row).steps
  | 11 => exact (recorded row).steps
  | n + 12 =>
    unfold sample
    simp only [show ¬ n + 12 < 3 by omega, show ¬ n + 12 < 8 by omega,
      show ¬ n + 12 < 12 by omega, show ¬ n + 12 + 1 < 3 by omega,
      show ¬ n + 12 + 1 < 8 by omega, show ¬ n + 12 + 1 < 12 by omega, ite_false]
    exact .refl _ _

def line : Log.Logkeeper.Timeline hash [] id (states row) where
  prefixAt t := ⟨(sample row t).wf, (sample row t).sync, (sample row t).run⟩
  adjacent := adjacent row

theorem stable {t : Nat} (h : 12 ≤ t) : states row t = states row 13 := by
  unfold states sample
  rw [ite_eq_right (show ¬ t < 3 by omega), ite_eq_right (show ¬ t < 8 by omega), ite_eq_right (Nat.not_lt.mpr h)] <;> rfl

def fact2 : Fact Nat := ⟨1, 2, votes, 12, .writer⟩
def fact3 : Fact Nat := ⟨1, 3, votes, 16, .writer⟩

theorem ack1 : fact1 ∈ (states row 3).facts := List.mem_cons_self
theorem ack2 : fact2 ∈ (states row 9).facts := List.mem_cons_self
theorem ack3 : fact3 ∈ (states row 13).facts := List.mem_cons_self

def batch2 : BatchSeal (List R) := ⟨2, 1, (batch1 row).chain, [row 2, row 1], [row 2], 2⟩
def batch3 : BatchSeal (List R) := ⟨3, 2, (batch2 row).chain, [row 3, row 2, row 1], [row 3], 3⟩
def inputs2 : List (Input R R) := [⟨row 2, row 2⟩]
def inputs3 : List (Input R R) := [⟨row 3, row 3⟩]

def packets := [batch3 row, batch2 row, batch1 row]

def signed (writer segment : Nat) (b : BatchSeal (List R)) : Prop :=
  writer = 1 ∧ segment = 1 ∧ b ∈ packets row

theorem packet_run : PacketRun hash [] ((states row 13).log 1) 0 3 (packets row) :=
  .append (batch3 row) (.append (batch2 row)
    (.append (batch1 row) .start (show 0 < 1 by decide) rfl rfl)
    (Nat.lt_succ_self 1) rfl rfl) (Nat.lt_succ_self 2) rfl rfl

private def checked2 : VerifiedBatch hash plain (fun _ r => r) (signed row)
    (paidVotes row).b.s.gen (expectation (batch2 row)) (inputs2 row) (batch2 row) [] (reports (batch2 row)) :=
  checkedBatch (signed row) (gen := (paidVotes row).b.s.gen) rfl (batch2 row) (inputs2 row)
    ⟨rfl, rfl, List.mem_cons_of_mem _ List.mem_cons_self⟩
    (Nat.lt_succ_self 0) (show 1 ≤ 4096 by decide) rfl (show 2 ≤ 6 by decide)
    (by change [row 2] = merkle plain [[row 2]]; rw [merkle]) rfl

private def checked3 : VerifiedBatch hash plain (fun _ r => r) (signed row)
    (recordedVotes row).b.s.gen (expectation (batch3 row)) (inputs3 row) (batch3 row) [] (reports (batch3 row)) :=
  checkedBatch (signed row) (gen := (recordedVotes row).b.s.gen) rfl (batch3 row) (inputs3 row)
    ⟨rfl, rfl, List.mem_cons_self⟩
    (Nat.lt_succ_self 0) (show 1 ≤ 4096 by decide) rfl (show 3 ≤ 6 by decide)
    (by change [row 3] = merkle plain [[row 3]]; rw [merkle]) rfl

/-- Each vote is obtained from its own crossing. The first ticket
survives the second transition without resampling the first member. -/
private theorem tickets {x y z : Point R} {p : Nat} {d : List R}
    (left : x.Next y) (right : y.Next z)
    (gy : y.s.gen 1 = some genesis) (gz : z.s.gen 1 = some genesis) (lo : 1 ≤ p)
    (l0 : x.s.aacc 1 1 < p) (l1 : p ≤ y.s.aacc 1 1)
    (r0 : y.s.aacc 2 1 < p) (r1 : p ≤ z.s.aacc 2 1)
    (ly : chainTo hash [] (y.s.log 1) p = d) (lz : chainTo hash [] (z.s.log 1) p = d) :
    z.sync ⟨1, p, d⟩ 1 = some x.s.now ∧ z.sync ⟨1, p, d⟩ 2 = some y.s.now := by
  unfold Point.Next at left right
  have one := (left.sync_crossing inj x.run.syncTrace gy lo l0 l1).2
  have two := (right.sync_crossing inj y.run.syncTrace gz lo r0 r1).2
  rw [ly] at one
  rw [lz] at two
  exact ⟨(right.syncExtends inj y.run.syncTrace).keepsSync _ _ _ one, two⟩

private theorem tickets2 :
    (paidVotes row).b.sync ⟨1, 2, (batch2 row).chain⟩ 1 = some 10 ∧
    (paidVotes row).b.sync ⟨1, 2, (batch2 row).chain⟩ 2 = some 11 :=
  tickets (p := 2) (d := (batch2 row).chain)
    ((paidVotes row).edge 10 (Nat.le_succ 9) (show 10 < 12 by decide))
    ((paidVotes row).edge 11 (show 9 ≤ 11 by decide) (Nat.lt_succ_self 11))
    rfl rfl (Nat.le_succ 1) (Nat.lt_succ_self 1) (Nat.le_refl 2)
    (Nat.lt_succ_self 1) (Nat.le_refl 2) rfl rfl

private theorem tickets3 :
    (recordedVotes row).b.sync ⟨1, 3, (batch3 row).chain⟩ 1 = some 14 ∧
    (recordedVotes row).b.sync ⟨1, 3, (batch3 row).chain⟩ 2 = some 15 :=
  tickets (p := 3) (d := (batch3 row).chain)
    ((recordedVotes row).edge 14 (Nat.le_succ 13) (show 14 < 16 by decide))
    ((recordedVotes row).edge 15 (show 13 ≤ 15 by decide) (Nat.lt_succ_self 15))
    rfl rfl (show 1 ≤ 3 by decide) (Nat.lt_succ_self 2) (Nat.le_refl 3)
    (Nat.lt_succ_self 2) (Nat.le_refl 3) rfl rfl

def Reported (s : Sys Nat Nat R Nat) (sync : AppendOp (List R) → Nat → Option Nat)
    (b : BatchSeal (List R)) (f : Fact Nat)
    (encode : Nat → SignedAcceptance (List R) → List UInt8) : Prop :=
  let flight := Receipt.pairFlight (stamp b 1) (stamp b 2) encode
  Quorum genesis.members f.A ∧ Committed s 1 b.last ∧
  (∀ a ∈ reports b, ∃ t,
    sync ⟨1, b.last, b.chain⟩ a.keeper = some t ∧
    t < f.time ∧ Receipt.ReportOrigin 1 (encode 1 a) (flight a.keeper)
      a.keeper a.keeper true (fun k => (k, k)) a.keeper) ∧
  observe false (some .committed) = none ∧ observe true none = some .unknown ∧
  observe true (some .committed) = some .committed

def Reported2 := Reported (states row 9) ((line row).prefixAt 9).sync (batch2 row) fact2
def Reported3 := Reported (states row 13) ((line row).prefixAt 13).sync (batch3 row) fact3

private def ReportedOpening (cut : Point R) (b : BatchSeal (List R)) (xs : List (Input R R))
    (encode : Nat → SignedAcceptance (List R) → List UInt8) : Prop :=
    (b.previous = chainTo hash [] (cut.s.log 1) ((expectation b).atPos - 1) ∧
      (let stored := _root_.Logkeeper.Plain.encrypt (fun _ r => r) (expectation b).atPos xs
       ∀ i (hi : i < stored.length),
         cut.s.log 1 ((expectation b).atPos + i) = (stored[i]'hi).bytes)) ∧
    Reported (recordBatch cut.s (expectation b) (reports b)) cut.sync b
      (writerFact cut.s (expectation b) (reports b)) encode

/-- Produce the opening and the report from the same precommit cut.
The encoder labels symbolic keeper pushes. It supplies no authentication. -/
private theorem produce (cut : Point R) (b : BatchSeal (List R)) (xs : List (Input R R))
    (v : VerifiedBatch hash plain (fun _ r => r) (signed row) cut.s.gen
      (expectation b) xs b [] (reports b))
    (named : v.gen = genesis) (ordered : cut.s.wcommit 1 ≤ b.last)
    {left right : Nat}
    (held : cut.sync ⟨1, b.last, b.chain⟩ 1 = some left ∧
      cut.sync ⟨1, b.last, b.chain⟩ 2 = some right)
    (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    ReportedOpening cut b xs encode := by
  have released : ∀ a ∈ reports b, ∃ t, cut.sync ⟨1, a.accepted, a.chain⟩ a.keeper = some t := by
    intro a ha
    simp only [reports, List.mem_cons, List.not_mem_nil, or_false] at ha
    rcases ha with rfl | rfl
    · exact ⟨left, held.1⟩
    · exact ⟨right, held.2⟩
  have sent := Receipt.pair_reports (stamp b 1) (stamp b 2) encode rfl rfl
  obtain ⟨_, _, ev, quorum, committed, synced⟩ :=
    VerifiedBatch.reported_endpoint (s := cut.s) (clock := Int.ofNat) v inj (batchHashed _ _ _ _) cut.wf
      cut.run.syncTrace (fun _ _ h => Int.ofNat_le.mpr h) ordered
      (fun _ k => k) (fun a => a.keeper) (fun k => (k, k)) encode
      (Receipt.pairFlight (stamp b 1) (stamp b 2) encode) (fun _ => true) sent
      (fun a ha _ _ _ _ => released a ha)
  obtain ⟨_, cancelled, interrupted, delivered⟩ := ev.lost_receiver inj 0 v.nonempty
  rw [named] at quorum
  exact ⟨⟨ev.prevChainMatches, ev.logMatchesEncrypted⟩,
    quorum, committed, synced, cancelled, interrupted, delivered⟩

private theorem produce2 (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    ReportedOpening (paidVotes row).b (batch2 row) (inputs2 row) encode :=
  produce row (paidVotes row).b (batch2 row) (inputs2 row) (checked2 row) rfl
    (Nat.le_succ 1) (tickets2 row) encode

private theorem produce3 (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    ReportedOpening (recordedVotes row).b (batch3 row) (inputs3 row) encode :=
  produce row (recordedVotes row).b (batch3 row) (inputs3 row) (checked3 row) rfl
    (Nat.le_succ 2) (tickets3 row) encode

theorem reported2 (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    Reported2 row encode := by
  have h := (produce2 row encode).2
  unfold recordBatch writerFact at h
  rw [counted] at h
  exact h

theorem reported3 (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    Reported3 row encode := by
  have h := (produce3 row encode).2
  unfold recordBatch writerFact at h
  rw [counted] at h
  exact h

def evidence2 : VerifiedAppendEvidence hash [] plain (fun _ r => r) (signed row)
    (states row 9) ((line row).prefixAt 9).tenure ((line row).prefixAt 9).sync Int.ofNat
    (expectation (batch2 row)) (inputs2 row) (batch2 row) [] (reports (batch2 row)) fact2 where
  toVerifiedBatch := checked2 row
  prevChainMatches := (produce2 row (fun _ _ => [])).1.1
  logMatchesEncrypted := (produce2 row (fun _ _ => [])).1.2
  trace := ((line row).prefixAt 9).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  factRecorded := ack2 row
  factWriter := rfl
  factSeg := rfl
  factEnd := rfl
  factMatchesAcceptances := fun k _ => congrFun (counted (batch2 row)).symm k

def evidence3 : VerifiedAppendEvidence hash [] plain (fun _ r => r) (signed row)
    (states row 13) ((line row).prefixAt 13).tenure ((line row).prefixAt 13).sync Int.ofNat
    (expectation (batch3 row)) (inputs3 row) (batch3 row) [] (reports (batch3 row)) fact3 where
  toVerifiedBatch := checked3 row
  prevChainMatches := (produce3 row (fun _ _ => [])).1.1
  logMatchesEncrypted := (produce3 row (fun _ _ => [])).1.2
  trace := ((line row).prefixAt 13).rooted.syncTrace
  stepTimeMono := fun _ _ h => Int.ofNat_le.mpr h
  factRecorded := ack3 row
  factWriter := rfl
  factSeg := rfl
  factEnd := rfl
  factMatchesAcceptances := fun k _ => congrFun (counted (batch3 row)).symm k

def page1 : Log.Logkeeper.VerifiedPage hash [] (states row 3) where
  checkpoint := ⟨1, (batch1 row).chain, row, .committed 1 (batch1 row)⟩
  verified := ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, rfl, Nat.le_refl 1⟩, rfl, .inr ⟨fact1, ack1 row, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by cases h⟩, compared _ _ _ _⟩
  after := 0
  records := [row 1]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 1 at hi
    obtain rfl : i = 0 := by omega
    exact ⟨[], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

def page2 : Log.Logkeeper.VerifiedPage hash [] (states row 9) where
  checkpoint := ⟨2, (batch2 row).chain, row, .committed 1 (batch2 row)⟩
  verified := ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, rfl, Nat.le_succ 1⟩, (evidence2 row).seal_chain_eq_chainTo,
      .inr ⟨fact2, ack2 row, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by cases h⟩, compared _ _ _ _⟩
  after := 0
  records := [row 1, row 2]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 2 at hi
    have choices : i = 0 ∨ i = 1 := by omega
    rcases choices with rfl | rfl
    · exact ⟨[], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

def page3 : Log.Logkeeper.VerifiedPage hash [] (states row 13) where
  checkpoint := ⟨3, (batch3 row).chain, row, .committed 1 (batch3 row)⟩
  verified := ⟨rfl, ⟨rfl, Nat.le_refl _, rfl,
    ⟨⟨genesis, rfl, show 1 ≤ 3 by decide⟩, (evidence3 row).seal_chain_eq_chainTo,
      .inr ⟨fact3, ack3 row, rfl, rfl, Nat.le_refl _⟩⟩,
    fun _ h => by cases h⟩, compared _ _ _ _⟩
  after := 0
  records := [row 1, row 2, row 3]
  available := Nat.le_refl _
  kept := fun _ _ => trivial
  proofAt := by
    intro i hi
    change i < 3 at hi
    have choices : i = 0 ∨ i = 1 ∨ i = 2 := by omega
    rcases choices with rfl | rfl | rfl
    · exact ⟨[], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩
    · exact ⟨[row 2, row 1], row, ⟨trivial, fun _ _ => trivial⟩, rfl⟩

theorem ordered :
    (states row 9).wlen 1 = 2 ∧ fact2.time < fact3.time ∧
    ((line row).prefixAt 13).tenure.epochOf 1 = ((line row).prefixAt 9).tenure.epochOf 1 ∧
    (batch3 row).previousLast = (batch2 row).last ∧ (batch3 row).previous = (batch2 row).chain ∧
    (page3 row).records = (page2 row).records ++ [row 3] ∧
    (states row 13).facts = [fact3, fact2, fact1] := by
  obtain ⟨_, epoch, prior, link⟩ := (evidence2 row).linked_continuation (evidence3 row)
    inj ((line row).interval (show 9 ≤ 13 by decide)) rfl rfl
  exact ⟨rfl, show 12 < 16 by decide, epoch, prior, link, rfl, rfl⟩

/-- The dropped A receiver does not remove its writer fact or either
sync ticket from the later prefix. Access here still requires retained
bytes. No statement about custody after trim follows from these facts. -/
theorem lost_reply (encode : Nat → SignedAcceptance (List R) → List UInt8) :
    observe false (some .committed) = none ∧
    fact2 ∈ (states row 13).facts ∧ Committed (states row 13) 1 2 ∧
    SegmentOpenable (states row 13) 1 2 ∧
    (∀ a ∈ reports (batch2 row), ∃ t, t < fact2.time ∧
      ((line row).prefixAt 13).sync ⟨1, 2, (batch2 row).chain⟩ a.keeper = some t) ∧
    Reported3 row encode := by
  obtain ⟨_, _, synced, dropped, _, _⟩ := reported2 row encode
  have keep := ((line row).interval (show 9 ≤ 13 by decide)).syncExtends inj
    ((line row).prefixAt 9).rooted.syncTrace
  have fact := keep.keepsFacts _ (ack2 row)
  have reach := ((line row).prefixAt 13).rooted.syncTrace.reachable
  refine ⟨dropped, fact, (reachable_inv inj reach).fact_committed fact,
    ⟨rfl, ⟨1, rfl⟩, genesis, rfl, 1, by decide, rfl, rfl, Nat.le_succ 1,
      Nat.le_succ 2⟩, ?_, reported3 row encode⟩
  intro a ha
  obtain ⟨t, ticket, earlier, _⟩ := synced a ha
  exact ⟨t, earlier, keep.keepsSync _ _ _ ticket⟩

/-- Equal final records and chain, even with a committed interior
position, do not imply that the grouped writer issued A's fact. -/
theorem grouped_separation :
    (page3 row).records = (HistoryA.«prefix» row).records ∧
    (batch3 row).chain = (HistoryA.batch3 row).chain ∧
    Committed (HistoryA.states row 0) 1 2 ∧
    fact2 ∈ (states row 9).facts ∧
    ∀ t, ∀ f ∈ (HistoryA.states row t).facts, f.pos ≠ 2 := by
  refine ⟨rfl, rfl, (HistoryA.reported3 row (fun _ _ => [])).2.1, ack2 row, ?_⟩
  intro t f hf
  by_cases early : t < 15
  · rw [HistoryA.initial_cut row early] at hf
    change f ∈ [HistoryA.fact3, fact1] at hf
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hf
    rcases hf with rfl | rfl <;> decide
  · rw [HistoryA.stable row (Nat.le_of_not_gt early)] at hf
    change f ∈ [fact6, HistoryA.fact3, fact1] at hf
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hf
    rcases hf with rfl | rfl | rfl <;> decide

end Split

end
end RTDB.System.Multi.HistoryA

namespace RTDB.System.Multi

open Serve.InheritedRestore

/-- The expected point comes from opening the registered parent.
    A singleton authenticates the point actually signed by the writer.
    Both identities are checked before exposing a floor. -/
def forkFloor (selected : Log.FrameCommitment.BirthCut) (through filterDigest : Nat)
    (opened : ForkBirth) : Option (Serve.RestorableFloor.Cut × Proof) :=
  if selected.parent = opened.parent ∧ opened.genesisBase = through + 1 ∧
      opened.filterDigest = filterDigest then
    headsFloor ⟨selected.child, .fork ⟨selected.position, selected.timeMicros⟩ (some opened), none⟩
  else none

theorem forkFloor_selected {selected : Log.FrameCommitment.BirthCut}
    {through filterDigest : Nat} {opened : ForkBirth} {cut : Serve.RestorableFloor.Cut} {proof : Proof}
    (ok : forkFloor selected through filterDigest opened = some (cut, proof)) :
    selected.parent = opened.parent ∧ selected.child = opened.child ∧
    cut = opened.inherited ∧ cut.time = selected.timeMicros ∧ cut.position = selected.position ∧
    opened.singleton.previousLast = through ∧ opened.singleton.last = through + 1 := by
  unfold forkFloor at ok
  split at ok
  · rename_i matchesBirth
    let expected : Serve.RestorableFloor.Cut := ⟨selected.position, selected.timeMicros⟩
    by_cases signed : authenticates selected.child expected (.forkBirth opened)
    · change authenticates selected.child ⟨selected.position, selected.timeMicros⟩ (.forkBirth opened) at signed
      have eq : (expected, Proof.forkBirth opened) = (cut, proof) := by
        simpa [headsFloor, effectiveCut, floorProof, Origin.cut, Origin.evidence, signed, expected] using ok
      obtain ⟨rfl, rfl⟩ := Prod.mk.inj eq
      obtain ⟨child, _, inherited, _, _, prev, last⟩ := signed
      exact ⟨matchesBirth.1, child.symm, inherited.symm, rfl, rfl,
        Nat.succ.inj (prev.trans matchesBirth.2.1), last.trans matchesBirth.2.1⟩
    · change ¬ authenticates selected.child ⟨selected.position, selected.timeMicros⟩ (.forkBirth opened) at signed
      simp [headsFloor, effectiveCut, floorProof, Origin.cut, Origin.evidence, signed] at ok
  · contradiction

theorem forkFloor_controls :
    let selected : Log.FrameCommitment.BirthCut := ⟨11, 10, 47, some 100⟩
    let packet : Exact := ⟨11, 7, 8, true⟩
    let opened : ForkBirth := ⟨11, 10, ⟨47, some 100⟩, 0, 8, true, packet⟩
    (forkFloor selected 7 0 opened).map Prod.fst = some ⟨47, some 100⟩ ∧
    forkFloor selected 7 0 { opened with inherited := ⟨47, none⟩ } = none ∧
    forkFloor selected 7 0 { opened with inherited := ⟨47, some 99⟩ } = none ∧
    forkFloor selected 7 0 { opened with parent := 12 } = none ∧
    forkFloor selected 7 0 { opened with singleton := { packet with last := 9 } } = none := by
  decide

end RTDB.System.Multi
