import RTDB.System.Compose.Reacquisition

set_option autoImplicit false

/-!
For a stopped deployment, count observations by the length of the
attempted action word. Only acceptance or refusal is observed. In
particular, the contents of the request queue are internal.

Stopped boot numbers cannot be seen in one or two steps when durable
fields and outstanding requests agree. Against a served keeper, a
fresh head request lets a third step test the exact issuer. This test
does not require a checkpoint, replay, election or response delivery.
-/
namespace RTDB.System.Compose.RestartDepth

variable {V : Type} {b : Backend V}

/-- Existential execution, allowing nondeterministic backends. -/
def accepts : State b → List (Action b) → Prop
  | _, [] => True
  | s, a :: tail => ∃ t, Next s a t ∧ accepts t tail

def agrees (n : Nat) (s t : State b) : Prop :=
  ∀ actions, actions.length ≤ n → (accepts s actions ↔ accepts t actions)

abbrev Replicas := DatabaseId → Database.Replica

def down (nodes : NodeId → Node Replicas) : Prop :=
  ∀ node, ∃ boot, nodes node = .stopped boot

private def fresh : Replicas := fun _ => Database.freshReplica

/-- A fresh replica cannot take a reply from any issuer. Its ballot,
pending writes and head invocation counter all start empty. All the
other command guards are independent of the boot number. -/
private theorem independent (journal : Database.Journal V) (ledger : Option Ledger)
    (i j : SessionId) (cmd : Database.Command)
    (ok : cmd.allows journal ledger i Database.freshReplica) :
    cmd.allows journal ledger j Database.freshReplica := by
  cases cmd with
  | reply obs =>
    cases obs <;> simp [Database.Command.allows, Database.freshReplica] at ok
  | _ => exact ok

private def paired (a z : Node Replicas) : Prop :=
  (∃ i j, a = .stopped i ∧ z = .stopped j) ∨
    ∃ i j, a = .running i fresh ∧ z = .running j fresh

private theorem paired.running {a z : Node Replicas} (p : paired a z)
    {i : Nat} {apps : Replicas} (h : a = .running i apps) :
    apps = fresh ∧ ∃ j, z = .running j apps := by
  subst a
  rcases p with ⟨_,_,eq,_⟩ | ⟨_,j,eq,same⟩
  · contradiction
  cases eq
  exact ⟨rfl,j,same⟩

private theorem paired.stopped {a z : Node Replicas} (p : paired a z)
    {i : Nat} (h : a = .stopped i) : ∃ j, z = .stopped j := by
  subst a
  rcases p with ⟨_,j,_,same⟩ | ⟨_,_,eq,_⟩
  · exact ⟨j,same⟩
  contradiction

private theorem last {s : State b} {z : NodeId → Node Replicas}
    (same : ∀ n, paired (s.nodes n) (z n)) {a : Action b} {u : State b} (edge : Next s a u) :
    ∃ v, Next { s with nodes := z } a v := by
  cases edge with
  | idle => exact ⟨_,.idle _⟩
  | log move consume => exact ⟨_,.log move consume⟩
  | crash h =>
    obtain ⟨_,_,now⟩ := (same _).running h
    exact ⟨_,.crash now⟩
  | restart h =>
    obtain ⟨_,now⟩ := (same _).stopped h
    exact ⟨_,.restart now⟩
  | replica h allowed room =>
    obtain ⟨rfl,_,now⟩ := (same _).running h
    exact ⟨_,.replica now (independent _ _ _ _ _ allowed) room⟩
  | ledger h allowed applied ready =>
    obtain ⟨_,_,now⟩ := (same _).running h
    exact ⟨_,.ledger (s := { s with nodes := z }) now allowed applied ready⟩
  | object h write =>
    obtain ⟨_,_,now⟩ := (same _).running h
    exact ⟨_,.object now write⟩

private theorem short {s : State b} {z : NodeId → Node Replicas}
    (same : ∀ n, paired (s.nodes n) (z n)) {w : List (Action b)}
    (lt : w.length ≤ 1) (run : accepts s w) : accepts { s with nodes := z } w := by
  match w with
  | [] => trivial
  | [a] =>
    obtain ⟨_,step,_⟩ := run
    obtain ⟨v,next⟩ := last same step
    exact ⟨v,next,trivial⟩
  | _ :: _ :: _ => simp at lt

private theorem two {s : State b} {z : NodeId → Node Replicas}
    (off : down s.nodes) (other : down z) {w : List (Action b)}
    (lt : w.length ≤ 2) (run : accepts s w) : accepts { s with nodes := z } w := by
  have pair (n : NodeId) : paired (s.nodes n) (z n) := by
    obtain ⟨i,a⟩ := off n
    obtain ⟨j,b⟩ := other n
    exact .inl ⟨i,j,a,b⟩
  have impossible {n i apps} (h : s.nodes n = .running i apps) : False := by
    obtain ⟨_,atRest⟩ := off n
    rw [atRest] at h
    contradiction
  cases w with
  | nil => trivial
  | cons a tail =>
    have limit : tail.length ≤ 1 := by simpa using lt
    obtain ⟨_,step,later⟩ := run
    cases step with
    | idle => exact ⟨_,.idle _,short pair limit later⟩
    | @log _ log pending move consume =>
      exact ⟨_,.log move consume,short (s := { s with log, pending }) pair limit later⟩
    | crash h | replica h _ _ | ledger h _ _ _ | object h _ => exact (impossible h).elim
    | @restart node boot h =>
      obtain ⟨j,now⟩ := other node
      refine ⟨_,.restart now, short
        (s := { s with nodes := update s.nodes node (.running (boot+1) fresh) })
        (z := update z node (.running (j+1) fresh)) ?_ limit later⟩
      intro n
      by_cases eq : n = node
      · subst n
        exact .inr ⟨_,_, update_at ..,update_at ..⟩
      · simpa only [update_elsewhere _ eq] using pair n

/-- All action kinds are admitted as tests, including the ledger and
object store and any log step of the supplied backend. -/
theorem hidden (s : State b) (z : NodeId → Node Replicas) (left : down s.nodes)
    (right : down z) : agrees 2 s { s with nodes := z } := by
  intro w size
  exact ⟨two left right size, two (s := { s with nodes := z }) right left size⟩

/-- Consumption removes named occurrences. The order of the outstanding
requests never affects a choice, even with repeated requirements. -/
theorem consume {p q needs r : List Request} (order : p.Perm q)
    (ok : Request.consume p needs = some r) :
    ∃ t, Request.consume q needs = some t ∧ r.Perm t := by
  induction needs generalizing p q with
  | nil =>
    have same : p = r := Option.some.inj ok
    exact ⟨q,rfl,same ▸ order⟩
  | cons a rest ih =>
    rw [Request.consume] at ok ⊢
    split at ok
    · rename_i mem
      rw [ite_eq_left (order.mem_iff.mp mem)]
      exact ih (order.erase a) ok
    contradiction

theorem reorder_step {s t : State b} {q : List Request} {a : Action b}
    (order : s.pending.Perm q) (step : Next s a t) :
    ∃ r, t.pending.Perm r ∧ Next { s with pending := q } a { t with pending := r } := by
  cases step with
  | idle => exact ⟨_,order,.idle _⟩
  | log move used =>
    obtain ⟨r,permitted,same⟩ := consume order used
    exact ⟨r,same,.log move permitted⟩
  | restart was => exact ⟨_,order,.restart was⟩
  | crash was => exact ⟨_,order,.crash was⟩
  | @replica db node boot apps cmd was allowed room =>
    let sent := (cmd.step (apps db) s.nextProposal).2.map (Request.mk db ⟨node,boot⟩)
    exact ⟨_,order.append_right sent,.replica (s := { s with pending := q }) was allowed room⟩
  | ledger was allowed applied ready =>
    exact ⟨_,order,.ledger (s := { s with pending := q }) was allowed applied ready⟩
  | object was write => exact ⟨_,order,.object was write⟩

private theorem reorder_aux {s : State b} {q : List Request} (order : s.pending.Perm q)
    {w : List (Action b)} (ok : accepts s w) : accepts { s with pending := q } w := by
  induction w generalizing s q with
  | nil => trivial
  | cons a rest ih =>
    obtain ⟨u,edge,later⟩ := ok
    obtain ⟨r,same,first⟩ := reorder_step order edge
    exact ⟨_,first,ih same later⟩

theorem reorder {s : State b} {q : List Request} (order : s.pending.Perm q)
    (w : List (Action b)) : accepts s w ↔ accepts { s with pending := q } w :=
  ⟨reorder_aux order, reorder_aux (s := { s with pending := q }) order.symm⟩

open Reacquisition
open ControlReplay (HeadCall)

variable {W X D : Type} [DecidableEq W] {H : _root_.Logkeeper.Ideal.ChainHash D (Database.Slot V)} {d0 : D}
  {db : DatabaseId} {recovery : Nat}

section ServedKeeper

local notation "B" => backend W X H d0 db recovery

/-- A word of identical samples measures the multiplicity of the named
request, without needing the replica to accept any of the replies. -/
theorem samples (s : State B) (c : HeadCall) (seen k : Nat) :
    accepts s (List.replicate k (.log (.answer (c.request db seen)))) ↔
      k ≤ s.pending.count (c.request db seen) := by
  induction k generalizing s with
  | zero => simp [accepts]
  | succ k ih =>
    rw [List.replicate_succ,accepts]
    constructor
    · rintro ⟨_,edge,rest⟩
      obtain ⟨mem,rfl⟩ := (sample_iff c seen).mp edge
      have positive := List.count_pos_iff.mpr mem
      have fits := (ih _).mp rest
      rw [sampled] at fits
      simp only [List.count_erase_self] at fits
      omega
    · intro fits
      refine ⟨_,(sample_iff c seen).mpr ⟨List.count_pos_iff.mp (by omega),rfl⟩,(ih _).mpr ?_⟩
      simp only [sampled,List.count_erase_self]
      omega

/-- The immediate head query after a restart has a fresh invocation
at position zero even if a later replay would have to start higher. -/
def first (n boot : Nat) : HeadCall := ⟨⟨n,boot+1⟩,0,0⟩

theorem restart_samples {s : State B} {n i : Nat} (was : s.nodes n = .stopped i)
    (c : HeadCall) (seen k : Nat) :
    accepts s (.restart n :: .replica db n .head ::
      List.replicate k (.log (.answer (c.request db seen)))) ↔
    k ≤ (s.pending ++ [(first n i).request db 0]).count (c.request db seen) := by
  let r := ControlReplay.afterRestart s n i
  have running : r.nodes n = .running (i+1) fresh := update_at ..
  let u := r.applyCommand db ⟨n,i+1⟩ fresh .head
  have ask : Next r (.replica db n .head) u :=
    .replica running trivial (by intro h; contradiction)
  have read := samples u c seen k
  constructor
  · rintro ⟨t,restart,v,step,rest⟩
    have same : t = r := (ControlReplay.restart_iff was).mp restart
    subst t
    have result : v = u := ((ControlReplay.command_iff running).mp step).2.2
    subst v
    exact read.mp rest
  · intro enough
    exact ⟨r,.restart was,u,ask,read.mpr enough⟩

/-- Count tests recover the whole pending multiset of head requests.
No distinctness, order, freshness or delivery assumption is needed. -/
theorem multiplicity {s t : State B} (same : ∀ w, accepts s w ↔ accepts t w)
    (c : HeadCall) (seen : Nat) :
    s.pending.count (c.request db seen) = t.pending.count (c.request db seen) := by
  have le (k : Nat) := (samples s c seen k).symm.trans ((same _).trans (samples t c seen k))
  exact Nat.le_antisymm ((le _).mp (Nat.le_refl _)) ((le _).mpr (Nat.le_refl _))

/-- A colliding old request cannot hide the boot number. Spend one
more occurrence than the old multiplicity after issuing a fresh call. -/
theorem boot_number {s t : State B} {n i j : Nat}
    (a : s.nodes n = .stopped i) (b : t.nodes n = .stopped j)
    (same : ∀ w, accepts s w ↔ accepts t w) : i = j := by
  let c := first n i
  let r := c.request db 0
  have count : s.pending.count r = t.pending.count r := multiplicity same c 0
  have le := (restart_samples a c 0 (s.pending.count r + 1)).symm.trans
    ((same _).trans (restart_samples b c 0 _))
  have witness : s.pending.count r + 1 ≤ (t.pending ++ [(first n j).request db 0]).count r :=
    le.mp (by simp [r,c])
  by_cases eq : (first n j).request db 0 = r
  · have serial : j+1 = i+1 := congrArg (fun x : Request => x.issuer.boot) eq
    omega
  simp [eq,count] at witness
  omega

def heads (db : DatabaseId) (qs : List Request) : Prop :=
  ∀ r ∈ qs, ∃ c : HeadCall, ∃ seen, c.request db seen = r

/-- Quantify over all legal finite futures of the deployment. Necessity
uses only keeper samples and restart queries. Sufficiency transports
every possible step, including object, ledger and writer commands. -/
theorem complete {s t : State B} (off : down s.nodes) (other : down t.nodes)
    (left : heads db s.pending) (right : heads db t.pending)
    (log : s.log = t.log) (disk : s.store = t.store) (counter : s.nextProposal = t.nextProposal) :
    (∀ w, accepts s w ↔ accepts t w) ↔ s.nodes = t.nodes ∧ s.pending.Perm t.pending := by
  constructor
  · intro same
    constructor
    · funext n
      obtain ⟨i,a⟩ := off n
      obtain ⟨j,b⟩ := other n
      rw [a,b,boot_number a b same]
    · apply List.perm_iff_count.mpr
      intro r
      by_cases existsCall : ∃ c : HeadCall, ∃ seen, c.request db seen = r
      · obtain ⟨c,seen,rfl⟩ := existsCall
        exact multiplicity same c seen
      rw [List.count_eq_zero.mpr (fun h => existsCall (left r h)),
        List.count_eq_zero.mpr (fun h => existsCall (right r h))]
  · rintro ⟨nodes,order⟩ w
    have equal : { s with pending := t.pending } = t := by
      rw [log,nodes,disk,counter]
    rw [reorder order, equal]

/-- Three steps suffice for a separating experiment as soon as the
fresh request is absent from the other queue. The first two match for
all actions when the deployments agree off the stopped nodes. -/
theorem sharp {s : State B} {z : NodeId → Node Replicas} {n i j : Nat}
    (off : down s.nodes) (other : down z) (firstStop : s.nodes n = .stopped i)
    (secondStop : z n = .stopped j) (different : i ≠ j)
    (vacant : (first n i).request db 0 ∉ s.pending) :
    agrees 2 s { s with nodes := z } ∧ ¬ agrees 3 s { s with nodes := z } := by
  refine ⟨hidden s z off other,?_⟩
  intro same
  let c := first n i
  have law := (restart_samples firstStop c 0 1).symm.trans
    ((same (.restart n :: .replica db n .head ::
      List.replicate 1 (.log (.answer (c.request db 0)))) (by simp)).trans
        (restart_samples (s := { s with nodes := z }) secondStop c 0 1))
  have distinct : (first n j).request db 0 ≠ c.request db 0 := by
    intro eq
    have serial : j+1 = i+1 := congrArg (fun x : Request => x.issuer.boot) eq
    omega
  have zero := List.count_eq_zero.mpr vacant
  simp [c,zero,show (first n j).request db 0 ≠ (first n i).request db 0 from distinct] at law

#print axioms hidden
#print axioms consume
#print axioms reorder_step
#print axioms reorder
#print axioms samples
#print axioms restart_samples
#print axioms multiplicity
#print axioms boot_number
#print axioms complete
#print axioms sharp

end ServedKeeper

end RTDB.System.Compose.RestartDepth

