import Std
import RTDB.Log.Contract
import Logkeeper.Ideal.Export

namespace RTDB.Writer.Tenure

inductive Status where
  | empty | open (epoch : Nat) | released (epoch : Nat) | retired (epoch : Nat)
  deriving Repr, DecidableEq

inductive Kind where
  | batch | release (retire : Bool) | other
  deriving Repr, DecidableEq

def acceptsCommitted (retired released : Bool) (highest epoch : Nat) : Bool :=
  !retired && decide (if released then highest < epoch else highest ≤ epoch)

def admits (s : Status) (epoch : Nat) : Bool :=
  match s with
  | .empty => true
  | .open highest => decide (highest ≤ epoch)
  | .released previous => decide (previous < epoch)
  | .retired _ => false

def admitted (epoch : Nat) (kind : Kind) : Status :=
  match kind with
  | .release false => .released epoch
  | .release true => .retired epoch
  | _ => .open epoch

def tenancyAdmit (s : Status) (epoch : Nat) (kind : Kind) : Option Status :=
  if admits s epoch then some (admitted epoch kind) else none

theorem released_refuses (epoch : Nat) (kind : Kind) :
    tenancyAdmit (.released epoch) epoch kind = none := by
  simp [tenancyAdmit, admits]

theorem retired_refuses (epoch next : Nat) (kind : Kind) :
    tenancyAdmit (.retired epoch) next kind = none := rfl

theorem release_closes {s : Status} {epoch : Nat} {retire : Bool} {next : Status}
    (committed : tenancyAdmit s epoch (.release retire) = some next) :
    (∀ kind, tenancyAdmit next epoch kind = none) ∧
      (retire = true → ∀ later kind, tenancyAdmit next later kind = none) := by
  cases h : admits s epoch <;> simp [tenancyAdmit, h] at committed
  subst next
  cases retire <;> simp [admitted, released_refuses, retired_refuses]

structure Record where
  epoch : Nat
  kind : Kind
  deriving Repr, DecidableEq

inductive Authorizes : Status → Nat → Prop where
  | first : Authorizes .empty epoch
  | openEpoch : highest ≤ epoch → Authorizes (.open highest) epoch
  | higherAfterRelease : previous < epoch → Authorizes (.released previous) epoch

theorem authorized_admission {s : Status} {epoch : Nat} (authorized : Authorizes s epoch) :
    admits s epoch = true := by
  cases authorized <;> simp_all [admits]

inductive Committed : Status → List Record → Prop where
  | nil : Committed status []
  | cons : Authorizes status entry.epoch →
    Committed (admitted entry.epoch entry.kind) tail → Committed status (entry :: tail)

def fold (s : Status) : List Record → Option Status
  | [] => some s
  | entry :: tail => (tenancyAdmit s entry.epoch entry.kind).bind (fun next => fold next tail)

theorem committed_all_apply {s : Status} {log : List Record} (contract : Committed s log) :
    (fold s log).isSome = true := by
  induction contract with
  | nil => rfl
  | cons ok _ ih => simpa [fold, tenancyAdmit, authorized_admission ok] using ih

private def highest : Status → Nat
  | .empty => 0
  | .open epoch | .released epoch | .retired epoch => epoch

private theorem highest_admitted (epoch : Nat) (kind : Kind) : highest (admitted epoch kind) = epoch := by
  cases kind with
  | release retire => cases retire <;> rfl
  | batch | other => rfl

private theorem authorized_epoch {s : Status} {epoch : Nat} (authorized : Authorizes s epoch) :
    highest s ≤ epoch := by
  cases authorized <;> simp_all [highest] <;> omega

theorem committed_epochs_ge {s : Status} {log : List Record} (contract : Committed s log) :
    ∀ record ∈ log, highest s ≤ record.epoch := by
  induction contract with
  | nil => simp
  | @cons status head tail authorized _ ih =>
    intro record membership
    rcases List.mem_cons.mp membership with rfl | inTail
    · exact authorized_epoch authorized
    · have kept := ih record inTail
      rw [highest_admitted] at kept
      exact Nat.le_trans (authorized_epoch authorized) kept

theorem released_epoch_never_reenters {log : List Record} {epoch : Nat}
    (afterRelease : Committed (.released epoch) log) : ∀ record ∈ log, epoch < record.epoch := by
  cases afterRelease with
  | nil => simp
  | @cons _ tail head authorized suffix =>
    intro record membership
    have e : epoch < head.epoch := by cases authorized; assumption
    rcases List.mem_cons.mp membership with rfl | inTail
    · exact e
    · have kept := committed_epochs_ge suffix record inTail
      rw [highest_admitted] at kept
      exact Nat.lt_of_lt_of_le e kept

theorem retirement_has_no_suffix {epoch : Nat} {log : List Record}
    (afterRetire : Committed (.retired epoch) log) : log = [] := by
  cases afterRetire with
  | nil => rfl
  | cons authorization _ => cases authorization

/-! Scoped seats over one authenticated database register.
The scope describes an independently held capability, never its issuance.
A segment identifier must bind the native genesis, node and ephemeral key.
Register revision is an observation coordinate, not a component of the scope. -/

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

structure Grant where
  pool : Nat
  segment : Nat
  owner : Nat
  epoch : Nat

variable {W R X D : Type} {H : ChainHash D R} {d0 : D}
  {s t : Sys Nat W R X} {ws : WriterFaithfulTenure s} {wt : WriterFaithfulTenure t}
  {old next : Grant} {S T p : Nat}

def Matches (wf : WriterFaithfulTenure s) (grant : Grant) : Prop :=
  s.head = .hot grant.segment ∧ s.group = grant.pool ∧
    wf.ownerOf grant.segment = grant.owner ∧ wf.epochOf grant.segment = grant.epoch

theorem scope_unique (a : Matches ws old) (b : Matches ws next) : old = next := by
  cases old
  cases next
  simp only [Matches] at a b
  grind

/-- Capacity for fresh votes only. No inference about previously sent votes,
clock validity, payload acceptance or actual possession of the capability. -/
def FreshQuorum (state : Sys Nat W R X) (segment : Nat) : Prop :=
  ∃ (g : Genesis Nat W) (A : Nat → Bool), state.gen segment = some g ∧ Quorum g.members A ∧
    ∀ k ∈ g.members, A k = true → state.Present k segment ∧ state.fenced k segment = false

private theorem sealed_no_fresh (inv : Inv s) {sr : SealRec Nat}
    (sealed : s.sealed S = some sr) : ¬ FreshQuorum s S := by
  rintro ⟨g, A, gen, votes, live⟩
  obtain ⟨fence, bounds⟩ := inv.cert S sr g sealed gen
  obtain ⟨k, member, yes, stopped⟩ := quorum_intersect votes fence
  have clash := (live k member yes).2.symm.trans (bounds k member stopped).1
  cases clash

theorem fresh_hot (inv : Inv s) {i : Nat} (installed : s.installed S = some i)
    (fresh : FreshQuorum s S) : s.head = .hot S := by
  rcases inv.current_or_sealed installed with hot | ⟨_, sealed⟩ | ⟨loss, lost⟩
  · exact hot
  · exact False.elim (sealed_no_fresh inv sealed fresh)
  obtain ⟨g, A, gen, votes, live⟩ := fresh
  obtain ⟨_, _, _, ⟨other, named, blocked⟩, _⟩ := inv.lost_ok S loss lost
  have same := Option.some.inj (named.symm.trans gen)
  subst other
  obtain ⟨k, member, yes⟩ := quorum_nonempty votes
  obtain ⟨⟨_, here⟩, free⟩ := live k member yes
  rcases blocked k member with gone | fenced
  · cases here.symm.trans gone
  · cases free.symm.trans fenced

private theorem hot_install (inv : Inv s) (hot : s.head = .hot S) :
    (∃ i, s.installed S = some i) ∧ s.sealed S = none := by
  have ok := inv.head_ok
  unfold HeadOk at ok
  rw [hot] at ok
  exact ⟨ok.1, ok.2.1⟩

/-- An older observation and fresh roster evidence suffice for the segment
check at a later cut. A revision equality test would be superfluous. -/
theorem revalidate (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : TenureHistorySteps H d0 s ws t wt) (seen : Matches ws old)
    (pool : t.group = old.pool) (votes : FreshQuorum t old.segment) : Matches wt old := by
  obtain ⟨i, installed⟩ := (hot_install (reachable_inv inj reach) seen.1).1
  exact ⟨fresh_hot (reachable_inv inj (run.steps.reachable reach))
    (run.steps.keeps_installed installed) votes, pool,
    (run.extends.keepsOwner _ i installed).trans seen.2.2.1,
    (run.extends.keepsEpoch _ i installed).trans seen.2.2.2⟩

/-- The two observations need not have the same revision or cut. -/
theorem exclusive {r : Sys Nat W R X} {wr : WriterFaithfulTenure r}
    (inj : ChainInjective H) (left : Reachable H d0 s) (right : Reachable H d0 r)
    (first : TenureHistorySteps H d0 s ws t wt) (second : TenureHistorySteps H d0 r wr t wt)
    (a : Matches ws old) (b : Matches wr next)
    (poolA : t.group = old.pool) (poolB : t.group = next.pool)
    (votesA : FreshQuorum t old.segment) (votesB : FreshQuorum t next.segment) : old = next :=
  scope_unique (revalidate inj left first a poolA votesA)
    (revalidate inj right second b poolB votesB)

/-- Inherited quorum counts below genesis base are not writes by the new
segment. At a local position neither the writer nor the record can fork. -/
theorem unique_append (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : Steps H d0 s t) {i j : Nat} {g h : Genesis Nat W}
    (first : s.installed S = some i) (second : t.installed T = some j)
    (gen : s.gen S = some g) (other : t.gen T = some h)
    (lo : g.base ≤ p) (hi : h.base ≤ p)
    (a : _root_.Logkeeper.Ideal.Committed s S p) (b : _root_.Logkeeper.Ideal.Committed t T p) :
    S = T ∧ g.writer = h.writer ∧ s.log S p = t.log T p := by
  have kept := run.keeps_genesis gen
  have same := effective_positions_unique inj (run.reachable reach) (run.keeps_installed first)
    second kept other lo hi (run.keeps_commit inj reach a) b
  subst T
  have eq := Option.some.inj (kept.symm.trans other)
  subst h
  exact ⟨rfl, rfl, (run.keeps_written gen ((reachable_inv inj reach).effective_written a)).1.symm⟩

/-- Also covers a late completion whose last vote arrives after the fence. -/
theorem displaced (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : Steps H d0 s t) (before : s.head = .hot S) (after : t.head = .hot T)
    (changed : S ≠ T) :
    ∃ sr, t.sealed S = some sr ∧ sr.E ≤ t.frontier ∧
      ∀ {v}, Steps H d0 t v →
        (∀ q, _root_.Logkeeper.Ideal.Committed v S q → q ≤ sr.E) ∧ ¬ FreshQuorum v S := by
  obtain ⟨_, installed⟩ := (hot_install (reachable_inv inj reach) before).1
  have reached := run.reachable reach
  have inv := reachable_inv inj reached
  obtain ⟨sr, sealed⟩ := inv.others_sealed after (run.keeps_installed installed) changed
  refine ⟨sr, sealed, (inv.history_agree sealed).2, ?_⟩
  intro v later
  have kept := (sealed_prefix_is_history inj reached sealed later).1
  have finalInv := reachable_inv inj (later.reachable reached)
  exact ⟨fun _ c => finalInv.committed_le_E kept c, sealed_no_fresh finalInv kept⟩

/-- A returned capability cannot justify reopening after HeadMoved.
Any different head rules out fresh votes now, including a park or end. -/
theorem moved_no_fresh (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : Steps H d0 s t) (before : s.head = .hot S) (moved : t.head ≠ .hot S) :
    ¬ FreshQuorum t S := by
  obtain ⟨_, installed⟩ := (hot_install (reachable_inv inj reach) before).1
  exact fun q => moved (fresh_hot (reachable_inv inj (run.reachable reach))
    (run.keeps_installed installed) q)

/-- A rival hot installation permanently excludes admission of the old grant,
even if a later head has the same owner and epoch. -/
theorem displaced_never_reopens (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : Steps H d0 s t) (before : Matches ws old) (after : t.head = .hot T)
    (changed : old.segment ≠ T) {v : Sys Nat W R X} (later : Steps H d0 t v)
    (wv : WriterFaithfulTenure v) : ¬ Matches wv old := by
  obtain ⟨_, sealed, _, _⟩ := displaced inj reach run before.1 after changed
  have reached := run.reachable reach
  have kept := (sealed_prefix_is_history inj reached sealed later).1
  intro reopened
  have unsealed := (hot_install (reachable_inv inj (later.reachable reached)) reopened.1).2
  cases unsealed.symm.trans kept

/-- Even a same-node return advances the epoch when the new segment
opens a tenure. A self-seal can instead retain the owner and epoch. -/
theorem succession (inj : ChainInjective H) (reach : Reachable H d0 s)
    (run : TenureHistorySteps H d0 s ws t wt) (a : Matches ws old) (b : Matches wt next)
    (changed : old.segment ≠ next.segment) :
    old.epoch ≤ next.epoch ∧ (old.epoch = next.epoch → old.owner = next.owner) ∧
    (wt.opener next.epoch = some next.segment → old.epoch < next.epoch) ∧
    ∃ sr g, t.sealed old.segment = some sr ∧ t.gen next.segment = some g ∧ sr.E < g.base ∧
      ∀ {v}, Steps H d0 t v →
        (∀ q, _root_.Logkeeper.Ideal.Committed v old.segment q → q ≤ sr.E) ∧
        ¬ FreshQuorum v old.segment := by
  have inv := reachable_inv inj (run.steps.reachable reach)
  obtain ⟨i, installed⟩ := (hot_install (reachable_inv inj reach) a.1).1
  have prior := run.steps.keeps_installed installed
  obtain ⟨⟨j, current⟩, unsealed⟩ := hot_install inv b.1
  have earlier : i < j := by
    rcases Nat.lt_trichotomy i j with lt | eq | gt
    · exact lt
    · subst j
      exact False.elim (changed (inv.inst_inj _ _ i prior current))
    · obtain ⟨_, _, sealed, _⟩ := inv.order _ _ j i current prior gt
      cases unsealed.symm.trans sealed
  have epoch := (run.extends.keepsEpoch _ i installed).trans a.2.2.2
  have owner := (run.extends.keepsOwner _ i installed).trans a.2.2.1
  have le : old.epoch ≤ next.epoch := by
    rw [← epoch, ← b.2.2.2]
    exact Nat.le_of_not_gt fun gt => Nat.lt_asymm earlier (wt.epoch_order _ _ j i current prior gt)
  obtain ⟨first, start, opened, seen, bound, who⟩ := wt.segment_in_tenure _ i prior
  rw [epoch] at opened
  refine ⟨le, ?_, ?_, ?_⟩
  · intro eq
    obtain ⟨other, _, named, _, _, writer⟩ := wt.segment_in_tenure _ j current
    rw [b.2.2.2, ← eq] at named
    have same := Option.some.inj (opened.symm.trans named)
    subst other
    exact owner.symm.trans (who.trans (writer.symm.trans b.2.2.1))
  · intro starts
    apply Nat.lt_of_le_of_ne le
    intro eq
    rw [eq, starts] at opened
    have same := Option.some.inj opened
    subst first
    have time := Option.some.inj (seen.symm.trans current)
    omega
  · obtain ⟨sr, sealed, limit, future⟩ := displaced inj reach run.steps a.1 b.1 changed
    have ok := inv.head_ok
    unfold HeadOk at ok
    rw [b.1] at ok
    obtain ⟨g, gen, base⟩ := ok.2.2.1
    exact ⟨sr, g, sealed, gen, by omega, future⟩

end RTDB.Writer.Tenure
