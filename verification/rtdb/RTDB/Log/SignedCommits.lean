import RTDB.Log.Contract
import Logkeeper.SignedCommit
import RTDB.Log.CommitEvidence

set_option autoImplicit false
set_option warningAsError true

/-!
# The commit a writer signs is the one it counted

`RTDB.Log.CommitEvidence.shown_in_journal` takes `Faithful`: what the signatures of a commit proof say of the log. This
file derives it from what the checks of `CommitProof::verify` (rust/crates/frame-evidence/src/commit_proof.rs) hand over.

| `Evidence` | Checked by |
| --- | --- |
| `commits` | `VerifiedSeal::verify` under the genesis of the segment, for the batch's own seal and each link |
| `next` | `verify_writer` and `VerifiedSeal::verify` for the genesis that continues `S`; `shown` compares the end and the base |
| `held` | Logkeeper's `HeldVotes::check`, through `Stamps::judge_sealed` |

A verified seal gives `Signed` by Logkeeper's contracts (`Logkeeper.SignedCommit`): its commit is where the writer began, or
a quorum's votes raised it.

## What is still a premise

`Ballots` (the hashes and signatures of X-1, and that a keeper answers from its slot), `HeadRun` (HEAD-CAS and what a put
replaces) and `Bodies` (no two genesis bodies have one id) are Logkeeper's. That a certified writer runs Logkeeper's code is
X-23. `Evidence.commits` and `Evidence.next` hold only then, and `Evidence.held` holds without it.

Nothing here has been compiled or checked.
-/

namespace RTDB.Log.SignedCommits

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.ReplacedWriter (Calls Ballots votesOf rosterOf)
open _root_.Logkeeper.HeadRecord (HeadRun written_installed)
open _root_.Logkeeper.SignedCommit (Signed Body Bodies Heard named quorum_admitted)
open _root_.Logkeeper.VerusSpecs.AppendChecks (tallied)
open _root_.Logkeeper.VerusSpecs.MemberVotes (seated)
open RTDB.Log.CommitEvidence RTDB.Log.Logkeeper

variable {W R D X : Type} {H : ChainHash D R} {d0 : D} {x : Calls Nat W R D X} {a : Sys Nat W R X} {S : Nat}
  {id : Body Nat W → Nat} {hashed : Body Nat W → Prop} {claims : Claims}

/-- What a commit proof that production admits holds, by state `a` of the run. -/
structure Evidence (H : ChainHash D R) (d0 : D) (x : Calls Nat W R D X) (a : Sys Nat W R X)
    (id : Body Nat W → Nat) (hashed : Body Nat W → Prop) (S : Nat) (claims : Claims) : Prop where
  commits : ∀ c, c ∈ claims.commits →
    ∃ attested, Nonempty (Signed H d0 x (named id hashed) a S attested) ∧ attested.commit.1 = c
  next : ∀ T base commit, claims.next = some (T, base, commit) →
    ∃ (b : Body Nat W) (last : Nat), hashed b ∧ id b = T ∧ b.genesis.base = base ∧ b.before = some (S, last) ∧
      last + 1 = b.genesis.base ∧
      ∃ attested, Nonempty (Signed H d0 x (named id hashed) a T attested) ∧ attested.commit.1 = commit
  held : ∀ last, claims.held = some last →
    ∃ g policy rows seats roster chain, a.gen S = some g ∧ g.base ≤ last ∧ rosterOf roster = g.members ∧
      seated seats roster ∧ (∀ v ∈ votesOf rows, Heard H d0 x a S v) ∧
      tallied (K := Nat) (D := D) rows policy seats ⟨last⟩ chain

/-- A segment in which a quorum admitted a position of its own is installed. -/
theorem admitted_installed (B : Ballots H d0 x) (run : HeadRun H d0 (named id hashed) a) {g : Genesis Nat W} {p : Nat}
    (gen : a.gen S = some g) (own : g.base ≤ p) (held : Committed a S p) : ∃ t, a.installed S = some t := by
  obtain ⟨g', gen', A, quorum, each⟩ := held
  obtain ⟨k, member, yes⟩ := quorum_nonempty quorum
  have above := each k member yes
  have bounds := (reachable_inv B.hash run.reachable).acc_bounds S g k gen
  exact written_installed run.reachable gen
    (Nat.le_trans own (Nat.le_trans above (Nat.le_trans bounds.2.1 bounds.2.2.1)))

/-- **What the signatures of a commit proof say of the log is true.** -/
theorem faithful (B : Ballots H d0 x) (run : HeadRun H d0 (named id hashed) a) (bodies : Bodies id hashed a)
    (evidence : Evidence H d0 x a id hashed S claims) : Faithful a S claims where
  own := by
    intro c member reaches
    obtain ⟨attested, ⟨made⟩, rfl⟩ := evidence.commits c member
    rcases made.counted B run reaches with inside | held
    · exact .inl inside
    · obtain ⟨t, _, installed, _⟩ := made.installed B run reaches
      exact .inr ⟨⟨t, installed⟩, held⟩
  next := by
    intro T base commit found reaches
    obtain ⟨b, last, read, rfl, rfl, continues, edge, attested, ⟨made⟩, rfl⟩ := evidence.next T base commit found
    have own : ∀ g, a.gen (id b) = some g → g.base ≤ attested.commit.1 := by
      intro g gen
      rw [← bodies.checked read gen]
      exact reaches
    obtain ⟨t, _, installed, _⟩ := made.installed B run own
    obtain ⟨sr, closed, ends⟩ := bodies.sealed B.hash run read continues edge installed
    exact ⟨sr, closed, by omega⟩
  votes := by
    intro last found
    obtain ⟨g, policy, rows, seats, roster, chain, gen, own, members, seat, each, votes⟩ := evidence.held last found
    have held := quorum_admitted B gen members seat each votes
    exact ⟨admitted_installed B run gen own held, held⟩

/-- **A position that a commit proof shows is in the journal**, unless its segment ended in a declared loss below it. -/
theorem shown_in_journal (B : Ballots H d0 x) (run : HeadRun H d0 (named id hashed) a) (bodies : Bodies id hashed a)
    (evidence : Evidence H d0 x a id hashed S claims) {p : Nat} (own : ∀ g, a.gen S = some g → g.base ≤ p)
    (shown : claims.shown p) :
    p ≤ (journal a).head ∨
      ∃ loss, a.lost S = some loss ∧ (journal a).head = loss.through ∧ loss.through < p :=
  CommitEvidence.shown_in_journal B.hash run.reachable (faithful B run bodies evidence) own shown

end RTDB.Log.SignedCommits
