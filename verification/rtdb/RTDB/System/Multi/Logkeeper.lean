import RTDB.Log.Logkeeper
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Multi

open _root_.Logkeeper.Ideal

def logkeeperChainStep (crypto : CryptoPrimitives) {Record : Type}
    (encode : crypto.Digest × Record → crypto.TaggedInput) (previous : crypto.Digest) (record : Record) :
    crypto.Digest := crypto.hash (encode (previous, record))

/-- The shared hash premise determines both fields of an injectively encoded Logkeeper chain step. -/
theorem logkeeper_chain_injective {params : Params} {env : Environment}
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Record : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) :
    ChainInjective (logkeeperChainStep env.crypto encode) := by
  intro previous next record other same
  exact Prod.mk.inj (encoding (shared.aCrypto.hashInjective same))

/-- Instantiate the log port with shared keeper identities and hashing, given reachability and ordered reads for the same state. -/
def logkeeperPort {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    {last : Nat} (observations : Log.Logkeeper.Reads state last) : Log.Port Record :=
  Log.Logkeeper.port (logkeeper_chain_injective shared encoding) execution observations

/-- Numbering a verified page from its first physical slot recovers the exact authenticated history on that interval. -/
theorem logkeeper_replay_page_matches_history {params : Params} {env : Environment} [DecidableEq env.Keeper]
    {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record Key : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record Key}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    (response : Log.Logkeeper.VerifiedPage (logkeeperChainStep env.crypto encode) initial state)
    (position : Nat) (record : Record) :
    (record, position) ∈ response.records.zipIdx (response.after + 1) ↔
      response.after < position ∧ position ≤ response.after + response.records.length ∧
        history state position = record := by
  have exactAt (index : Nat) (inside : index < response.records.length) :=
    (Log.Logkeeper.page_record_committed (logkeeper_chain_injective shared encoding) execution response index inside).1
  constructor
  · intro member
    obtain ⟨index, inZip, entry⟩ := List.getElem_of_mem member
    have inPage : index < response.records.length := by simpa using inZip
    rw [List.getElem_zipIdx] at entry
    obtain ⟨sameRecord, samePosition⟩ := Prod.mk.inj entry
    have actualPosition : position = response.after + index + 1 := by omega
    refine ⟨by omega, by omega, ?_⟩
    rw [actualPosition]
    exact (exactAt index inPage).trans sameRecord
  · rintro ⟨afterStart, throughEnd, sameHistory⟩
    let index := position - response.after - 1
    have inPage : index < response.records.length := by
      dsimp [index]
      omega
    have actualPosition : response.after + index + 1 = position := by
      dsimp [index]
      omega
    have bytes := exactAt index inPage
    rw [actualPosition] at bytes
    refine List.mem_iff_getElem.mpr ⟨index, by simpa using inPage, ?_⟩
    rw [List.getElem_zipIdx]
    exact Prod.ext (bytes.symm.trans sameHistory) (by omega)

theorem capped_fork_page_numbers_child_records_at_the_keeper_positions :
    let cap := 10
    let records := ([7, 9] : List Nat).zipIdx (cap + 1)
    (7, 11) ∈ records ∧ (9, 12) ∈ records ∧ (7, 21) ∉ records := by
  decide

end RTDB.System.Multi
