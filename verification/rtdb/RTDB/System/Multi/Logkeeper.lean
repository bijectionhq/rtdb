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
    (shared : Assumptions params env crashRestart storage objectStore deterministic) {Writer Record : Type}
    {encode : env.crypto.Digest × Record → env.crypto.TaggedInput}
    (encoding : Function.Injective encode) {initial : env.crypto.Digest} {state : Sys env.Keeper Writer Record}
    (execution : Reachable (logkeeperChainStep env.crypto encode) initial state)
    {last : Nat} (observations : Log.Logkeeper.Reads state last) : Log.Port Record :=
  Log.Logkeeper.port (logkeeper_chain_injective shared encoding) execution observations

end RTDB.System.Multi
