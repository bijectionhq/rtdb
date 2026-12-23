# Binding a relayed call to its client

**This is a proposal, and nothing in it is built.**

## The gap

A node that does not hold a database passes the client's call to a node of the same pool that does (`AdapterOpen` in `cell/src/peer.rs`).
It sends the client's capability chain, and it states the client's connection key and address in its own words.
The receiver checks the chain against that stated key.
So whoever has seen a chain and may open the relay can use it, without the client, until the leaf ends: at most 300 seconds.
The cell's ingress does the same towards every pool (`x-rtdb-routed-client-bin`).

## What the client signs and sends today

The client signs nothing for a call.
It sends a chain whose leaf names the digest of its TLS key, and it proves that key once, in the TLS handshake.
Only the process that ends the TLS connection sees that proof.

| Surface | Who ends TLS | What it learns | Who else is told |
|---|---|---|---|
| Native gRPC and Flight SQL at a node | The node | The client's key, from the handshake | For native writer calls and reads, the holder of the database, by the relay |
| Native gRPC through the ingress | The ingress | The same, and the certificate's pool | The node of the pool, and from there perhaps the holder |
| PostgreSQL | The node | The key, and a chain needs one | Nobody by the relay |
| A password or OIDC account | The node | A secret or a token, bound to no channel | Not part of this page |

## What TLS can give

- **The client's handshake signature** covers the transcript of one connection. A third party would need that transcript, and it says nothing of any call.
- **The exporter** (RFC 9266) gives both ends of one connection a common value, and our rustls has it (`export_keying_material`). The receiver behind the relay is no end of that connection. It cannot tell the true value from one that the relaying node made up. With TLS 1.2 it also needs the extended master secret.
- **So channel binding alone does not close the gap.** It helps only inside something that the client signs, and there the exporter is not needed.

## What would close it

The client signs each call with the key that its leaf names, and sends the signature beside the chain.
The signature covers the cell and pool, the method, the digest of the first message, the digest of the chain, a time and a nonce.
The relay passes it on unchanged, and the process that admits the chain checks it.
The stated connection key is then no longer needed: the leaf names the key, and the signature proves it.
A relaying node can still withhold a call or send it twice within the time that the signature allows.
A write carries its own retry key, so a second copy has no second effect. A read that is sent twice shows the same reader's data to a node that relayed it anyway.
A stream is bound by its first message only. What the relay adds later stays its word.

The client's address stays the word of the relay. It is used for limits and logs, and grants nothing.

## Cost

- **Client:** one signature for each call, and access to the private key outside the TLS library. A client whose key is in a hardware module or a sidecar signs there. Bijection is such a client and has to say whether it can.
- **Server:** one signature check for each call and a digest of its first message, at the front node or behind the relay. Not measured. A digest of a large write costs more than the check.
- **Wire:** a new header and a new required feature. All clients have to send it before it can be demanded, so this is a change with two releases, not one cutover.
- **Clocks:** the time window has to cover the client's clock. The leaf's own times have that premise today.

## What it is worth

- **Relay inside a pool: little.** The relaying node holds the keys and the log of its pool, and the relay reaches no other pool. It gains a false entry under another principal, and rights that the client has and the node's own calls lack.
- **Ingress: more.** It holds no key of any pool, and with the chains that it sees it can act as each of its clients in every pool that a chain covers.
- **Control: the same as the ingress.** A node can use a chain that it was shown for a birth or for a retry key, for the same 300 seconds ([signed consent](placement-consent-proposal.md)). One signature format can serve all three.

## Recommendation

Do not build it for the relay alone.
Build it when the ingress carries clients that do not trust it, or together with signed consent for births, with one signature format for both.
Shorter leaves cut the same gap at once and need no change here: the client chooses them, up to 300 seconds.
