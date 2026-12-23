# Signed consent for Create and inherited Attach

This is a proposal, and nothing in it is built.
It changes the client wire, so the owner decides.

## What it closes

Control verifies the capability chain of a relayed Create or Attach.
The chain says who the caller is and what it may order, and not what it did order.
A compromised data node that has served a caller can bring another order under the caller's chain until the leaf expires, at most 5 minutes.
A fresh-audience Attach has no such gap, because the client signs `CopyPublication` over it.

## The statement

The client signs one COSE_Sign1 statement with the key that its chain names, under a domain of its own per verb.

| Field | Create | Inherited Attach |
|---|---|---|
| Cell | yes | yes |
| Database id | the id to be born | the child |
| Birth key | yes | no, the prepared child records it |
| Retry key | all bytes | the fork retry key |
| Name | yes | yes, or none |
| Pool class, database class | yes | no |
| Audience and explicit ceilings | yes | yes |
| Birth statement, history window, stale-work bound, census register, custody epoch | yes | no |

The request carries it with the SubjectPublicKeyInfo of the key.
Control opens it against the order that the node brought, and admits the chain for the key that signed.
It names no pool, because Control chooses the pool among those that the chain covers.

## Retry and clock

The statement holds the retry key and no time of its own.
A repeat of the same order sends the same statement, with a new chain where the old one expired.
A client whose key changed signs again, and the member key of the chain keeps the receipt.
The retry key of a Create states when it was made and expires after about a day. A fork retry key ends with its reservation. So an old statement orders nothing new.

## What it costs a client

One signature for each order, access to its private key outside TLS, and the exact encoding, for which the conformance vectors would carry cases.
A client whose TLS key cannot sign application data needs another key in its chain.

## What stays open

A node can hold an order back or delay it until the retry key expires.
A node can still lie about the account of a chain that an account bears.
`CreateInstallation` has no chain and gets nothing from this.
