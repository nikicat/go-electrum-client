---
status: todo
tags: [refactor, unsmell]
---
# Three docs name the wrong identifier

## Goal
electrumx/network.go: the package doc says "Package electrum" on package electrumx; the doc on closeHeadersNotify names closeScripthashNotify; the doc on GetRawTransaction names GetTransaction.

## Next
The package doc states its design decision or goes. Delete the closeHeadersNotify doc (it restates the body). GetRawTransaction reads "Returns the transaction as raw hex."
