---
status: todo
tags: [refactor, unsmell]
---
# UnsubscribeScripthash drops its error

## Goal
UnsubscribeScripthash in electrumx/network.go returns nothing. It prints a failed request to stdout ("dbg:") and drops it, so a caller cannot tell that the server kept the subscription.

## Next
Return an error, and decode and check the server's boolean result. Errors when the request fails or the server reports the scripthash was not subscribed.
