---
status: todo
tags: [refactor, unsmell]
---
# Eleven comments run past three lines

## Goal
In electrumx/network.go (readBufferSize, the listen and notify comments) and network_test.go (the regression test docs), eleven comments run past three lines. Most restate the mechanism or narrate history, e.g. readBufferSize describes "the previous 2016*80*16" buffer.

## Next
Per comment, by cause: keep the contract fact or measured reason in at most three lines, and drop the history and mechanism that the commits already record.
