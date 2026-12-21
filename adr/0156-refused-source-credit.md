# ADR 0156 – Initial credit crossing a refused Source

- **Status** Proposed
- **Date** 2026-12-20

## Decision

Narrow [ADR 0138](0138-errant-links.md) for a receiver that pipelines
its initial Flow before receiving a null Source and error Detach. This
occurs when Proton offers credit alongside an unsupported selector.
Ending the session here prevents the application from opening another
receiver after handling the refusal.

When returning a null Source with zero delivery count and no outstanding
deliveries, allow one Flow with delivery-count zero and explicit link
credit. Require no available count, transaction, drain or echo request.
Validate and apply the session windows. Ignore the link credit, consume
the allowance and preserve the original ten-second Detach deadline.
A second Flow or a different handle operation still triggers the existing
session error. Established links cancelled without a null Source and
publisher errors keep their previous behavior.

## Verification

Generate credit and session window values, repeated updates and invalid
initial grants. Verify deadline preservation, no transfers and session
closure after a second Flow. Exercise the sequence through the transport
fuzzer and instruction benchmark. Check that Proton can decline three
invalid selectors and open a working receiver on the same connection.
