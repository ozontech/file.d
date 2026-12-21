# Guarantees

## Delivery semantics

File.d provides **at-least-once** delivery for persistent inputs (for example
`file`, `dmesg`, `journalctl`, `kafka`).

This means:

- An event is considered delivered and its input offset is committed **only**
  after the output plugin has successfully processed it (e.g. written it to a
  file, sent it over HTTP, inserted it into a database, uploaded it to S3).
- If file.d stops before an event is committed — due to a crash, a critical
  error or a graceful shutdown — the input offset is **not** advanced, so the
  event is re-read and re-delivered after restart.
- As a result, **duplicates are possible**. Downstream systems must tolerate
  receiving the same event more than once.

## Critical errors and graceful shutdown

When a plugin reports a critical error via `OnCriticalError`:

1. The pipeline marks itself as stopping and stops the event stream
   (`streamer.stop`).
2. The critical error is propagated to the main loop, which performs a graceful
   shutdown of all pipelines.
3. Batches that were being delivered at the moment of the failure are **not
   committed**: input offsets are not advanced for them, so their events are
   re-read on restart.

This is intentional: a failed event must never be silently dropped or marked as
delivered. Duplicates are acceptable, data loss is not.
