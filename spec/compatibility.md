# Client compatibility

A server adapter lets existing training scripts log scalar metrics by changing the client’s base URL. The client stays installed in the training environment. The tracker owns its data model, storage, queries and user interface.

## Interface boundary

Translate run setup, configuration, metric history, summary updates and file uploads to native operations. Represent each incoming history line by its offset so a retried request can overlap an earlier batch. Handle unsupported operations explicitly and warn when a value cannot be stored.

## Verification plan

Run the client against a local endpoint and compare every stored value with the original series. Check duplicate delivery, interrupted uploads, non-finite numbers and restart behavior.

Check integrations with Hugging Face Trainer, Lightning and `prime-rl` separately. A successful scalar test tells us little about tables or shared runs.

A client can discard older steps before sending them. Use the native attempt model for rewinds, forks and per-host writers.

Profiler data needs its own import path. Preserve rank and step when handing traces to Perfetto.

Test Levanter capture with a fork, multiple checkpoint inputs and an evaluation written alongside the training step.
