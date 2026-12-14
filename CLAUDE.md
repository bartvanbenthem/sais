# CLAUDE.md

Mandatory guidelines for all Rust code in this repository, new and changed.

## Priorities (in this order)

1. **Correctness and security.** Never weaken error handling, fail-closed
   behaviour, integrity checks, size limits, input validation,
   retry/ack semantics or logging for the sake of style.
2. **Good architecture.** Keep the existing crate and module boundaries.
   Readability work must not move logic into the wrong layer.
3. **Human readability and simplicity.**
4. **Performance**, last. Choose clear code over fast code unless a
   measured hot path or a documented limit (e.g. memory per request) needs it.

## Readability rules

### Async code: prefer owning over borrowing
- Pass **owned values** (`String`, `Bytes`, small structs) into async
  functions and spawned futures instead of threading `&str` / `&T`
  lifetimes across `.await`s. `.clone()` is fine; `Bytes` and `Arc` clones
  are cheap.
- Share long-lived state through `Arc` (`Arc<App>`, `AppState(Arc<Inner>)`,
  `Arc<dyn Trait>`). Prefer `Arc<dyn Trait>` over `Box<dyn Trait>` when the
  object is handed to futures, and avoid `&x as &dyn Trait` / `.as_ref()`
  casts.
- Short-lived `&self` and `&str` parameters on plain helpers are fine; do
  not clone just to avoid an ordinary borrow.
- Bundle values that travel together into a small owned struct instead of a
  tuple of references (e.g. `Location { bucket, key }` rather than
  `(&item.bucket, &item.key)`).

### Functions and control flow
- One function, one job. Split long handlers into named steps
  (`receive_request`, `validate_input`, `store_result`, ...). Aim for
  functions that fit on one screen.
- Prefer early returns (`let ... else`, `?`) over nested `match`/`if`.
- Pull inline closures and spawned blocks out of `main` into named
  `async fn`s (`housekeeping`, `handle_message`, `build_router`).
- No macros where a generic function works (e.g. `decode::<T>(msg)`).
- In loops with complex cursor movement, make every branch *return* the
  next position instead of mixing `continue` with fall-through increments.

### Naming and types
- Descriptive names: `request_id`, `result`, `location`; no
  single-letter names outside tiny closures and iterators.
- Named structs over tuples for anything with more than one meaning
  (`Window { minute, count }`, not `(i64, u32)`).
- Named constants for limits and magic numbers (`MAX_RETRIES`,
  `MAX_BODY_SIZE`), each with a short doc comment.
- Small constructors/helpers for repeated value construction
  (`Error::not_found`, `Response::rejected`).

### Avoid
- Clever iterator chains that need a second read; a `for` loop or a
  two-step `let` is fine.
- Duplicated logic. Put shared mapping in the crate or module that owns the
  types (e.g. wire <-> domain conversions live next to the wire types).
- New abstractions, traits or crates "for the future". Add them when a
  second real use exists.

### Comments
- Doc comments say *what* and *why* (references to design docs or issue
  numbers are welcome); do not narrate *how* line by line.
- Keep existing security and design rationale comments when moving code.

## Architecture boundaries (do not blur)
- Domain/model types: shared types only, no I/O.
- Business rules: pure functions where possible, no I/O; every rule is
  unit-testable.
- I/O layers (storage, database, network, queues): small APIs, no business
  rules.
- Code that parses untrusted input stays isolated from code that is trusted
  to act on the result.
- Respect the boundaries already present in the project; do not move logic
  across crates or modules to make it shorter.

## Verification (required before finishing)
```sh
cargo build --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets   # must stay at zero warnings
```
For refactors of parsing or validation code, keep behaviour identical and
prove it (existing tests, conformance fixtures, or a temporary differential
test against the old implementation).
