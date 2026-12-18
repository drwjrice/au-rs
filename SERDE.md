# AU v1 typed decoding

**Owned and scoped decoding are available synchronously and with Tokio.** The non-default `serde`
feature enables Serde 1 independently of `tokio`. Derives and JSON comparisons
are dev-only. Typed decoding reuses the callback readers' framing,
dictionary and refill logic. A future serializer will use the same AU v1 wire
format as the manual writer.

## One record per step

`au::streaming::{StreamDecoder, Step, Value}` with `serde`:

```rust
enum Step<T> { Header, DictionaryClear, DictionaryAdd, Value(T), NeedMore }

fn next_deserialized<T: DeserializeOwned>(&mut self) -> Result<Step<T>, DecodeError>;
fn next_scoped<R>(&mut self, inspect: impl for<'de> FnOnce(&mut Value<'de>)
    -> Result<R, DecodeError>) -> Result<Step<R>, DecodeError>;
```

Count every step except `NeedMore` as one record. Measure encoded bytes by
subtracting successive `decoder.position()` or `reader.decoder().position()`
values (absolute byte offsets). `NeedMore` consumes no record. For finite input,
drain to `NeedMore` and check `finish()` at EOF; a live source can resume later.

```rust
// Sync, owned Event
loop {
    match decoder.next_deserialized::<Event>()? {
        Step::Value(event) => events.push(event),
        Step::Header | Step::DictionaryClear | Step::DictionaryAdd => metadata += 1,
        Step::NeedMore => {
            if decoder.read_from(&mut input, 65536)? == 0 {
                decoder.finish()?;
                break;
            }
        }
    }
}
```

The higher-ranked closure runs only for a complete value frame. Its handle
offers `deserialize<T: Deserialize<'de>>(&mut self)` from the start of the same
bounded payload. Inline and dictionary borrows survive subsequent passes, but
`R` cannot retain them. Targets and Serde buffering may still allocate. A
successful decode needs no extra validation pass. An untouched value is checked
with `IgnoredAny`. Suppressing a decode error cannot make the step succeed.

```rust
#[derive(serde::Deserialize)]
struct Tag<'a> { kind: &'a str, version: u32 }

// Sync, scoped projection in any field order, then optional second pass
let step = decoder.next_scoped(|value| {
    let tag: Tag<'_> = value.deserialize()?;
    if tag.kind == "update" && tag.version == 1 {
        value.deserialize::<Event>().map(Some)
    } else {
        Ok(None) // Step::Value(None): validated skip
    }
})?;
```

With `serde` + `tokio`, `au::streaming::tokio::AsyncReader` handles refills
until a record or temporary EOF (`Step::NeedMore`). Both methods return
`Result<Step<T>, AsyncError>` from the same module: `AsyncError::Io` carries
the refill error and `AsyncError::Decode` carries the latched `DecodeError`.

```rust
// Owned
let step = reader.next_deserialized::<Event>().await?;
// Scoped
let step = reader.next_scoped(|value| {
    let tag: Tag<'_> = value.deserialize()?;
    Ok(tag.kind == "update")
}).await?;
```

Pending refills can be cancelled and resumed. Once ready, decoding and the
closure run synchronously, with no payload borrow across `.await` and no
cancellation point before returning the step.

Success requires exactly one complete root, no trailing payload and a valid
frame terminator. Even if the scope reads nothing or a visitor stops early,
validate the whole root, including skipped nesting, keys, pairs, closers and
dictionary references, without building an intermediate tree. Advance once and
release the result only on success. **Stage external effects until then:**
visitors and closures may run before a late error; their effects cannot be
rolled back. Existing callbacks remain nontransactional.

## Value mapping

`is_human_readable()` returns `true`.

| AU v1                       | Serde                                                                                                                                                                                                               |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Null, boolean               | Unit or `None`, and `bool`. Non-null options visit `Some`; missing fields follow target defaults.                                                                                                                   |
| Integer                     | `deserialize_any` uses `u64` for nonnegative and `i64` for negative values. Check signed and unsigned targets including `i128` and `u128` for range and sign, without a float intermediate. No wider wire integers. |
| Double                      | Native `f64`, including NaN and infinities; no JSON null substitution.                                                                                                                                              |
| Inline or dictionary string | Strict UTF-8 for keys and text (including `deserialize_any`). Explicit byte visitors receive raw string value bytes, even invalid UTF-8. No separate binary marker.                                                 |
| Timestamp                   | `Timestamp(u64)` newtype in nanoseconds. `deserialize_any` yields `u64`; the newtype also accepts plain `u64` because buffering (e.g. internally tagged enums) loses marker identity.                               |
| Array                       | Sequence or exact-length tuple, including integer mantissa/scale pairs.                                                                                                                                             |
| Object                      | Map or struct with string keys. Honor aliases, renames, defaults and recursive unknown-field skipping.                                                                                                              |

Use conventional Serde enums: externally tagged unit names as strings and
payload variants as single-entry objects containing a value, array or object.
Internal, adjacent and untagged forms follow Serde's derive rules and may
buffer. Unknown variants follow the target's policy.

Deliver duplicate keys in wire order. Derived structs normally reject repeated
known fields; standard maps keep the last value. Projections must match the full
target's discriminator and version semantics, including aliases and duplicate
handling. Never select on the first occurrence alone.

## Failure and limits

`au::error::DecodeError` exposes `kind()` (`au::error::DecodeErrorKind`),
`position()` and `message()`. Pending-byte limits point to the record start.
Report the first error encountered, without rescanning for a higher-priority
cause: **format** (malformed AU or invalid reference), **data** (type, range,
UTF-8 or visitor rejection), **limit** (pending bytes or nesting), or
**unsupported** (unmapped Serde request). Use zero-based absolute stream byte
offsets: offending byte or first missing byte for format errors, opening marker
for excessive nesting, current cursor for visitor errors without a finer
location.

Every typed decode error, even a type mismatch on valid AU, is terminal. Latch
the first error, publish nothing and leave the position at the failed record's
start. Subsequent typed calls report it; callback calls and `finish()` surface
it through their existing parse-error paths. Reader I/O errors remain distinct
and do not latch as decode failures. `finish()` alone detecting an incomplete
tail remains a non-latching EOF check.

Serde decoding and skipping share a limit of 256 simultaneously open arrays
and objects. The 257th opening marker produces a limit error. Recursive Serde
visitors can use more stack than callbacks, whose limit remains 2,048. Actual
stack requirements depend on the target type and build profile.

Existing numeric edge cases (including
`i64::MIN` magnitude handling) require separate review before claiming coverage.
