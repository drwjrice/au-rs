# AU v1 typed decoding

`au::streaming::StreamDecoder` is always available. Enable `features = ["serde"]`
on `au` for its typed methods, or `features = ["serde", "tokio"]` for typed
methods on `au::streaming::tokio::AsyncReader` as well.
Neither feature is enabled by default. `tokio` alone adds async callbacks only.
For `#[derive(serde::Deserialize)]`, add `serde = { version = "1", features = ["derive"] }`
to your own dependencies. AU doesn't enable derives or a Tokio runtime.

## Choose a reader

Run the examples with `cargo test --locked --all-features --doc`.

| Capability | Runnable example or test |
| --- | --- |
| Sync owned record loop, borrowed inspection and optional second pass | [StreamDecoder rustdoc](src/streaming.rs#L330) |
| Tokio owned and scoped steps through EOF (`rt` for the example) | [AsyncReader rustdoc](src/streaming/tokio.rs#L132) |
| Late tags, duplicate versions, validated skips, refill and terminal errors | [Stream tests](tests/serde_stream.rs) |
| Cancellation, offsets, temporary EOF and resume | [Tokio tests](tests/serde_stream.rs#L386) |
| Numbers, bytes, tuples, maps, enums, buffered timestamps and depth | [Deserializer tests](src/decoder/de/tests.rs) |

Both readers return `au::streaming::Step<T>`. Count `Header`, `DictionaryClear`,
`DictionaryAdd` and `Value(T)` as one record each. Subtract successive
`decoder.position()` or `reader.decoder().position()` values for encoded sizes.
`NeedMore` consumes no record.

- `next_deserialized::<T>()` decodes directly into a `DeserializeOwned` target.
  Use it when you want every value or need to retain the result.
- `next_scoped` calls a synchronous closure only for a complete value frame.
  Each `value.deserialize::<T>()` starts at the same root. Inline and dictionary
  borrows survive subsequent passes but cannot escape the closure. For example,
  project a borrowed tag and version in any field order, then decode an owned
  target only for matching records. That costs two passes for matches.
  An untouched value is validated with `IgnoredAny`; even skipped subtrees are
  checked for structure and references, not for your application schema.

**Wait for step success before publishing effects.** Visitors and closures can
run before a late error. The decoder checks one complete root, no trailing
payload and the terminator before returning a value. It cannot undo side effects.

## Refills and cancellation

Sync: drain to `NeedMore`, then `read_from` or `feed` (honor the accepted byte
count). Tokio: await either method; it refills until a record or a zero-byte
read. Dropping a pending future retains partial input without running the
visitor or closure. Once framed, decoding runs synchronously in the same poll
through return; no borrow crosses `.await` and a large record can delay other tasks.

A zero-byte read can mean temporary EOF, even mid-record. Keep the reader and
wait for more input before retrying. For finite input, call `finish()` after
draining at final EOF. Its incomplete-tail check does not latch.

## Value mapping and JSON compatibility

`is_human_readable()` is true. Direct decoding bypasses a JSON tree; check
these differences before switching consumers.

| AU v1 | Serde |
| --- | --- |
| Null, boolean | Unit or `None`, and `bool`. Non-null options visit `Some`. |
| Integer | `deserialize_any` gives nonnegative `u64` or negative `i64`. Integer targets, including `i128`/`u128`, check sign and range without a float intermediate. |
| Double | Native `f64` including NaN and infinities, which a JSON conversion may replace with null. |
| Inline or dictionary string | Strict UTF-8 for keys and text (including `deserialize_any`), no lossy replacement. Explicit byte visitors can borrow raw value bytes, even invalid UTF-8. |
| Timestamp | `u64` nanoseconds. You can derive `Deserialize` on your own `struct Timestamp(u64);`. This also accepts plain integers; `deserialize_any` and Serde buffering lose marker identity. |
| Array | Sequence or exact-length tuple, including mantissa/scale pairs. |
| Object | Map or struct with string keys. Derives handle aliases, renames, defaults and unknown fields. |

Typed decoding handles `u64::MAX` and `i64::MIN`. The legacy callback parser
can panic with overflow checks on a negative **varint** of magnitude 2⁶³;
the fixed-width negative marker uses wrapping negation.

Keys arrive in wire order. Derived structs normally reject duplicate known
fields, whereas standard maps and JSON object builders often keep the last.
Match projection and target rules for tags, aliases, versions and duplicates;
don't dispatch on the first occurrence alone.

Externally tagged enums use strings for unit variants and single-entry objects
for payloads. Internal, adjacent and untagged forms follow Serde derive rules.
An internally tagged derive can buffer the payload even when the tag comes first.

## Failure and limits

`au::error::DecodeError` reports the first failure via `kind()`, `message()`
and `position()` (zero-based absolute decompressed byte offset):

- `Format`: malformed AU or bad reference; offending or first missing byte.
- `Data`: type, range, UTF-8 or visitor rejection; current cursor if no finer location.
- `Limit`: record start for pending bytes, opening marker for excessive nesting.
- `Unsupported` is reserved.

Even a type mismatch or a suppressed scoped decode error is terminal. The
cursor stays at the failed record start. Later typed steps repeat the error;
callbacks and `finish()` surface it as a parse error. Tokio distinguishes
`AsyncError::Decode` from `AsyncError::Io`; refill I/O errors do not latch.

Each complete record must fit `max_pending`. This bounds pending input, not
dictionary storage, target allocations or Serde buffering. Repeated references
can expand into many owned strings. Typed decoding and skipping allow 256 open
arrays/objects (callbacks: 2,048); recursive visitors also need sufficient stack.

## Decoder benchmarks

Run `cargo bench --locked --features serde,tokio --bench au_bench -- typed` for
the [typed cases](benches/strings/typed.rs) added in `cc60865`. Timings report
the median of three run medians using the decoder from `6b5672e` with both
features enabled. These are in-memory decoder measurements, not application
speedups. Separate allocation counts include decoder setup and refill growth;
requested bytes count full reallocations, not peak memory.

| Input and path | µs | Allocation calls | Requested bytes |
| --- | ---: | ---: | ---: |
| 512 single-item batches, callbacks → JSON → owned | 462 | 6,169 | 2,277,494 |
| Same batches, direct owned | 185 | 1,558 | 1,777,534 |
| 4,096 nested items, late tag, direct full | 658 | 8,215 | 2,232,402 |
| Same, inspect then full | 814 | 8,216 | 2,232,410 |
| Same, projection only | 139 | 12 | 1,769,564 |
| Same, validated skip | 137 | 11 | 1,769,556 |

Doubling the nested input added one refill reallocation for projection and
skip. Internally tagged decoding took about 1,415 µs and 12,312 calls with the
tag first or last. Separately, the [counting callback control](benches/streaming/mod.rs)
(`streaming/small/feed/4096`, 8,192 elements) measured 866 µs at the Tokio-only
pin `b6af7bb` and 754 µs at `6b5672e` with both features. It does not construct
the typed output.

### Nested dispatch comparison

The [fixtures and internally tagged derive (D)](benches/strings/typed/dispatch.rs),
[manual callbacks (M)](benches/strings/typed/dispatch/manual.rs) and
[hybrid visitors (H)](benches/strings/typed/dispatch/hybrid.rs) use identical
input per shape. Small has 1,024 roots (512 notes and 512 collections of eight
children, 4,096 children total; 136,986 bytes). Large has one collection of
8,192 children (197,909 bytes). The [harness](benches/strings/typed.rs) checks
full owned values and end offsets before timing. Each iteration includes fresh
decoder setup, 64 KiB in-memory refills, output construction, `finish()` and
drop, excluding fixture generation and [validation](benches/strings/typed/dispatch/checks.rs).

Revision `45cb557`, rustc 1.95.0, Xeon w7-3465X pinned to CPU 12. Run once per
path in each order (M/D/H, D/H/M, H/M/D), substituting `manual`, `derive` or
`hybrid` for `PATH` (1 s warm-up, 2 s measurement, 10 samples per case):

```sh
taskset -c 12 cargo bench --locked --features serde,tokio --bench au_bench -- \
  '^typed/dispatch/(small|large)/PATH$' --warm-up-time 1 --measurement-time 2 --sample-size 10
```

Throughput uses encoded bytes and the median of the three run medians.
Independent allocation measurements per decode include reallocations in calls
and their full new sizes in requested bytes, not peak memory.

| Shape/path | Run medians (µs) | Median (µs) | MiB/s | Calls | Requested bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Small M | 670.994, 666.549, 671.662 | 670.994 | 194.696 | 4,305 | 2,078,740 |
| Small D | 1959.959, 1986.625, 1958.070 | 1959.959 | 66.654 | 14,033 | 4,263,252 |
| Small H | 844.768, 841.974, 843.489 | 843.489 | 154.881 | 4,305 | 2,078,740 |
| Large M | 996.751, 982.688, 996.281 | 996.281 | 189.445 | 5,487 | 2,609,289 |
| Large D | 3645.575, 3690.935, 3610.876 | 3645.575 | 51.773 | 21,873 | 6,454,345 |
| Large H | 1244.124, 1246.300, 1255.820 | 1246.300 | 151.441 | 5,487 | 2,609,289 |

Time gaps (A/B means A minus B in µs and as a percentage of B):

| Shape | D/M | H/M | H/D |
| --- | ---: | ---: | ---: |
| Small | +1288.965 (+192.10%) | +172.495 (+25.71%) | −1116.470 (−56.96%) |
| Large | +2649.294 (+265.92%) | +250.018 (+25.10%) | −2399.276 (−65.81%) |

On these inputs H matched M's allocation totals but took about 25% longer.
Both require `timestamp` then `kind` at the root and `kind` first in each
child. M maintains a callback state machine and field validation. H derives
payloads but still needs visitors, per-variant glue and duplicate checks for
already consumed keys. D needs no custom dispatch and accepts arbitrary field
order, at the cost of buffering here. The timing comparison covers early tags only.
