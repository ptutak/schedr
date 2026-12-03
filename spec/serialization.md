# serialization

## values

- `serialization/values/numbers` [built] (D105): Stored floats round-trip to the same bits; integers outside -2**63 to 2**64-1 fail where written (Literal integers and timedelta microseconds too).
- `serialization/values/nul` [built] (D106, D110): An output string or dict key holding NUL fails the attempt where it is encoded; in a command's `ProcessResult` stdout and stderr the agent replaces NUL with U+FFFD, the log file keeping the bytes.
- `serialization/values/tag-escape` [built] (D104): A user dict whose only key is a serialization tag is stored inside a `$dict` escape; output paths and literal dicts holding references pass through it.
- `serialization/values/naive-datetime` [built] (D60, D63): schedr refuses to store a naive datetime (one passed on from a Pydantic model), pointing to `AwareDatetime` or a time zone.
- `serialization/values/codec-package` [built] (D541): Encoding and decoding live in the top-level package `schedr_codec`, imported by `schedr` and `schedr_extension`, importing neither.

## types

- `serialization/types/references-built-as-parameter` [built] (D112): Structured arguments holding references are built as the parameter's type; a union takes its first fitting member of the same shape; missing or refused fields fail the attempt with `input_mismatch`.
- `serialization/types/event-classes` [built] (DN77): `Event` and `ReceivedEvent` are two unrelated classes to the codec, descriptions and schemas, each matched exactly; no annotation is rewritten.

## pydantic

- `serialization/pydantic/schemas` [built] (D59): Pydantic models are described by JSON Schema (serialization schemas for outputs, every field required; validation schemas for parameters); an output fits a parameter only when every value it can write is accepted, uncomparable constructs needing identical schemas; errors name the field.
- `serialization/pydantic/dates` [built] (D60): Pydantic dates, datetimes and durations fit schedr's tagged ones both ways; plain strings don't fit a date type without the schema format.
- `serialization/pydantic/read-back` [built] (D111): Stored model data is read back with `model_validate_json`, schedr's tags first written as Pydantic's JSON.
