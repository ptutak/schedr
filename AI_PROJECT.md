# AI_PROJECT: what is schedr's own

For coding agents, meant to be read whole: schedr's layout, checks, rules, release and this
machine. What holds for every Python + Rust project is in `AI_SETUP.md`, how to work with the user
in `AI_INSTRUCTIONS.md`, where things stand and the rules that hold only for now in `STATUS.md`.

Where something has one home, this file points there: pins and versions in `Cargo.toml`,
`pyproject.toml`, `rust-toolchain.toml` and the workflows, targets in `make help`, records in the
`project-docs` skill, old reasons in `archive/PROJECT.md` (read only).

## Layout

| Path | What |
|---|---|
| `crates/<name>/` | Rust, one crate per responsibility; `xtask` generates code; `design/code-map.md` is the overview |
| `python/schedr`, `python/schedr_extension` | the Python package (the wheel holds it and the binary) |
| `python/tests/` | `unit/` mirrors the package, `integration/`, `ui/` (Playwright) |
| `crates/schedr/tests/stress/` | the stress suite |
| `examples/` | tested examples; the docs include them |
| `docs/` | `01-start`, `02-dags`, `03-guide` by hand; the reference generated at build time |
| `schema/` | generated, committed (`make schema`) |
| `charts/`, `images/`, `scripts/` | Helm chart, image builds, scripts CI and make use |

## Checks

- **`make check`:** undone, pin, format, lint, schema, bugs, records, third-party and chart
  checks, unit tests with 85 % coverage per language, integration tests. Once, on the final state.
- **CI runs more:** docs (`make docs`, warnings fail), browser tests (`make test-ui`), the upgrade
  check (`make upgrade-check`), wheels and their smoke tests (`make smoke`, `make smoke-musl`;
  aarch64 and macOS on CI only), the sdist. Run the ones a step touches.
- **`make upgrade-check` before the push** of any change to `crates/schedr-db/migrations/` or to
  the code `schedr db migrate` runs (the user, 2026-12-03: M5.4c's listening rebuild passed
  `make check` and turned CI's upgrade job red), as UI steps run `make test-ui`.
- **While working:** `cargo clippy --keep-going --workspace --all-targets -- -D warnings`,
  `cargo nextest run -p <crate> --no-fail-fast`, the touched Python tests. The stress suite runs
  only with `--ignore-default-filter` (`.config/nextest.toml`); integration tests without their
  variables stop the run once, saying what to run.
- **By hand, the integration tests need** `SCHEDR_TEST_PYTHON=$(pyenv prefix)/bin/python` and
  `SCHEDR_TEST_POSTGRES_URL`; `make test-integration` starts the services (podman) and sets both.
- **Generated, after a change to:** the API or DAG JSON, `make schema`; `Cargo.lock`,
  `make third-party`; a record, `make records`; a bug, `make bugs`.

## Stress

On CI, not locally: `gh workflow run stress.yml` with a filter after a push, the full profile for
a release; scenarios 17-21 for a change to the master's recovery (lost workers, streams,
take-backs, moves), and grep the stress checks for assumptions it breaks. Up to 10 scenarios run at
once, the longest first, and one run at a time: a second waits, a third replaces it, so several
scenarios go in one filter. Locally only one quick scenario aimed at a feature. Compare CI runs
with CI runs, several of them: they vary. A claim of speed (faster, no slower) comes from the paired
job: `-f base=<ref>` with a filter, both builds in turn on one runner (docs/03-guide/11-stress.md).

## Rules of the code

- **Rust:** rustix for fcntl, flock and signals (no `unsafe`); functions up to 100 lines (clippy).
- **Python:** basedpyright on DAG code, besides ruff and mypy.
- **Tests:** multi-worker tests on Postgres (`postgres_database()`), roles as processes with
  `Cluster` (`crates/schedr/tests/support/`), TLS by `with_tls` and `schedr_tls::testing::TestCa`,
  port 0 for every port (`[ops] port` too). Browser tests don't count rows other tests also make.
- **Fault injection (D98):** a master operation that writes gets a `Scenario` run by
  `fail_each_write` (`crates/schedr-master/src/faults.rs`).
- **Migrations and the protocol until a real release** (the user, 2026-11-30): an rc or any
  pre-release is not a release. Every migration (`crates/schedr-db/migrations/`) and
  `PROTOCOL_VERSION` (`crates/schedr-proto/src/version.rs`) since the last real release's tag may
  be edited as needed; what shipped in one never is. An rc is never a reason for a new migration
  file, nor is an open one a limit: add one when it is the clearer shape. A migration changed
  after an rc needs another rc.
- **Extensions are controllers:** no backend-specific recovery in schedr, only protocol
  capabilities.
- **The trust model is decisions 520 and 547** (`docs/03-guide/23-trust.md`): nodes are trusted (a
  worker's process, plugins and tasks run as one user and can do what the worker can); a worker
  acts only as itself, on its own attempts. schedr is for automated workflows: manual runs are
  for diagnostics and administration, no step waits for a person; the UI, API and CLI are for
  administrators, who may do everything there (who signs in is decided in front of schedr). A
  review's trust boundaries are quoted from them; a worker misbehaving on its own attempts, or an
  administrator doing what an administrator can, isn't a finding.
- **The master's round:** a change to it updates `docs/03-guide/19-masters-round.md`.
- **How to bump a pin** (age check, changelog, SHA): `archive/PROJECT.md`, CI supply-chain pins.

## Release `X.Y.Z`

1. **Library updates, the last step before the release** (the user, 2026-12-08): every library
   across the repository (the Rust crates of `Cargo.toml` and `Cargo.lock`, the Python packages
   of `pyproject.toml` and `uv.lock`) updated to its newest version published **at least two
   weeks** before; a newer one waits for the next release. uv: `uv lock --upgrade
   --exclude-newer <date two weeks ago>`; Cargo has no such filter: each version `cargo update`
   picks is checked against its publish date on crates.io and held back with `--precise` where
   too new. Then the full checks (`make check`, `make test-integration`, `make test-ui`), the
   changes listed in `CHANGELOG.md`.
2. `CHANGELOG.md`'s `## X.Y.Z` section; `make upgrade-check`.
3. **Rehearsal,** required when the release adds a migration (D498): `version = "X.Y.Z-rc1"` in
   `Cargo.toml` (no dot after `rc`), `appVersion: "X.Y.Zrc1"` in `charts/schedr/Chart.yaml`,
   `cargo update -w`, `make schema`, `make third-party`; commit, tag `vX.Y.Zrc1`, push (TestPyPI, a
   pre-release, images).
4. **The release:** the same with `X.Y.Z`, tag `vX.Y.Z`; the user approves the `pypi` environment.
5. A version commit is pushed at once and `make check` run beside CI; tag when both pass.
6. **The Go library** (`go/`) has its own versions: when it changed, tag the same commit
   `go/vA.B.C` (its `go get` reads that tag) and never move it: Go's proxy keeps what it served.

After an upload the version is spent (PyPI refuses a file twice): fix and release the next, or
another rc. A job failing after it: `gh run rerun <id> --failed`. An image's first push to ghcr.io
is denied until its package is linked to the repository; a new package is private until made public.

## This machine

- WSL in mirrored networking: `127.0.0.1` goes over `loopback0`, which ufw must allow both ways.
  Containers with podman, not Docker. Port 8000 is taken; `make docs-serve` uses 8765.
- **Never apply anything to a cluster that isn't a local kind one,** always with an explicit
  `--context`, and ask first (an OpenShift "bradford-lab" context is real). The target cluster's
  Istio is REGISTRY_ONLY: internal calls go to Services (headless for workers).
- The pyenv environment `schedr-3.14.8` is shared with the user: no `uv sync` while they may run
  make. Python outside make:
  `export UV_PROJECT_ENVIRONMENT=$(pyenv prefix) UV_PYTHON=$(pyenv prefix)/bin/python; unset VIRTUAL_ENV`.
- A fresh binary by hand: `SCHEDR_BIN=$PWD/target/debug/schedr`. Roles need certificates, or
  `SCHEDR_CONFIG__TLS__MODE=mesh`; standalone never uses TLS.
- `target/` grows: `make target-size` cleans it; check free space on Windows' C: before big builds.

## Libraries

Dependencies added since 2026-11-09 (earlier ones: `archive/PROJECT.md`, Libraries). One the user
decides is also a decision.

| Need | Choice | Why | Not chosen |
|---|---|---|---|
