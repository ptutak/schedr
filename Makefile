# If .python-version selects a pyenv(-virtualenv) environment, make uv install into
# and run from it instead of creating .venv. Without pyenv, uv's defaults apply.
PYENV_PREFIX := $(shell pyenv prefix 2>/dev/null)
ifneq ($(PYENV_PREFIX),)
export UV_PROJECT_ENVIRONMENT := $(PYENV_PREFIX)
export UV_PYTHON := $(PYENV_PREFIX)/bin/python
unexport VIRTUAL_ENV
endif
# make syncs as CI does, also under a shell's UV_NO_SYNC (set for quick `uv run`s by hand):
# the integration tests run the binary installed in the environment, rebuilt by the sync.
unexport UV_NO_SYNC

.PHONY: demo-kind demo-kind-down demo-kind-postman demo-kind-postman-down chaos-kind distributed standalone-clean image-slim image-alpine image-slim-alpine server-image-alpine demo demo-image demo-check demo-down demo-clean help setup fmt fmt-check lint schema schema-check bugs bugs-check undone-check records records-check third-party third-party-check docs docs-dist docs-serve test test-rust test-python test-go test-integration test-ui upgrade-check stressstandalone standalone-separate-ui showcase smoke smoke-musl image server-image image-requirements chart-check pin-check check clean target-size

help:            ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-12s %s\n",$$1,$$2}'

# Rust test coverage: unit-test files (`src/**/tests.rs`) and `main.rs` (only calls into the
# library) aren't counted; see archive/PROJECT.md, Repository and tooling: Testing.
COVERAGE_MIN := 85

# Integration tests: the Python with `schedr` installed (for the real runner, found through uv
# inside the recipe, where the uv settings above apply) and a throwaway Postgres container; see
# archive/PROJECT.md, Repository and tooling: Testing.
# postgres:17.6-alpine, created 2025-10-15 (archive/PROJECT.md, CI supply-chain pins).
POSTGRES_IMAGE := docker.io/library/postgres:17.6-alpine@sha256:ef257d85f76e48da1c64832459b59fcaba1a4dac97bf5d7450c77753542eee94
# vault:2.1.2, created 2026-10-07: the Vault storage's tests (dev mode, on the host's network so
# it reaches the tests' fake Kubernetes API on 127.0.0.1).
VAULT_IMAGE := docker.io/hashicorp/vault:2.1.2@sha256:c2f666266f383d2cf424d86b8bb8ce7d065562173ffec2b476d762943608bb55
# Podman when installed (Docker's port forwarding doesn't work everywhere, e.g. the snap
# under WSL), else Docker; override with `make test-integration CONTAINER=docker`.
# The typed connections' servers (decision 185): mysql:8.4.11, created 2026-10-19; mongo:7.0.45,
# created 2026-10-26 (8.x won't start on Linux 6.19+, as CI's runners have: SERVER-121912);
# linuxserver/openssh-server:10.3_p1-r2-ls242, created 2026-11-05 (Alpine's fix of sshd's
# password bypass, its advisory of the same day);
# mariadb:11.8.9 (decision 196), created 2026-10-26.
MYSQL_IMAGE := docker.io/library/mysql:8.4.11@sha256:0f51e63e537a1f176423fa03ef559aabe6fa4372a53160a44bc7e75da7d15364
MARIADB_IMAGE := docker.io/library/mariadb:11.8.9@sha256:c4124d1afa875e47f2892edf26b482fa54f796e2f342d3717a04ca091a22a9bd
MONGO_IMAGE := docker.io/library/mongo:7.0.45@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4
# The buses' test brokers (decision note 89): Kafka 4.4.0 (KRaft, one node) and RabbitMQ 4.4.1,
# by their index digests (2026-12-04).
KAFKA_IMAGE := docker.io/apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
RABBITMQ_IMAGE := docker.io/library/rabbitmq:4.4.1-alpine@sha256:c71e1fed771e837b535e8dc6f54f09b6048190b71e85003d02afc07e6542f0df
# RabbitMQ as its own user (the image's, 100:101) on a tmpfs: in rootless podman its anonymous
# volume sometimes left its cookie unreadable (eacces), and it exited at start (B347).
RABBITMQ_RUN := --user 100:101 --tmpfs /var/lib/rabbitmq:rw,mode=0777
SSH_IMAGE := docker.io/linuxserver/openssh-server:10.3_p1-r2-ls242@sha256:aa4e1b3916e8555f24e574e6108b0b89a1b20362b0a11800a71280b45999649e
CONTAINER ?= $(shell command -v podman >/dev/null 2>&1 && echo podman || echo docker)
# A recipe's cleanup on exit (its EXIT trap) begins with `set +e`: under the recipe's `set -e` a
# failing step (podman's `rm -f` of a container that isn't there exits 125, `kill` with no job 2)
# would end the shell at once with its own code, the rest of the cleanup skipped and the recipe's
# status lost (B376). `-v` removes a container's volumes too, a database's files among them.
# python/tests/unit/test_makefile_cleanup.py checks each such trap.

# Port for make docs-serve; override with e.g. `make docs-serve DOCS_PORT=9000`.
DOCS_PORT ?= 8765
# `make check` cleans target/ first (before anything builds, even with -j) when it holds more
# than this (Cargo never deletes old
# artifacts: every dependency or feature change leaves a copy of everything above it).
TARGET_MAX_GIB ?= 50
# The same for each other worktree of this repository (each has a target/ of its own).
WORKTREE_TARGET_MAX_GIB ?= 20
# The integration tests' pytest processes (pytest-xdist).
PYTEST_WORKERS ?= 6
LLVM_COV_IGNORE := '(^|/)(tests|main)\.rs$$'

setup:           ## Install dev tools, Python dev deps and pre-commit hooks
	rustup component add llvm-tools-preview
	command -v cargo-nextest >/dev/null || cargo install --locked cargo-nextest
	command -v cargo-llvm-cov >/dev/null || cargo install --locked cargo-llvm-cov
	uv sync
	uv run pre-commit install

fmt:             ## Format Rust, Go and Python code
	cargo fmt --all
	gofmt -w go
	uv run ruff format python examples scripts
	uv run ruff check --fix python examples scripts

fmt-check:       ## Verify formatting without changing files
	cargo fmt --all -- --check
	@test -z "$$(gofmt -l go)" || { echo "not formatted (gofmt -w go):"; gofmt -l go; exit 1; }
	uv run ruff format --check python examples scripts

# DAG code as authors write it (decision 57): the example DAGs and the typing checks.
DAG_TYPED = $(filter-out %/conftest.py,$(filter-out examples/test_% examples/docs/test_%,$(wildcard examples/*.py examples/docs/*.py))) python/tests/typing/dag_types.py python/tests/typing/extension_types.py
# The demo's DAG folder apart: its `connections` module is another than examples/docs/'s.
DEMO_DAGS = $(wildcard examples/demo/dags/*.py)
# The greenhouse showcase's DAG folder apart too, for the same reason.
SHOWCASE_DAGS = $(wildcard examples/showcase/dags/*.py)
# Extensions' DAGs, and their plugins (the stress suite's chaos plugin too): programs
# (`schedr-ext-*`, no `.py`), read by mypy as scripts and by basedpyright as `.py` copies under
# target/ (it reads `.py` files only).
EXTENSION_DAGS = $(wildcard examples/extensions/*.py)
PLUGINS = $(wildcard examples/extensions/*/schedr-ext-*) crates/schedr/tests/stress/schedr-ext-chaos
# A plugin imports the modules beside it (an extension's interface, counter_api.py): mypy looks
# in its folder, and they are copied beside the copies.
PLUGIN_MODULES = $(wildcard examples/extensions/*/*.py)
PLUGIN_PATH = examples/extensions/counter
PLUGIN_COPIES = target/plugin-types

lint:            ## Run clippy, ruff, mypy, mypy and basedpyright over DAG code and extension plugins, shellcheck over the shell scripts
	cargo clippy --workspace --all-targets -- -D warnings
	uv run ruff check python examples scripts
	uv run mypy
	uv run mypy --strict $(DAG_TYPED)
	uv run mypy --strict $(DEMO_DAGS)
	uv run mypy --strict $(SHOWCASE_DAGS)
	# A DAG imports its extension's interface through its root (examples/).
	MYPYPATH=examples uv run mypy --strict $(EXTENSION_DAGS)
	MYPYPATH=$(PLUGIN_PATH) uv run mypy --strict --scripts-are-modules $(PLUGINS)
	uv run basedpyright --project pyproject.toml
	mkdir -p $(PLUGIN_COPIES)
	rm -f $(PLUGIN_COPIES)/*.py
	for plugin in $(PLUGINS); do cp "$$plugin" "$(PLUGIN_COPIES)/$$(basename "$$plugin" | tr - _).py"; done
	cp $(PLUGIN_MODULES) $(PLUGIN_COPIES)/
	uv run basedpyright --project pyproject.toml $(PLUGIN_COPIES)/*.py
	uv run ruff check $(PLUGIN_COPIES)
	# Tracked and new scripts alike (agy's review of M5.2i7: a new one was skipped till staged).
	shellcheck -x $$(git ls-files --cached --others --exclude-standard '*.sh')

schema:          ## Regenerate the committed files under schema/
	cargo xtask schema

schema-check:    ## Fail if the files under schema/ are out of date
	cargo xtask schema --check

bugs:            ## Regenerate BUGS.md from bugs/
	python3 scripts/bugs.py render

bugs-check:      ## Fail if a bug's file is invalid or BUGS.md is out of date
	python3 scripts/bugs.py check

undone-check:    ## Fail if the changes not committed remove the last commit's lines (B190; SCHEDR_UNDO_OK=1 if meant)
	python3 scripts/undone.py

records:         ## Regenerate PLAN.md, DECISIONS.md and the generated blocks from plan/, decisions/, questions/
	python3 scripts/records.py render

records-check:   ## Fail if a record is invalid or missing, an anchor is gone, or a generated view is stale
	python3 scripts/records.py check

third-party:     ## Write LICENSE-THIRD-PARTY (the binary's crates' licences) from Cargo.lock
	cargo fetch --locked
	python3 scripts/third_party.py

third-party-check: ## Fail if LICENSE-THIRD-PARTY is out of date
	cargo fetch --locked
	python3 scripts/third_party.py --check

docs:            ## Build the documentation site into site/ (from scratch; fails on any warning)
	cargo xtask docs-sources
	RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --exclude xtask
	rm -rf site
	uv run --group docs sphinx-build -W --keep-going -q -b html docs site
	cp -r target/doc site/rust

docs-serve: docs ## Build the docs and serve them at http://localhost:$(DOCS_PORT)
	uv run python -m http.server --directory site $(DOCS_PORT)

test-rust:       ## Run Rust unit tests with coverage (fails below COVERAGE_MIN)
	cargo llvm-cov nextest --workspace --ignore-filename-regex $(LLVM_COV_IGNORE) \
		--fail-under-lines $(COVERAGE_MIN) -E 'not kind(test)'
	cargo test --workspace --doc

test-python:     ## Run Python unit tests with coverage (fails below COVERAGE_MIN)
	uv run pytest python/tests/unit --cov --cov-report=term-missing --cov-fail-under=$(COVERAGE_MIN)

# The Go library (go/): its own module. go.mod names the Go it needs; an older `go` fetches it.
test-go:         ## Vet the Go library and run its unit tests, schedr's wire vectors among them
	cd go && go vet ./... && go vet -tags integration ./... && go test -race ./...

test: test-rust test-python test-go  ## Run all unit tests

test-integration: ## Run integration tests (real processes, the binary; Postgres, Vault, MySQL, MariaDB, Mongo, an SSH server, Kafka and RabbitMQ in containers)
	@set -e; \
	cargo nextest run --workspace -E 'kind(test) & not binary(stress)' --no-run; \
	: "the build's writes reach the disk before the tests start, or Postgres's fsyncs wait behind them (B6);"; \
	: "this filesystem only (the build's and the containers' disk): a plain sync waits on every mount, /mnt/c too"; \
	sync -f .; \
	name=schedr-test-pg-$$$$; vault=schedr-test-vault-$$$$; \
	mysql=schedr-test-mysql-$$$$; mariadb=schedr-test-mariadb-$$$$; \
	mongo=schedr-test-mongo-$$$$; sshd=schedr-test-ssh-$$$$; \
	kafka=schedr-test-kafka-$$$$; rabbit=schedr-test-rabbitmq-$$$$; \
	keys=$$(mktemp -d); \
	: "set before any container starts: a start failing leaves none behind"; \
	trap 'set +e; $(CONTAINER) rm -fv '$$name' '$$vault' '$$mysql' '$$mariadb' '$$mongo' '$$sshd' '$$kafka' '$$rabbit' >/dev/null 2>&1; rm -rf '$$keys EXIT; \
	: "room for 12 tests at once, each a master and a webserver with pools of their own (B280)"; \
	$(CONTAINER) run -d --rm --name $$name -e POSTGRES_PASSWORD=schedr -p 127.0.0.1::5432 \
		$(POSTGRES_IMAGE) -c max_connections=500 >/dev/null; \
	vault_port=$$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'); \
	$(CONTAINER) run -d --rm --name $$vault --network host -e VAULT_DEV_ROOT_TOKEN_ID=root \
		-e VAULT_DEV_LISTEN_ADDRESS=127.0.0.1:$$vault_port -e SKIP_SETCAP=1 $(VAULT_IMAGE) >/dev/null; \
	ssh-keygen -q -t ed25519 -N '' -C schedr-test -f $$keys/id_ed25519; \
	$(CONTAINER) run -d --rm --name $$mysql -e MYSQL_ROOT_PASSWORD=schedr -p 127.0.0.1::3306 \
		$(MYSQL_IMAGE) >/dev/null; \
	$(CONTAINER) run -d --rm --name $$mariadb -e MARIADB_ROOT_PASSWORD=schedr -p 127.0.0.1::3306 \
		$(MARIADB_IMAGE) >/dev/null; \
	$(CONTAINER) run -d --rm --name $$mongo -p 127.0.0.1::27017 $(MONGO_IMAGE) >/dev/null; \
	$(CONTAINER) run -d --rm --name $$sshd -e USER_NAME=schedr \
		-e PUBLIC_KEY="$$(cat $$keys/id_ed25519.pub)" -p 127.0.0.1::2222 $(SSH_IMAGE) >/dev/null; \
	: "Kafka advertises the host's port, so it is chosen first, and listens on it inside too:"; \
	: "a client in the container (the readiness probe) reaches what is advertised"; \
	kafka_port=$$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'); \
	$(CONTAINER) run -d --rm --name $$kafka -p 127.0.0.1:$$kafka_port:$$kafka_port \
		-e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
		-e KAFKA_LISTENERS=PLAINTEXT://:$$kafka_port,CONTROLLER://:9093 \
		-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$$kafka_port \
		-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
		-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
		-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
		-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
		-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
		$(KAFKA_IMAGE) >/dev/null; \
	$(CONTAINER) run -d --rm --name $$rabbit -p 127.0.0.1::5672 $(RABBITMQ_RUN) \
		-e RABBITMQ_DEFAULT_USER=schedr -e RABBITMQ_DEFAULT_PASS=schedr $(RABBITMQ_IMAGE) >/dev/null; \
	port=$$($(CONTAINER) port $$name 5432/tcp | head -1 | sed 's/.*://'); \
	until $(CONTAINER) exec $$name psql -h 127.0.0.1 -U postgres -c 'select 1' >/dev/null 2>&1; do \
		sleep 0.5; done; \
	export SCHEDR_TEST_POSTGRES_URL=postgres://postgres:schedr@127.0.0.1:$$port/postgres; \
	until curl -sf http://127.0.0.1:$$vault_port/v1/sys/health >/dev/null; do sleep 0.5; done; \
	export SCHEDR_TEST_VAULT_URL=http://127.0.0.1:$$vault_port SCHEDR_TEST_VAULT_TOKEN=root; \
	mysql_port=$$($(CONTAINER) port $$mysql 3306/tcp | head -1 | sed 's/.*://'); \
	mariadb_port=$$($(CONTAINER) port $$mariadb 3306/tcp | head -1 | sed 's/.*://'); \
	mongo_port=$$($(CONTAINER) port $$mongo 27017/tcp | head -1 | sed 's/.*://'); \
	ssh_port=$$($(CONTAINER) port $$sshd 2222/tcp | head -1 | sed 's/.*://'); \
	: "MySQL's first start runs a server without networking, then the real one: wait on TCP"; \
	until $(CONTAINER) exec $$mysql mysqladmin ping --protocol=TCP -h 127.0.0.1 -uroot -pschedr \
		--silent >/dev/null 2>&1; do sleep 1; done; \
	until $(CONTAINER) exec $$mariadb mariadb-admin ping --protocol=TCP -h 127.0.0.1 -uroot \
		-pschedr --silent >/dev/null 2>&1; do sleep 1; done; \
	: "the CA of the certificate MySQL made itself, for the TLS tests"; \
	$(CONTAINER) cp $$mysql:/var/lib/mysql/ca.pem $$keys/mysql-ca.pem; \
	until $(CONTAINER) exec $$mongo mongosh --quiet --eval 'db.runCommand({ping: 1}).ok' \
		>/dev/null 2>&1; do sleep 0.5; done; \
	until ssh-keyscan -p $$ssh_port 127.0.0.1 > $$keys/known_hosts 2>/dev/null \
		&& [ -s $$keys/known_hosts ]; do sleep 0.5; done; \
	export SCHEDR_TEST_MYSQL_URL=mysql://root:schedr@127.0.0.1:$$mysql_port/mysql; \
	export SCHEDR_TEST_MYSQL_CA=$$keys/mysql-ca.pem; \
	export SCHEDR_TEST_MARIADB_URL=mysql://root:schedr@127.0.0.1:$$mariadb_port/mysql; \
	: "MariaDB's own client, run in its container, reading an option file from stdin"; \
	export SCHEDR_TEST_MARIADB_EXEC="$(CONTAINER) exec -i $$mariadb"; \
	export SCHEDR_TEST_MONGO_URI=mongodb://127.0.0.1:$$mongo_port/; \
	export SCHEDR_TEST_SSH="127.0.0.1:$$ssh_port" SCHEDR_TEST_SSH_USER=schedr; \
	export SCHEDR_TEST_SSH_KEY_FILE=$$keys/id_ed25519 SCHEDR_TEST_SSH_KNOWN_HOSTS=$$keys/known_hosts; \
	export SCHEDR_TEST_PYTHON=$$(uv run python -c 'import sys; print(sys.executable)'); \
	test -x "$$SCHEDR_TEST_PYTHON"; \
	tries=0; until $(CONTAINER) exec $$kafka /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server 127.0.0.1:$$kafka_port --list >/dev/null 2>&1; do \
		tries=$$((tries + 1)); [ $$tries -lt 60 ] || { echo "Kafka not ready after 60 tries" >&2; exit 1; }; \
		sleep 1; done; \
	export SCHEDR_TEST_KAFKA=127.0.0.1:$$kafka_port; \
	tries=0; until $(CONTAINER) exec $$rabbit rabbitmq-diagnostics -q ping >/dev/null 2>&1; do \
		tries=$$((tries + 1)); [ $$tries -lt 120 ] || { echo "RabbitMQ not ready after 120 tries" >&2; exit 1; }; \
		sleep 1; done; \
	rabbit_port=$$($(CONTAINER) port $$rabbit 5672/tcp | head -1 | sed 's/.*://'); \
	printf schedr > $$keys/rabbitmq-password; \
	export SCHEDR_TEST_RABBITMQ="amqp://schedr@127.0.0.1:$$rabbit_port/%2f"; \
	export SCHEDR_TEST_RABBITMQ_PASSWORD_FILE=$$keys/rabbitmq-password; \
	: "the Go library's federation, and its buses against the brokers"; \
	(cd go && go build -o $$keys/go-peer ./internal/peer); \
	export SCHEDR_TEST_GO_PEER=$$keys/go-peer; \
	(cd go && go test -tags integration -count=1 ./bus/...); \
	cargo nextest run --workspace -E 'kind(test) & not binary(stress)'; \
	: "several processes; the tests sharing the containers' names stay on one (xdist_group)"; \
	uv run pytest python/tests/integration examples -n $(PYTEST_WORKERS) --dist loadgroup

# The upgrade check (decision 498, scripts/upgrade_check.py): the newest release at or below
# the tree's version, from PyPI, fills a database (every table) with its own docs examples; this
# tree migrates it (no table may lose a row) and reads it back. On SQLite, then on a Postgres
# in a container. Needs the release's tag (`git fetch --tags`) and the network (PyPI).
upgrade-check:   ## Migrate a database the previous release filled, on SQLite and Postgres (PyPI, the tags)
	@set -e; \
	cargo build -p schedr; \
	uv run --no-sync python scripts/upgrade_check.py --binary target/debug/schedr; \
	name=schedr-upgrade-pg-$$$$; \
	trap 'set +e; $(CONTAINER) rm -fv '$$name' >/dev/null 2>&1' EXIT; \
	$(CONTAINER) run -d --rm --name $$name -e POSTGRES_PASSWORD=schedr -p 127.0.0.1::5432 \
		$(POSTGRES_IMAGE) >/dev/null; \
	port=$$($(CONTAINER) port $$name 5432/tcp | head -1 | sed 's/.*://'); \
	until $(CONTAINER) exec $$name psql -h 127.0.0.1 -U postgres -c 'select 1' >/dev/null 2>&1; do \
		sleep 0.5; done; \
	$(CONTAINER) exec $$name psql -h 127.0.0.1 -U postgres -qc 'CREATE DATABASE upgrade'; \
	uv run --no-sync python scripts/upgrade_check.py --binary target/debug/schedr \
		--database postgres://postgres:schedr@127.0.0.1:$$port/upgrade

# The web UI's browser tests (decision 27A): a standalone with the example DAG and a finished
# run, driven by Playwright's Chromium (downloaded once, into ~/.cache/ms-playwright). Kept out
# of `check` for that download; CI runs it as a job of its own.
test-ui:         ## Run the web UI's browser tests (Playwright, Chromium)
	cargo build -p schedr
	uv sync --group ui-test
	uv run --no-sync playwright install chromium
	SCHEDR_BIN=$(abspath target/debug/schedr) uv run --no-sync pytest python/tests/ui

# A local standalone for trying things by hand (development only): the debug binary just
# built, the Python of `uv sync` (with schedr installed) for DAG files and tasks, SQLite and the
# worker's data in .schedr/ in this repository (git-ignored; open .schedr/schedr.db in an IDE),
# the DAGs of DAGS (default examples/). The API on LISTEN:8080, all addresses by default so it
# can be reached from outside WSL (it signs no one in, auth mode none: LISTEN=127.0.0.1 on a
# network you don't trust; `schedr dags list` works without --server with either), ops on 8090.
# Ctrl-C stops it; `make standalone-clean` starts afresh. Python tasks fork from a fork server as the chart's do
# (FORK_SERVER=false: spawned, as the configuration's default; Linux only), the preloaded one
# importing PRELOAD (the libraries the examples' DAG files use; a JSON list, `[]` for the bare
# server alone), so a forked task doesn't import them itself. Both servers load all of schedr,
# with pydantic, on their own.
DAGS ?= examples
STANDALONE_DIR ?= .schedr
LISTEN ?= 0.0.0.0
FORK_SERVER ?= true
PRELOAD ?= ["sqlite3", "asyncio", "json", "shutil", "tempfile", "random"]

# The docs examples' configuration (the notification channels and URLs) and secrets, as
# examples/test_docs.py gives them.
STANDALONE_CONFIG := $(abspath examples/standalone.toml)
STANDALONE_SECRETS := "etl/db password=s3cret-db-password" "etl/api token=s3cret-api-token" \
	"tenants/acme api_key=s3cret-acme-key" "greenhouse/devices token=s3cret-device-token" \
	"backup/target token=s3cret-backup-token"
# `prepare DIR`, a shell function for a standalone whose SQLite database is DIR/schedr.db: a
# secret key made once in DIR/secret.key (`SCHEDR_SECRET_KEY`), and STANDALONE_SECRETS set
# where missing (listed, never decrypted: one written under another key is kept). The database is migrated first, new or not: one left from an older version
# would refuse the secrets' listing before `standalone --migrate` is reached.
PREPARE_BIN = target/debug/schedr
STANDALONE_PREPARE = prepare() { \
	local key="$$1/secret.key" url="sqlite://$$1/schedr.db" entry path pair; \
	mkdir -p "$$1"; \
	if [ ! -s "$$key" ]; then (umask 077; $(PREPARE_BIN) secrets new-key > "$$key"); fi; \
	SCHEDR_CONFIG__DATABASE__URL="$$url" $(PREPARE_BIN) db migrate; \
	stored="$$(SCHEDR_CONFIG__DATABASE__URL="$$url" $(PREPARE_BIN) secrets list | cut -f1,2)"; \
	for entry in $(STANDALONE_SECRETS); do \
		path=$${entry%% *}; pair=$${entry\#* }; \
		grep -qxF "$$path	$${pair%%=*}" <<< "$$stored" \
		|| SCHEDR_CONFIG__DATABASE__URL="$$url" SCHEDR_SECRET_KEY="$$(cat "$$key")" \
			$(PREPARE_BIN) secrets set "$$path" "$$pair" >/dev/null; \
	done; \
}

# The dummy extension (examples/extensions/dummy, decision 510), configured with its service
# (decision 518, M5.2i9: a discovered plugin has none); discovery stays on, its folder first on
# the workers' PATH (`uv run` puts the environment's python3 before it), the configured one
# winning. And the Rust example plugin (crates/schedr-extension/examples/hello-plugin.rs),
# configured by path: two plugins in two languages. And a shell script's (M5.2i6,
# examples/extensions/backup/backup.sh), run by `schedr extension shell`, its metrics and panel
# declared in config. And the counter (examples/extensions/counter, decisions 536 to 538): a
# service Python tasks call, and a typed plugin.
HELLO_PLUGIN = $(abspath target/debug/examples/hello-plugin)
EXT_ENV = SCHEDR_CONFIG__EXTENSIONS__DISCOVER=true PATH="$(abspath examples/extensions/dummy):$$PATH" \
	SCHEDR_CONFIG__EXTENSIONS__DUMMY__COMMAND='["$(abspath examples/extensions/dummy/schedr-ext-dummy)"]' \
	SCHEDR_CONFIG__EXTENSIONS__DUMMY__VERSIONS='["1.0"]' \
	SCHEDR_CONFIG__EXTENSIONS__DUMMY__SERVICE='["$(abspath examples/extensions/dummy/schedr-ext-dummy)", "--service"]' \
	SCHEDR_CONFIG__EXTENSIONS__COUNTER__COMMAND='["$(abspath examples/extensions/counter/schedr-ext-counter)"]' \
	SCHEDR_CONFIG__EXTENSIONS__COUNTER__VERSIONS='["1.0"]' \
	SCHEDR_CONFIG__EXTENSIONS__COUNTER__SERVICE='["$(abspath examples/extensions/counter/schedr-ext-counter)", "--service"]' \
	SCHEDR_CONFIG__EXTENSIONS__HELLO__COMMAND='["$(HELLO_PLUGIN)"]' \
	SCHEDR_CONFIG__EXTENSIONS__HELLO__VERSIONS='["1.0"]' \
	SCHEDR_CONFIG__EXTENSIONS__BACKUP__COMMAND='["$(abspath target/debug/schedr)", "extension", "shell", "--", "$(abspath examples/extensions/backup/backup.sh)"]' \
	SCHEDR_CONFIG__EXTENSIONS__BACKUP__VERSIONS='["1.0"]' \
	SCHEDR_CONFIG__EXTENSIONS__BACKUP__METRICS='[{name = "files_copied", kind = "counter", help = "Files copied", labels = [{name = "kind"}]}]' \
	SCHEDR_CONFIG__EXTENSIONS__BACKUP__PANELS='[{title = "Files copied", metric = "files_copied", chart = "bars", row = 1, cell = "full"}]'


standalone: SHELL := /bin/bash
standalone:      ## Run schedr standalone here: SQLite in .schedr/, the DAGs of DAGS (examples/); a secret key in .schedr/secret.key, the docs examples' secrets; the UI's Docs from site/ once `make docs` built it
	cargo build -p schedr
	cargo build -p schedr-extension --example hello-plugin
	set -euo pipefail; $(STANDALONE_PREPARE); \
	dir="$(abspath $(STANDALONE_DIR))"; prepare "$$dir"; \
	SCHEDR_SECRET_KEY="$$(cat "$$dir/secret.key")" \
	SCHEDR_CONFIG__DATABASE__URL="sqlite://$$dir/schedr.db" \
	SCHEDR_CONFIG_FILE="$(STANDALONE_CONFIG)" \
	SCHEDR_DAG_PATH="$(abspath $(DAGS))" \
	SCHEDR_CONFIG__WORKER__DATA_DIR="$(abspath $(STANDALONE_DIR))" \
	SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH="$$(uv run --no-sync python -c 'import sys; print(sys.executable)')" \
	SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER=$(FORK_SERVER) \
	SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD='$(PRELOAD)' \
	$(if $(wildcard site/index.html),SCHEDR_CONFIG__UI__DOCS_DIR="$(abspath site)") \
	$(EXT_ENV) uv run --no-sync target/debug/schedr standalone --migrate --listen $(LISTEN)

# A federation for trying the UI over many deployments by hand: two standalones without a UI
# (`--no-ui`), `main` with the DAGs of DAGS and `second` with those of DAGS2, and a `schedr ui`
# over both in a process of its own, as one UI over many deployments is run. Each has its
# data in .schedr/federation/<name>/ and the UI's configuration is .schedr/federation/ui.toml.
# The UI on LISTEN:8082; `main` with its API on 8080, gRPC 8070, log endpoint 8081, ops 8090;
# `second` the same plus 100; the UI's ops on 8092. `main` also has a standby master in a
# process of its own (gRPC 8071, ops 8091), started once `main` has migrated its database: it
# takes over when `main` stops leading. Its gRPC is plain (`[tls] mode = "mesh"`), as a
# standalone's own links are: everything is on this machine. `second` also has a root `broken`
# (written to .schedr/federation/broken/) of two DAG files failing to import on purpose, for
# the import errors and the warnings they give. PORT_OFFSET is added to all of them, to run
# it next to a `make standalone` (PORT_OFFSET=10000). Ctrl-C, or any of them stopping,
# stops them all.
DAGS2 ?= examples/docs
PORT_OFFSET ?= 0
# main's worker's task slots: 8, so examples/metrics_load.py's bursts run side by side.
WORKER_SLOTS ?= 8

# The code store's copies are read-only (decision 101): writable again first, or `rm` can't
# delete their files (B152).
standalone-clean: ## Remove standalone's data (STANDALONE_DIR, .schedr/), its read-only code copies too
	@if [ -d "$(STANDALONE_DIR)" ]; then chmod -R u+w "$(STANDALONE_DIR)" && rm -r "$(STANDALONE_DIR)"; fi

standalone-separate-ui: SHELL := /bin/bash
standalone-separate-ui: ## Run main (separate roles on SQLite: a master, a standby master, a webserver, a worker; DAGS) and second (a standalone with no UI; DAGS2), `schedr-postman` between them (main sends `orders.paid`, second takes it), one `schedr ui` over both, on 8082, and the federated postman UI over the postman, on 8084
	cargo build -p schedr
	cargo build -p schedr-extension --example hello-plugin
	$(STANDALONE_PREPARE); \
	dir="$(abspath $(STANDALONE_DIR))/federation"; \
	python="$$(uv run --no-sync python -c 'import sys; print(sys.executable)')"; \
	ui=$$((8082 + $(PORT_OFFSET))); ui_ops=$$((8092 + $(PORT_OFFSET))); \
	run() { \
		prepare "$$dir/$$1" || exit 1; \
		SCHEDR_SECRET_KEY="$$(cat "$$dir/$$1/secret.key")" \
		SCHEDR_DAG_PATH="$$2" \
		SCHEDR_CONFIG__DATABASE__URL="sqlite://$$dir/$$1/schedr.db" \
		SCHEDR_CONFIG_FILE="$(STANDALONE_CONFIG)" \
		SCHEDR_CONFIG__WORKER__DATA_DIR="$$dir/$$1" \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH="$$python" \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER=$(FORK_SERVER) \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD='$(PRELOAD)' \
	SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD='$(PRELOAD)' \
		SCHEDR_CONFIG__WEBSERVER__PORT=$$(($$3 + 80)) \
		SCHEDR_CONFIG__MASTER__GRPC_PORT=$$(($$3 + 70)) \
		SCHEDR_CONFIG__WORKER__LOG_PORT=$$(($$3 + 81)) \
		SCHEDR_CONFIG__OPS__PORT=$$(($$3 + 90)) \
		SCHEDR_CONFIG__MESSAGES__SENDER="$$1" \
		SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT=$$(($$3 + 83)) \
		SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE="$$dir/$$1.token" \
		$(EXT_ENV) SCHEDR_CONFIG__EXTENSIONS__DUMMY__VERSIONS='["1.0", "1.1"]' \
		uv run --no-sync target/debug/schedr standalone --migrate --no-ui --listen $(LISTEN) & \
		printf '[[ui.deployments]]\nname = "%s"\nurl = "http://127.0.0.1:%s"\n\n' "$$1" $$(($$3 + 80)) >> "$$dir/ui.toml"; \
	}; \
	mkdir -p "$$dir"; \
	: "each mailbox's token, the postman's proof (no mTLS here)"; \
	for name in main second; do printf '%s-postman-token-long-enough' "$$name" > "$$dir/$$name.token"; done; \
	: "main sends orders.paid every minute once unpaused; second's DAG runs for each"; \
	sending="$$dir/sending"; receiving="$$dir/receiving"; mkdir -p "$$sending" "$$receiving"; \
	printf '%s\n' '"""Sends `orders.paid` to the other deployments, through the postman (decision 543)."""' '' \
		'from schedr import Cron, Dag, dag_ctx, send, task' '' '' '@task' \
		'def pay(run_id: str) -> None:' '    send("orders.paid", {"amount": 3}, key=run_id)' '' '' \
		'with Dag("pay_orders", trigger=Cron("* * * * *"), description="Sends orders.paid every minute: unpause it, then watch ship_orders run on second and the postman on the Deployments page."):' \
		'    pay(dag_ctx.run.id)' > "$$sending/pay_orders.py"; \
	printf '%s\n' '"""Runs for each `orders.paid` main sends, carried by the postman (decision 543)."""' '' \
		'from schedr import Dag, EventNamed, dag_ctx, task' '' '' '@task' \
		'def ship(key: str, sender: str | None) -> None:' '    print("shipped", key, "from", sender)' '' '' \
		'with Dag("ship_orders", trigger=EventNamed("orders.paid"), description="Runs for each orders.paid main sends: unpause it."):' \
		'    ship(dag_ctx.event.key, dag_ctx.event.sender)' > "$$receiving/ship_orders.py"; \
	printf '[ui]\nbind = "%s"\nport = %s\ndocs_dir = "%s"\n\n[ops]\nbind = "127.0.0.1"\nport = %s\n\n' \
		"$(LISTEN)" $$ui "$(if $(wildcard site/index.html),$(abspath site))" $$ui_ops > "$$dir/ui.toml"; \
	trap 'kill $$(jobs -p) 2>/dev/null; wait' EXIT INT TERM; \
	: "main: separate roles on one SQLite file, plain links ([tls] mode = mesh), as on this machine"; \
	main=$$((8000 + $(PORT_OFFSET))); m="$$dir/main"; prepare "$$m" || exit 1; \
	role() { \
		SCHEDR_SECRET_KEY="$$(cat "$$m/secret.key")" \
		SCHEDR_CONFIG__DATABASE__URL="sqlite://$$m/schedr.db" \
		SCHEDR_CONFIG_FILE="$(STANDALONE_CONFIG)" \
		SCHEDR_CONFIG__TLS__MODE=mesh \
		SCHEDR_CONFIG__MESSAGES__SENDER=main \
		exec env "$$@"; \
	}; \
	( role SCHEDR_CONFIG__MASTER__GRPC_PORT=$$((main + 72)) SCHEDR_CONFIG__OPS__PORT=$$((main + 90)) \
		target/debug/schedr master --migrate ) & \
	: "the worker's one address, as the chart's master Service: to whichever master is ready"; \
	python3 scripts/master_proxy.py --listen $$((main + 70)) \
		--master $$((main + 72)):$$((main + 90)) --master $$((main + 71)):$$((main + 91)) & \
	( role SCHEDR_CONFIG__WEBSERVER__PORT=$$((main + 80)) SCHEDR_CONFIG__WEBSERVER__BIND=$(LISTEN) \
		SCHEDR_CONFIG__WEBSERVER__MAILBOX_PORT=$$((main + 83)) \
		SCHEDR_CONFIG__WEBSERVER__MAILBOX_TOKEN_FILE="$$dir/main.token" \
		SCHEDR_CONFIG__OPS__PORT=$$((main + 93)) target/debug/schedr webserver ) & \
	: "the worker reads the examples' secrets from the database: unsafe outside a try (decision 511)"; \
	( role SCHEDR_DAG_PATH="$(abspath $(DAGS)):$$sending" SCHEDR_CONFIG__WORKER__ID=main-worker \
		SCHEDR_CONFIG__SECRET_STORAGE__DB__TYPE=db SCHEDR_CONFIG__SECRET_STORAGE__DEFAULT=db \
		SCHEDR_CONFIG__WORKER__SLOTS=$(WORKER_SLOTS) \
		SCHEDR_CONFIG__WORKER__MASTER_URL=http://127.0.0.1:$$((main + 70)) \
		SCHEDR_CONFIG__WORKER__DATA_DIR="$$m/worker" \
		SCHEDR_CONFIG__WORKER__LOG_BIND=127.0.0.1 SCHEDR_CONFIG__WORKER__LOG_ADDRESS=127.0.0.1 \
		SCHEDR_CONFIG__WORKER__LOG_PORT=$$((main + 81)) SCHEDR_CONFIG__OPS__PORT=$$((main + 94)) \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH="$$python" \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER=$(FORK_SERVER) \
		SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD='$(PRELOAD)' \
		$(EXT_ENV) uv run --no-sync target/debug/schedr worker ) & \
	printf '[[ui.deployments]]\nname = "main"\nurl = "http://127.0.0.1:%s"\n\n' $$((main + 80)) >> "$$dir/ui.toml"; \
	: "the standby once the first master leads (the API answers after the migration);"; \
	: "\`exec\` in each role: the trap's kill reaches the role itself"; \
	( until curl -sf -o /dev/null "http://127.0.0.1:$$((main + 80))/api/v1/dags"; do sleep 0.5; done; \
	  role SCHEDR_CONFIG__MASTER__GRPC_PORT=$$((main + 71)) SCHEDR_CONFIG__OPS__PORT=$$((main + 91)) \
		target/debug/schedr master ) & \
	broken="$$dir/broken"; mkdir -p "$$broken"; \
	printf '%s\n' '"""Fails to import on purpose: a module not installed."""' '' \
		'import not_installed_module  # noqa: F401' > "$$broken/missing_module.py"; \
	printf '%s\n' '"""Fails to import on purpose, its password masked where it is shown."""' '' \
		'raise RuntimeError("cannot reach postgres://etl:hunter2@warehouse:5432/dw")' \
		> "$$broken/bad_connection.py"; \
	: "the dummy extension at a newer version on second only, so the Extensions page offers two (DN40)"; \
	newer="$$dir/newer"; mkdir -p "$$newer"; \
	printf '%s\n' '"""The dummy extension at 1.1, run only on this deployment (DN40)."""' '' \
		'from schedr import Cron, Dag, ExtensionTask' '' \
		'with Dag("extension_newer", trigger=Cron("*/2 * * * *"), description="Runs the dummy at 1.1 every 2 minutes: unpause it, then the Extensions page offers 1.0 and 1.1."):' \
		'    ExtensionTask("simulated", name="dummy", version="1.1", payload=[{"metric": ["steps", 1, {"step": "simulate"}]}, {"simulate": 8}])' \
		> "$$newer/dummy_newer.py"; \
	run second "$(abspath $(DAGS2)):$$broken:$$newer:$$receiving" $$((8100 + $(PORT_OFFSET))); \
	: "the postman between main and second: one federation, no bus (decision notes 78 to 80)"; \
	: "its view for the federated postman UI, proven by a token as in a mesh (decision note 97)"; \
	: "a token of its own, readable by this user only, on loopback (Grok's security review of M5.4h)"; \
	: "made private before the token goes in: an earlier run's file keeps its mode (Grok's second round)"; \
	(umask 077; : >> "$$dir/view.token"; chmod 600 "$$dir/view.token"; \
		head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$$dir/view.token"); \
	printf '[postman]\nid = "dev-postman"\nfederation = "dev"\nbind = "127.0.0.1"\nview_port = %s\nview_token_file = "%s"\n\n[tls]\nmode = "mesh"\n\n[ops]\nbind = "127.0.0.1"\nport = %s\n\n' \
		$$((main + 97)) "$$dir/view.token" $$((main + 96)) > "$$dir/postman.toml"; \
	for at in "main $$main" "second $$((8100 + $(PORT_OFFSET)))"; do set -- $$at; \
		printf '[[postman.deployments]]\nname = "%s"\nurl = "http://127.0.0.1:%s"\ntoken_file = "%s"\n\n' \
			"$$1" $$(($$2 + 83)) "$$dir/$$1.token" >> "$$dir/postman.toml"; \
	done; \
	target/debug/schedr-postman --config "$$dir/postman.toml" & \
	target/debug/schedr --config "$$dir/ui.toml" ui & \
	: "the federated postman UI over the postman: a second schedr ui (a UI lists postmen or deployments)"; \
	printf '[ui]\nbind = "%s"\nport = %s\ndocs_dir = "%s"\n\n[ops]\nbind = "127.0.0.1"\nport = %s\n\n[[ui.postmen]]\nname = "dev"\nurl = "http://127.0.0.1:%s"\ntoken_file = "%s"\n' \
		"$(LISTEN)" $$((ui + 2)) "$(if $(wildcard site/index.html),$(abspath site))" $$((main + 98)) \
		$$((main + 97)) "$$dir/view.token" > "$$dir/postman-ui.toml"; \
	target/debug/schedr --config "$$dir/postman-ui.toml" ui & \
	: "every process, not the first to end: a master killed to see the standby take over"; \
	wait

# A distributed deployment on this machine, to watch memory and load on the Metrics page: two
# masters (the second a standby, started once the first leads) behind scripts/master_proxy.py,
# a webserver, DIST_WORKERS workers of DIST_SLOTS task slots each, and a `schedr ui` over the
# webserver. SQLite in .schedr/distributed/, plain links ([tls] mode = mesh). The DAGs of DAGS;
# examples/metrics_load.py is unpaused once the webserver answers. Ports from DIST_PORT (+70 the
# masters' address, +71/+72 the masters' gRPC, +80 the API, +82 the UI, +90.. ops; worker i's
# log endpoint +60+i, its ops +40+i): beside `make standalone` and `standalone-separate-ui`.
# Ctrl-C, or the shell ending, stops them all; killing one master shows the standby take over.
# Runs the released wheel (DIST_VERSION), not this checkout's code. The workers' secrets are a
# Vault in a container (VAULT_IMAGE, dev mode, its root token `root`, on DIST_PORT+20), given
# STANDALONE_SECRETS at its start and gone with it: what the DAGs read with `secrets[...]`.
DIST_WORKERS ?= 4
DIST_SLOTS ?= 4
DIST_PORT ?= 8300
# The release run: schedr DIST_VERSION from PyPI, installed once into DIST_ENV (its binary and
# its Python, the tasks' interpreter), not this checkout's debug build.
DIST_VERSION ?= 1.1.0
DIST_PYTHON ?= 3.14
DIST_ENV = $(abspath $(STANDALONE_DIR))/distributed-env/$(DIST_VERSION)
# A released schedr (DIST_VERSION): what this checkout adds since isn't given to it. A 1.1.0
# worker refuses a `db` secret storage and an `[extensions]` table (B273): the `db` opt-in comes
# with DIST_VERSION 1.2.0 (R1.2); the extension demo stays out of it.
distributed: PREPARE_BIN = $(DIST_ENV)/bin/schedr

distributed: SHELL := /bin/bash
distributed:     ## Run 2 masters, a webserver, DIST_WORKERS (4) workers of DIST_SLOTS (4) slots and a UI on SQLite; the Metrics page on DIST_PORT+82 (8382)
	set -euo pipefail; env="$(DIST_ENV)"; \
	if [ "$$("$$env/bin/schedr" --version 2>/dev/null)" != "schedr $(DIST_VERSION)" ]; then \
		uv venv --quiet --allow-existing --python $(DIST_PYTHON) "$$env"; \
		uv pip install --quiet --python "$$env/bin/python" --index-url https://pypi.org/simple "schedr==$(DIST_VERSION)"; \
	fi; \
	"$$env/bin/schedr" --version
	$(STANDALONE_PREPARE); \
	d="$(abspath $(STANDALONE_DIR))/distributed"; prepare "$$d" || exit 1; \
	python="$(DIST_ENV)/bin/python"; bin="$(DIST_ENV)/bin/schedr"; \
	b=$(DIST_PORT); \
	vault=schedr-dist-vault-$$$$; vault_port=$$((b + 20)); \
	trap 'set +e; kill $$(jobs -p) 2>/dev/null; wait; $(CONTAINER) rm -fv '$$vault' >/dev/null 2>&1' EXIT INT TERM; \
	$(CONTAINER) run -d --rm --name $$vault --network host -e VAULT_DEV_ROOT_TOKEN_ID=root \
		-e VAULT_DEV_LISTEN_ADDRESS=127.0.0.1:$$vault_port -e SKIP_SETCAP=1 $(VAULT_IMAGE) >/dev/null; \
	until curl -sf -o /dev/null http://127.0.0.1:$$vault_port/v1/sys/health; do sleep 0.5; done; \
	for entry in $(STANDALONE_SECRETS); do \
		$(CONTAINER) exec -e VAULT_ADDR=http://127.0.0.1:$$vault_port -e VAULT_TOKEN=root $$vault \
			vault kv put "secret/$${entry%% *}" "$${entry#* }" >/dev/null; \
	done; \
	{ cat "$(STANDALONE_CONFIG)"; \
	  printf '\n[secret_storage.vault]\ntype = "vault"\naddress = "http://127.0.0.1:%s"\nauth = { method = "token" }\n' \
		$$vault_port; } > "$$d/worker.toml"; \
	echo "distributed: Vault on http://127.0.0.1:$$vault_port (token root)"; \
	role() { \
		SCHEDR_SECRET_KEY="$$(cat "$$d/secret.key")" \
		SCHEDR_CONFIG__DATABASE__URL="sqlite://$$d/schedr.db" \
		SCHEDR_CONFIG_FILE="$(STANDALONE_CONFIG)" \
		SCHEDR_CONFIG__TLS__MODE=mesh \
		exec env "$$@"; \
	}; \
	( role SCHEDR_CONFIG__MASTER__GRPC_PORT=$$((b + 72)) SCHEDR_CONFIG__OPS__PORT=$$((b + 90)) \
		"$$bin" master --migrate ) & \
	python3 scripts/master_proxy.py --listen $$((b + 70)) \
		--master $$((b + 72)):$$((b + 90)) --master $$((b + 71)):$$((b + 91)) & \
	( role SCHEDR_CONFIG__WEBSERVER__PORT=$$((b + 80)) SCHEDR_CONFIG__WEBSERVER__BIND=$(LISTEN) \
		SCHEDR_CONFIG__OPS__PORT=$$((b + 93)) "$$bin" webserver ) & \
	for i in $$(seq 1 $(DIST_WORKERS)); do \
		( role SCHEDR_DAG_PATH="$(abspath $(DAGS))" SCHEDR_CONFIG__WORKER__ID=worker-$$i \
			SCHEDR_CONFIG__WORKER__SLOTS=$(DIST_SLOTS) \
			SCHEDR_CONFIG__WORKER__MASTER_URL=http://127.0.0.1:$$((b + 70)) \
			SCHEDR_CONFIG__WORKER__DATA_DIR="$$d/worker-$$i" \
			SCHEDR_CONFIG__WORKER__LOG_BIND=127.0.0.1 SCHEDR_CONFIG__WORKER__LOG_ADDRESS=127.0.0.1 \
			SCHEDR_CONFIG__WORKER__LOG_PORT=$$((b + 60 + i)) SCHEDR_CONFIG__OPS__PORT=$$((b + 40 + i)) \
			SCHEDR_CONFIG__INTERPRETERS__PYTHON__PATH="$$python" \
			SCHEDR_CONFIG__INTERPRETERS__PYTHON__FORK_SERVER=$(FORK_SERVER) \
			SCHEDR_CONFIG__INTERPRETERS__PYTHON__PRELOAD='$(PRELOAD)' \
			SCHEDR_CONFIG_FILE="$$d/worker.toml" SCHEDR_CONFIG__SECRET_STORAGE__VAULT__TOKEN=root \
			PATH="$(DIST_ENV)/bin:$$PATH" "$$bin" worker ) & \
	done; \
	printf '[ui]\nbind = "%s"\nport = %s\ndocs_dir = "%s"\n\n[ops]\nbind = "127.0.0.1"\nport = %s\n\n[[ui.deployments]]\nname = "distributed"\nurl = "http://127.0.0.1:%s"\n' \
		"$(LISTEN)" $$((b + 82)) "$(if $(wildcard site/index.html),$(abspath site))" $$((b + 92)) $$((b + 80)) > "$$d/ui.toml"; \
	"$$bin" --config "$$d/ui.toml" ui & \
	( until curl -sf -o /dev/null "http://127.0.0.1:$$((b + 80))/api/v1/dags"; do sleep 0.5; done; \
	  role SCHEDR_CONFIG__MASTER__GRPC_PORT=$$((b + 71)) SCHEDR_CONFIG__OPS__PORT=$$((b + 91)) \
		"$$bin" master ) & \
	( until curl -sf -o /dev/null "http://127.0.0.1:$$((b + 80))/api/v1/dags"; do sleep 0.5; done; sleep 5; \
	  ( role SCHEDR_SERVER=http://127.0.0.1:$$((b + 80)) "$$bin" dags unpause metrics_load ) \
	  && echo "distributed: the Metrics page on http://127.0.0.1:$$((b + 82))" ) & \
	wait

# The greenhouse showcase (examples/showcase): its simulator against a standalone running its
# DAGs, started first in another terminal with `make standalone DAGS=examples/showcase/dags`.
# Unpauses the four DAGs, then plays the devices, an operator and the pager's receiver
# (examples/showcase/simulate.py). Ctrl-C stops it.
SHOWCASE_DAG_IDS := readings_ingest anomaly_response device_maintenance greenhouse_rollup

showcase:        ## Play the greenhouse showcase against `make standalone DAGS=examples/showcase/dags`
	cargo build -p schedr
	@curl -sf -o /dev/null http://localhost:8080/api/v1/dags/readings_ingest || { \
		echo "no standalone with the showcase's DAGs on localhost:8080: start one first, in another" \
			"terminal, with \`make standalone DAGS=examples/showcase/dags\`" >&2; exit 1; }
	# The standalone it probed, whatever SCHEDR_SERVER the shell has (agy's review of M5.2i7).
	for dag in $(SHOWCASE_DAG_IDS); do SCHEDR_SERVER=http://localhost:8080 target/debug/schedr dags unpause $$dag >/dev/null || exit 1; done
	SCHEDR_SERVER=http://localhost:8080 uv run --no-sync python examples/showcase/simulate.py --schedr target/debug/schedr demo

# The connections demo (examples/demo, decisions 202-205): the base image (the latest
# release's, pulled), the demo image FROM it, every password and key generated into the demo's volumes,
# then compose: the servers, `dev` and `prod`, and `schedr ui` on http://127.0.0.1:8082.
# `make demo-down` stops it; `make demo-clean` also drops the generated passwords and keys.
DEMO_IMAGE ?= localhost/schedr-demo:latest
export DEMO_IMAGE  # compose.yaml reads it
# Compose of the same engine as CONTAINER: images and volumes made with one are seen by it.
COMPOSE ?= $(if $(filter podman,$(notdir $(CONTAINER))),podman-compose,docker compose)
DEMO_COMPOSE = $(COMPOSE) -f examples/demo/compose.yaml
# One volume per reader (examples/demo/keys.sh): each container mounts only its own.
DEMO_VOLUMES := schedr-demo-dev schedr-demo-prod schedr-demo-servers schedr-demo-ssh-users \
	schedr-demo-ssh-host

# The base image: the latest release's from ghcr.io (the user, 2026-11-20: the demos run what
# was released), pulled when not there; `DEMO_BASE=$(IMAGE)` (no registry in its name) builds it
# from this checkout instead (`make image`, which needs Rust and uv). The release is the newest
# tag without `rc`, else this checkout's version.
DEMO_RELEASE ?= $(or $(shell git tag --list 'v[0-9]*' --sort=-v:refname 2>/dev/null | grep -v rc | head -1 | sed 's/^v//'),$(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1))
DEMO_BASE ?= ghcr.io/ptutak/schedr:$(DEMO_RELEASE)
demo-image:      ## Build the connections demo's image (on the latest release's image, pulled; DEMO_BASE to change it)
	case "$(DEMO_BASE)" in \
		*.*/*) $(CONTAINER) image inspect $(DEMO_BASE) >/dev/null 2>&1 || $(CONTAINER) pull $(DEMO_BASE) ;; \
		*) $(MAKE) image IMAGE=$(DEMO_BASE) ;; \
	esac
	$(CONTAINER) build --build-arg SCHEDR=$(DEMO_BASE) -t $(DEMO_IMAGE) examples/demo
	for volume in $(DEMO_VOLUMES); do \
		$(CONTAINER) volume inspect $$volume >/dev/null 2>&1 || $(CONTAINER) volume create $$volume >/dev/null; \
	done
	$(CONTAINER) run --rm --user 0 -v schedr-demo-dev:/demo/dev -v schedr-demo-prod:/demo/prod \
		-v schedr-demo-servers:/demo/servers -v schedr-demo-ssh-users:/demo/ssh-users \
		-v schedr-demo-ssh-host:/demo/ssh-host --entrypoint schedr-demo-keys $(DEMO_IMAGE)

demo: demo-image ## Run the connections demo: every connection type, dev and prod, one UI on 127.0.0.1:8082
	$(DEMO_COMPOSE) up

demo-check: demo-image ## Run the demo in the background, check every connection from both deployments, stop it
	COMPOSE="$(DEMO_COMPOSE)" scripts/demo-check.sh

demo-down:       ## Stop the connections demo
	$(DEMO_COMPOSE) down

demo-clean: demo-down ## Stop the demo and drop its generated passwords and keys
	$(CONTAINER) volume rm -f $(DEMO_VOLUMES)

demo-kind:       ## The Kubernetes extension on a local kind cluster (M5.2i7): the cluster, Headlamp, a standalone with the plugin and a Job every 2 minutes
	cargo build -p schedr
	CONTAINER=$(CONTAINER) scripts/demo-kind.sh up

demo-kind-down:  ## Remove what demo-kind started but the cluster (DELETE_CLUSTER=1 deletes it too)
	CONTAINER=$(CONTAINER) scripts/demo-kind.sh down

demo-kind-postman: image server-image ## Messages between three federations on a local kind cluster (M5.4h): four standalones, three postmen, Kafka (BUS=rabbitmq: RabbitMQ), a UI over the standalones on 8082 and the federated postman UI on 8083
	CONTAINER=$(CONTAINER) scripts/demo-kind-postman.sh up

demo-kind-postman-down: ## Remove what demo-kind-postman started but the cluster (DELETE_CLUSTER=1 deletes it too)
	CONTAINER=$(CONTAINER) scripts/demo-kind-postman.sh down

chaos-kind: image server-image ## Events and Parcels between federations under failures, on demo-kind-postman's kind cluster (M5.5d5), over Kafka then RabbitMQ (M5.5e; BUSES=rabbitmq for one): pods and the broker killed, a postman cut off, each counted on both sides
	CONTAINER=$(CONTAINER) scripts/chaos-kind.sh

# The stress suite (crates/schedr/tests/stress, PLAN.md 2.10b): Postgres and a PgBouncer in
# transaction pooling in front of it (any database name passed through), on a network of their
# own; one scenario at a time. `STRESS_PROFILE=full` for the large one, `STRESS=<name>` for some
# scenarios (a nextest name filter, e.g. `STRESS=failover`); reports in target/stress/.
# pgbouncer:v1.26.0-p0, created 2026-09-30 (archive/PROJECT.md, CI supply-chain pins).
PGBOUNCER_IMAGE := docker.io/edoburu/pgbouncer:v1.26.0-p0@sha256:b17551c776ef7e5769ef80b956d20f85e2fd25dd8912d31d58f782aad495b711
STRESS_PROFILE ?= quick
STRESS ?=
# `STRESS_STATEMENTS=1`: Postgres counts its statements (`pg_stat_statements`), written to
# target/stress/statements.txt at the end (scripts/stress-statements.sql; M5.1d).
STRESS_STATEMENTS ?=
# `STRESS_RELEASE=1`: the roles run the release build, not the unoptimized test profile's.
STRESS_RELEASE ?=
STRESS_CARGO = $(if $(STRESS_RELEASE),--cargo-profile release)
# `STRESS_TMPFS=1`: Postgres's data and the roles' folders (the workers' journals and logs) in
# memory, to tell a slow disk from a slow machine; never for numbers to keep.
STRESS_TMPFS ?=
comma := ,

stress:          ## Run the stress suite (STRESS_PROFILE=quick|full, STRESS=<filter>)
	@set -e; \
	cargo nextest run -p schedr --test stress --ignore-default-filter $(STRESS_CARGO) --no-run; \
	sync -f .; \
	net=schedr-stress-$$$$; pg=schedr-stress-pg-$$$$; bouncer=schedr-stress-bouncer-$$$$; \
	kafka=schedr-stress-kafka-$$$$; rabbit=schedr-stress-rabbitmq-$$$$; buskeys=$$(mktemp -d); \
	$(CONTAINER) network create $$net >/dev/null; \
	trap 'set +e; $(CONTAINER) rm -fv '$$pg' '$$bouncer' '$$kafka' '$$rabbit' >/dev/null 2>&1; $(CONTAINER) network rm '$$net' >/dev/null; rm -f '$$buskeys'/rabbitmq-password; rmdir '$$buskeys'' EXIT; \
	$(CONTAINER) run -d --rm --name $$pg --network $$net -e POSTGRES_PASSWORD=schedr \
		-p 127.0.0.1::5432 $(if $(STRESS_TMPFS),--tmpfs /var/lib/postgresql/data:rw$(comma)size=2g) \
		$(POSTGRES_IMAGE) -c max_connections=500 \
		$(if $(STRESS_STATEMENTS),-c shared_preload_libraries=pg_stat_statements \
			-c pg_stat_statements.max=10000) >/dev/null; \
	$(CONTAINER) run -d --rm --name $$bouncer --network $$net -e DB_HOST=$$pg \
		-e DB_USER=postgres -e DB_PASSWORD=schedr -e AUTH_TYPE=scram-sha-256 \
		-e POOL_MODE=transaction -e MAX_CLIENT_CONN=1000 -e DEFAULT_POOL_SIZE=40 \
		-p 127.0.0.1::5432 $(PGBOUNCER_IMAGE) >/dev/null; \
	port=$$($(CONTAINER) port $$pg 5432/tcp | head -1 | sed 's/.*://'); \
	bport=$$($(CONTAINER) port $$bouncer 5432/tcp | head -1 | sed 's/.*://'); \
	until $(CONTAINER) exec $$pg psql -h 127.0.0.1 -U postgres -c 'select 1' >/dev/null 2>&1; do \
		sleep 0.5; done; \
	export SCHEDR_TEST_POSTGRES_URL=postgres://postgres:schedr@127.0.0.1:$$port/postgres; \
	export SCHEDR_TEST_PGBOUNCER=127.0.0.1:$$bport; \
	export SCHEDR_TEST_PYTHON=$$(uv run python -c 'import sys; print(sys.executable)'); \
	export SCHEDR_STRESS_PROFILE=$(STRESS_PROFILE); \
	test -x "$$SCHEDR_TEST_PYTHON"; \
	: "Kafka and RabbitMQ for scenarios 26 to 28 (messages, Parcels; Q40 A): only when the filter takes them"; \
	case "$(STRESS)" in ''|*messages*|*parcels*|*26*|*27*|*28*) \
		kafka_port=$$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'); \
		$(CONTAINER) run -d --rm --name $$kafka -p 127.0.0.1:$$kafka_port:$$kafka_port \
			-e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
			-e KAFKA_LISTENERS=PLAINTEXT://:$$kafka_port,CONTROLLER://:9093 \
			-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$$kafka_port \
			-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
			-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
			-e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
			-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
			-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
			$(KAFKA_IMAGE) >/dev/null; \
		$(CONTAINER) run -d --rm --name $$rabbit -p 127.0.0.1::5672 $(RABBITMQ_RUN) \
			-e RABBITMQ_DEFAULT_USER=schedr -e RABBITMQ_DEFAULT_PASS=schedr $(RABBITMQ_IMAGE) >/dev/null; \
		tries=0; until $(CONTAINER) exec $$kafka /opt/kafka/bin/kafka-topics.sh \
			--bootstrap-server 127.0.0.1:$$kafka_port --list >/dev/null 2>&1; do \
			tries=$$((tries + 1)); [ $$tries -lt 60 ] || { echo "Kafka not ready after 60 tries" >&2; exit 1; }; \
			sleep 1; done; \
		tries=0; until $(CONTAINER) exec $$rabbit rabbitmq-diagnostics -q ping >/dev/null 2>&1; do \
			tries=$$((tries + 1)); [ $$tries -lt 120 ] || { echo "RabbitMQ not ready after 120 tries" >&2; exit 1; }; \
			sleep 1; done; \
		printf schedr > $$buskeys/rabbitmq-password; \
		export SCHEDR_TEST_KAFKA=127.0.0.1:$$kafka_port; \
		export SCHEDR_TEST_RABBITMQ="amqp://schedr@127.0.0.1:$$($(CONTAINER) port $$rabbit 5672/tcp | head -1 | sed 's/.*://')/%2f"; \
		export SCHEDR_TEST_RABBITMQ_PASSWORD_FILE=$$buskeys/rabbitmq-password;; \
	esac; \
	$(if $(STRESS_TMPFS),TMPDIR=$$(mktemp -d /dev/shm/schedr-stress.XXXXXX); export TMPDIR;) \
	rc=0; cargo nextest run -p schedr --test stress --ignore-default-filter $(STRESS_CARGO) --test-threads 1 --no-fail-fast \
		--no-capture $(if $(STRESS),-E 'test(/$(STRESS)/)') || rc=$$?; \
	$(if $(STRESS_STATEMENTS),mkdir -p target/stress; \
		$(CONTAINER) exec -i $$pg psql -q -U postgres -d postgres \
			< scripts/stress-statements.sql > target/stress/statements.txt; \
		echo "statements: target/stress/statements.txt";) \
	exit $$rc

smoke:           ## Build the release wheel and smoke-test it (install, dags test, standalone run)
	rm -f dist/*manylinux*x86_64.whl dist/*-linux_x86_64.whl
	CONTAINER=$(CONTAINER) scripts/build-wheel.sh manylinux-x86_64
	scripts/smoke-wheel.sh dist/*manylinux*x86_64.whl $$(uv run python -c 'import sys; print(sys.executable)')

# The musllinux wheel is built in the pinned musllinux image (scripts/build-wheel.sh) and
# smoke-tested on the Alpine image the standalone example uses.
# python:3.14.8-alpine3.24, created 2026-10-01 (archive/PROJECT.md, CI supply-chain pins).
ALPINE_IMAGE := docker.io/library/python:3.14.8-alpine3.24@sha256:f6a589d43c42b9e7f7dc67a12d37132491f362859a5d750607710cc56da3bc72

smoke-musl:      ## Build the musllinux wheel into dist/ and smoke-test it on Alpine
	rm -f dist/*musllinux*.whl
	CONTAINER=$(CONTAINER) scripts/build-wheel.sh musllinux-x86_64
	$(CONTAINER) run --rm -v "$(CURDIR):/repo:ro,Z" $(ALPINE_IMAGE) sh -c \
		'apk add --no-cache bash >/dev/null && cd /repo && bash scripts/smoke-wheel.sh dist/*musllinux*.whl python3'

IMAGE ?= schedr:$(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)

# The base image's libraries, pinned with their dependencies for Alpine (musl) and Python 3.14,
# none newer than two weeks (archive/PROJECT.md, Repository and tooling: Libraries).
IMAGE_PIN = uv pip compile --python-platform x86_64-unknown-linux-musl --python-version 3.14 \
	--exclude-newer $$(date -u -d '14 days ago' +%Y-%m-%d) --no-annotate --quiet \
	--custom-compile-command 'make image-requirements'

image-requirements: ## Pin the base image's libraries (images/schedr/requirements.in) again
	$(IMAGE_PIN) images/schedr/requirements.in -o images/schedr/requirements.txt
	$(IMAGE_PIN) --only-binary :all: images/schedr/build-requirements.in \
		-o images/schedr/build-requirements.txt

SERVER_IMAGE ?= schedr-server:$(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)

docs-dist: docs    ## The documentation the images serve at /docs, into dist/docs
	scripts/docs-dist.sh

# The images (decision 454): on glibc from the manylinux wheel, the plain tag; on Alpine from
# the musllinux wheel, tagged -alpine.
server-image: smoke docs-dist ## Build the server image on glibc (master, webserver, ui, schedr-postman: no Python) and smoke-test it
	$(CONTAINER) build -f images/schedr-server/Dockerfile -t $(SERVER_IMAGE) .
	scripts/smoke-server-image.sh $(CONTAINER) $(SERVER_IMAGE)

server-image-alpine: smoke-musl docs-dist ## The server image on Alpine (tagged -alpine)
	$(CONTAINER) build -f images/schedr-server/Dockerfile.alpine -t $(SERVER_IMAGE)-alpine .
	scripts/smoke-server-image.sh $(CONTAINER) $(SERVER_IMAGE)-alpine

image: smoke docs-dist ## Build the base image on glibc from the manylinux wheel and smoke-test it
	$(CONTAINER) build -f images/schedr/Dockerfile -t $(IMAGE) .
	scripts/smoke-image.sh $(CONTAINER) $(IMAGE)

image-alpine: smoke-musl docs-dist ## The base image on Alpine from the musllinux wheel (tagged -alpine)
	$(CONTAINER) build -f images/schedr/Dockerfile.alpine -t $(IMAGE)-alpine .
	scripts/smoke-image.sh $(CONTAINER) $(IMAGE)-alpine

SLIM_IMAGE ?= schedr-slim:$(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)

image-slim: smoke docs-dist ## Build the slim image on glibc (Python and schedr, no task libraries or connection clients) and smoke-test it
	$(CONTAINER) build -f images/schedr-slim/Dockerfile -t $(SLIM_IMAGE) .
	scripts/smoke-image.sh $(CONTAINER) $(SLIM_IMAGE) slim

image-slim-alpine: smoke-musl docs-dist ## The slim image on Alpine (tagged -alpine)
	$(CONTAINER) build -f images/schedr-slim/Dockerfile.alpine -t $(SLIM_IMAGE)-alpine .
	scripts/smoke-image.sh $(CONTAINER) $(SLIM_IMAGE)-alpine slim

chart-check:     ## Lint the Helm chart and render it with its main combinations of values
	helm lint charts/schedr
	helm template t charts/schedr >/dev/null
	helm template t charts/schedr --set database.existingSecret=pg >/dev/null
	helm template t charts/schedr --set gitSync.enabled=true \
		--set gitSync.repo=https://example.com/dags.git >/dev/null
	helm template t charts/schedr --set serviceMonitor.enabled=true >/dev/null
	helm template t charts/schedr --set serviceAccount.create=false \
		--set serviceAccount.name=existing --set migration=onStart >/dev/null
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml >/dev/null
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml \
		--api-versions security.istio.io/v1 --api-versions networking.istio.io/v1 >/dev/null
	: "worker.forkServer.preload: the list the image's build checks (images/schedr/preload.txt)"
	helm template t charts/schedr | python3 scripts/check-preload-list.py images/schedr/preload.txt
	: "mode distributed: the roles, TLS (generated certificates checked with openssl), accounts, Istio"
	charts/schedr/ci/test-distributed.sh
	: "mode postman and mailbox.enabled (decision note 85): what renders, what is refused"
	charts/schedr/ci/test-postman.sh
	: "oauth2-proxy without a mesh (decision 548): in each reached role's pod, schedr behind it"
	charts/schedr/ci/test-oauth2-meshless.sh
	: "the data volume writable: fsGroup 0, except on OpenShift, which sets its own"
	helm template t charts/schedr | grep -q 'fsGroup: 0'
	! helm template t charts/schedr --api-versions security.openshift.io/v1 | grep -q fsGroup
	helm template t charts/schedr --set podSecurityContext.fsGroup=2000 | grep -q 'fsGroup: 2000'
	: "secretStorage in standalone: the db storage's key from its Secret, Vault with a projected token"
	helm template t charts/schedr --set secretStorage.db.existingSecret=sk \
		--set secretStorage.vault.enabled=true --set secretStorage.vault.address=https://v:8200 \
		--set secretStorage.vault.auth.role=r | grep -q -A3 'SCHEDR_SECRET_KEY$$'
	! helm template t charts/schedr | grep -q 'SCHEDR_SECRET_KEY\|SECRET_STORAGE'
	: "notifications: on by default; a listening URL from the database Secret when given"
	helm template t charts/schedr | grep -q -A1 'SCHEDR_CONFIG__DATABASE__NOTIFICATIONS$$'
	helm template t charts/schedr --set database.existingSecret=pg \
		--set database.notificationsUrlKey=direct | grep -q -A3 'NOTIFICATIONS_URL'
	: "the schema migrated by an init container, holding the lease; schedr itself doesn't"
	helm template t charts/schedr | grep -q 'args: \["db", "migrate", "--wait"\]'
	! helm template t charts/schedr | grep -q -- '--migrate'
	helm template t charts/schedr --set migration=onStart | grep -q -- '"--migrate"\]'
	! helm template t charts/schedr --set migration=onStart | grep -q initContainers
	: "an existing ServiceAccount: none created, the pods run as it, no token mounted"
	! helm template t charts/schedr --set serviceAccount.create=false \
		--set serviceAccount.name=existing | grep -q 'kind: ServiceAccount'
	helm template t charts/schedr --set serviceAccount.create=false \
		--set serviceAccount.name=existing | grep -q 'serviceAccountName: existing'
	helm template t charts/schedr | grep -q 'automountServiceAccountToken: false'
	! helm template t charts/schedr --set serviceAccount.create=false >/dev/null 2>&1
	: "Istio: the docs open to everyone, the API with a token, the ops port listed too"
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q -- '- /api/v1/openapi.json'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'requestPrincipals: \["\*"\]'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'ports: \["8090"\]'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'holdApplicationUntilProxyStarts'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml --api-versions security.istio.io/v1 \
		| grep -q 'apiVersion: security.istio.io/v1$$'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'X-Forwarded-Prefix: "/service/schedr"'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'namespaces: \["default"\]'
	helm template t charts/schedr -f charts/schedr/ci/istio-values.yaml | grep -q 'forwardOriginalToken: true'
	helm template t charts/schedr --set istio.virtualService.enabled=true --set 'istio.virtualService.hosts={*}' \
		--set 'istio.virtualService.gateways={g}' | grep -q 'prefix: "/"'
	! helm template t charts/schedr --set istio.virtualService.enabled=true --set 'istio.virtualService.hosts={*}' \
		--set 'istio.virtualService.gateways={g}' | grep -q rewrite
	! helm template t charts/schedr --set istio.virtualService.enabled=true >/dev/null 2>&1
	! helm template t charts/schedr --set istio.requestAuthentication.enabled=true >/dev/null 2>&1
	: "Istio's ambient mode (decision 545): the pods labelled, no sidecar settings; the API's policies at a"
	: "waypoint the chart makes, its Service bound to it, the pod taking it only from the waypoint"
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'istio.io/dataplane-mode: ambient'
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'holdApplicationUntilProxyStarts'
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'sidecar.istio.io/inject'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'gatewayClassName: istio-waypoint'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'istio.io/use-waypoint: t-schedr-waypoint'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'istio.io/ingress-use-waypoint: "true"'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -q 'principals: \["\*/ns/default/sa/t-schedr-waypoint"\]'
	test "$$(helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml | grep -c 'targetRefs:')" = 2
	: "a waypoint of the namespace's own: named, not made"
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set istio.waypoint.create=false \
		--set istio.waypoint.name=ns-waypoint | grep -q 'istio.io/use-waypoint: ns-waypoint'
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set istio.waypoint.create=false \
		--set istio.waypoint.name=ns-waypoint | grep -q 'kind: Gateway'
	: "the ports trusting the mesh refuse others at the pods too, the waypoint let through there;"
	: "token checks alone still keep the pods to the waypoint (Codex's review of M5.4i)"
	helm template t charts/schedr --set mode=distributed --set database.existingSecret=pg --set tls.mode=mesh \
		--set istio.enabled=true --set istio.authorizationPolicy.enabled=true --set mailbox.enabled=true \
		--set 'istio.authorizationPolicy.mailbox.principals[0]=cluster.local/ns/msg/sa/postman' \
		| grep -A22 'name: t-schedr-pods-mailbox' | grep -q '"\*/ns/default/sa/t-schedr-waypoint"'
	helm template t charts/schedr --set mode=distributed --set database.existingSecret=pg --set tls.mode=mesh \
		--set istio.enabled=true --set istio.authorizationPolicy.enabled=true \
		| grep -q 'name: t-schedr-pods-ui-port'
	helm template t charts/schedr --set istio.enabled=true --set istio.requestAuthentication.enabled=true \
		--set istio.requestAuthentication.issuer=https://i | grep -q 'name: t-schedr-pods'
	: "the namespace's waypoint must be named (Grok's security review of M5.4i)"
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set istio.waypoint.create=false \
		>/dev/null 2>&1
	: "oauth2-proxy (M5.4k): the UI through it, the API beside it, the address before the prefix to it;"
	: "who may reach it; refused without Istio's policies, its issuer, its Secret or its callers"
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false --set 'oauth2Proxy.gatewayPrincipals[0]=cluster.local/ns/i/sa/gw' | grep -q 'host: t-schedr-oauth2-proxy.default.svc'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false --set 'oauth2Proxy.gatewayPrincipals[0]=cluster.local/ns/i/sa/gw' | grep -q 'X-Forwarded-Uri: "%REQ(:PATH)%"'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false --set 'oauth2Proxy.gatewayPrincipals[0]=cluster.local/ns/i/sa/gw' | grep -q 'prefix: "/service/schedr/api/"'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false --set 'oauth2Proxy.gatewayPrincipals[0]=cluster.local/ns/i/sa/gw' | grep -q -- '--upstream=http://t-schedr.default.svc.cluster.local:8080/'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false --set 'oauth2Proxy.gatewayPrincipals[0]=cluster.local/ns/i/sa/gw' | grep -q '"cluster.local/ns/i/sa/gw"\|- cluster.local/ns/i/sa/gw'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false \
		--set 'oauth2Proxy.gatewayNamespaces[0]=istio-ingress' | grep -q -- '- istio-ingress'
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/service/schedr/oauth2/callback --set oauth2Proxy.existingSecret=op --set istio.authorizationPolicy.sameNamespace=false >/dev/null 2>&1
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true \
		--set 'oauth2Proxy.gatewayNamespaces[0]=g' >/dev/null 2>&1
	: "nothing on the proxy's path lets a request through without the token's claims (Codex's and"
	: "Grok's reviews of M5.4k): refused with sameNamespace, without requireJwt (without istio.enabled:"
	: "the proxy in each reached role's pod, decision 548, test-oauth2-meshless.sh)"
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' >/dev/null 2>&1
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		--set istio.authorizationPolicy.api.requireJwt=false >/dev/null 2>&1
	: "each e-mail domain a flag of its own, no wildcard beside it; names within 63 for a long release"
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		--set 'oauth2Proxy.emailDomains[0]=example.com' | grep -q -- '--email-domain=example.com'
	! helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		--set 'oauth2Proxy.emailDomains[0]=example.com' | grep -q -- '--email-domain=\*'
	helm template schedr-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false >/dev/null
	! helm template schedr-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' \
		--set istio.authorizationPolicy.sameNamespace=false | grep -E '^  name: ' | awk 'length($$2) > 63' | grep -q .
	helm template schedr-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		| grep -q 'host: schedr-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-oauth2-proxy.default.svc'
	: "the proxy's own account, and a DENY of what it forwards without a valid token or a claim, whatever"
	: "an exception by namespace or account allows (Codex's second review of M5.4k)"
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		--set 'istio.authorizationPolicy.api.namespaces[0]=default' | grep -A20 'name: t-schedr-oauth2-claims' \
		| grep -q 'notRequestPrincipals: \["\*"\]'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		| grep -A50 'name: t-schedr-oauth2-claims' | grep -q 'request.auth.claims\[groups\]'
	helm template t charts/schedr -f charts/schedr/ci/istio-ambient-values.yaml --set oauth2Proxy.enabled=true --set oauth2Proxy.issuer=https://kc/r --set oauth2Proxy.redirectUrl=https://h/oauth2/callback --set oauth2Proxy.existingSecret=op --set 'oauth2Proxy.gatewayNamespaces[0]=g' --set istio.authorizationPolicy.sameNamespace=false \
		| grep -q 'serviceAccountName: t-schedr-oauth2-proxy'
	: "the example values (M5.4l): each renders, so a change to the chart that breaks one fails here"
	for f in examples/helm/*.yaml; do helm template t charts/schedr -n ns -f "$$f" >/dev/null || exit 1; done
	: "no policy, no waypoint; another mode refused"
	! helm template t charts/schedr --set istio.enabled=true | grep -q 'use-waypoint'
	! helm template t charts/schedr --set istio.enabled=true --set istio.mode=proxy >/dev/null 2>&1
	! helm template t charts/schedr --set migration=later >/dev/null 2>&1
	: "Postgres from a Secret's user and password: the URL built by Kubernetes"
	helm template t charts/schedr --set database.postgres.host=pg --set database.postgres.existingSecret=pg \
		--set database.postgres.params=sslmode=require --set database.postgres.notificationsHost=direct \
		| grep -q '"postgres://$$(SCHEDR_DB_USER):$$(SCHEDR_DB_PASSWORD)@direct:5432/schedr?sslmode=require"'
	! helm template t charts/schedr --set database.postgres.host=pg >/dev/null 2>&1
	! helm template t charts/schedr --set database.postgres.host=pg --set database.postgres.existingSecret=pg \
		--set database.existingSecret=url >/dev/null 2>&1
	: "DAG files from a folder (dags-values.sh) through the ConfigMap and back, and their root"
	charts/schedr/ci/test-dags-values.sh
	helm template t charts/schedr --set dags.files.a\\.py=eA== | grep -q 'value: "/dags/current:/dag-files/..data"'
	helm template t charts/schedr --set dagsPath= --set dags.files.a\\.py=eA== \
		| grep -q 'value: "/dag-files/..data"'
	! helm template t charts/schedr --set dagsPath= >/dev/null 2>&1
	! helm template t charts/schedr --set 'dags.files.a b\.py=eA==' >/dev/null 2>&1
	! helm template t charts/schedr --set dags.files.a\\.py=eA== --set dagsRoot=files >/dev/null 2>&1
	! helm template t charts/schedr --set dags.files.a\\.py=eA== --set dagsRoot= \
		--set dagsPath=/x/files >/dev/null 2>&1
	! helm template t charts/schedr --set 'dags.files.\.\.data=eA==' >/dev/null 2>&1
	helm template t charts/schedr --set 'dags.files.\.schedrignore=eA==' --set dags.files.a\\.py=eA== >/dev/null
	! helm template t charts/schedr --set database.postgres.host=h --set database.postgres.existingSecret=s \
		--set database.notificationsUrlKey=n >/dev/null 2>&1
	: "the proxy's settings merged into ones of podAnnotations"
	helm template t charts/schedr --set istio.enabled=true --set istio.mode=sidecar \
		--set-string 'podAnnotations.proxy\.istio\.io/config=terminationDrainDuration: 30s' \
		| grep -q '"holdApplicationUntilProxyStarts":true,.*"terminationDrainDuration":"30s"'
	: "git-sync: a token or an SSH key from a Secret"
	helm template t charts/schedr --set gitSync.enabled=true --set gitSync.repo=https://h/r.git \
		--set gitSync.credentials.type=token --set gitSync.credentials.secret=g | grep -q GITSYNC_PASSWORD
	helm template t charts/schedr --set gitSync.enabled=true --set gitSync.repo=git@h:r.git \
		--set gitSync.credentials.type=ssh --set gitSync.credentials.secret=g | grep -q GITSYNC_SSH_KEY_FILE
	! helm template t charts/schedr --set gitSync.credentials.type=ssh >/dev/null 2>&1
	! helm template t charts/schedr --set gitSync.credentials.type=password \
		--set gitSync.credentials.secret=g >/dev/null 2>&1
	: "Vault: a VaultAuth for the pods' account, a VaultStaticSecret restarting schedr on a change"
	helm template t charts/schedr --set vault.enabled=true --set vault.auth.role=r \
		--set 'vault.staticSecrets[0].name=db' --set 'vault.staticSecrets[0].path=p' \
		| grep -q -A1 'rolloutRestartTargets'
	! helm template t charts/schedr --set vault.enabled=true >/dev/null 2>&1
	! helm template t charts/schedr --set vault.enabled=true --set vault.auth.role=r \
		--set 'vault.staticSecrets[0].name=db' >/dev/null 2>&1

pin-check:       ## Fail if a workflow, tool, image or requirements pin is missing
	uv run --no-sync python scripts/check-action-pins.py

check:           ## Everything CI runs
	@$(MAKE) --no-print-directory target-size
	@$(MAKE) --no-print-directory undone-check pin-check fmt-check lint schema-check bugs-check records-check third-party-check chart-check test test-integration

target-size:     ## Clean target/ over TARGET_MAX_GIB (50), other worktrees' over WORKTREE_TARGET_MAX_GIB (20)
	@size=$$(du -s --block-size=1G target 2>/dev/null | cut -f1); \
	if [ "$${size:-0}" -gt $(TARGET_MAX_GIB) ]; then \
		echo "target/ holds $$size GiB, over TARGET_MAX_GIB = $(TARGET_MAX_GIB): cargo clean"; \
		cargo clean; \
	fi
	@: "a worktree building now (its build lock held) is left alone"; \
	git worktree list --porcelain | sed -n 's/^worktree //p' | while read -r tree; do \
		[ -n "$$tree" ] && [ "$$tree" != "$$(pwd)" ] && [ -f "$$tree/Cargo.toml" ] || continue; \
		size=$$(du -s --block-size=1G "$$tree/target" 2>/dev/null | cut -f1); \
		[ "$${size:-0}" -gt $(WORKTREE_TARGET_MAX_GIB) ] || continue; \
		lock="$$tree/target/debug/.cargo-lock"; \
		if [ -e "$$lock" ] && ! flock -n "$$lock" true; then \
			echo "$$tree/target holds $$size GiB but is building: left alone"; continue; \
		fi; \
		echo "$$tree/target holds $$size GiB, over $(WORKTREE_TARGET_MAX_GIB) GiB: cargo clean there"; \
		cargo clean --manifest-path "$$tree/Cargo.toml"; \
	done

clean:           ## Remove build artifacts
	cargo clean
	cargo llvm-cov clean --workspace 2>/dev/null || true
	rm -rf .venv .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov site docs/_generated
