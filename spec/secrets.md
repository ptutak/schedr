# secrets

## masking

- `secrets/masking/before-storage` [built] (D167): The agent masks secret values in an attempt's outputs and error summaries before they leave the worker; downstream tasks get `****`; a warning names the secret and how many were replaced.
- `secrets/masking/when-shown` [built] (D131): The webserver masks logs, output texts and fields named by secret words when shown; log parts are whole lines with 64 KiB of preceding context (UI and CLI 1 MiB parts, oversized lines cut visibly); `RunOf` readers get API-masked outputs.
- `secrets/masking/vault-json` [built] (D171): Vault KV v2 values that aren't strings are read and masked as JSON text.

## using

- `secrets/using/typed` [built] (D176): Indexing a secret path gives a dict, indexing a key a string; `secrets.value('path#key', default=...)` gives a string; indexing a `path#key` is refused when the file loads.
- `secrets/using/declared` [built] (D178): `secrets=` takes path or path-and-key strings and whole-secret or key placeholders.
- `secrets/using/failed-read` [built] (D168): A failed on-demand secret read raises (Python) or fails the CLI call and is remembered: an attempt failing without its own error kind takes the secret's.
- `secrets/using/text` [built] (D177): `schedr.text(t'...')` marks a t-string passed where a Python task takes a string, typed `str`.

## storage

- `secrets/storage/default` [built] (D172): Startup refuses several storages without `[secret_storage] default`; one storage is the default; standalone uses `db` when none is configured.
- `secrets/storage/worker-db-opt-in` [built] (D511): A worker without a default storage says so at start, and a DAG reading `secrets[...]` it can't serve is refused at validation; a worker given `[database] url` and `SCHEDR_SECRET_KEY` may use `db` by opting in, warned at start; without it a worker never connects to the database.
- `secrets/storage/new-key` [built] (D169): `schedr secrets new-key` prints a new `SCHEDR_SECRET_KEY` (32 random bytes, base64); no rotation.
- `secrets/storage/export` [built] (D170): `schedr secrets export --to DIR` writes each secret to `DIR/<path>.json` (0600), refusing a nonempty directory, printing no values.
- `secrets/storage/vault-login` [built] (D560): A Vault storage logs in with Kubernetes auth, with AppRole (`role_id`, and `secret_id_file` read at each login), or with a token: from `token_file`, or from the environment for development, never both. When its token ends, is refused or can't be renewed, it logs in again or reads `token_file` again by itself; a token from the environment is never replaced. A `secret_id` or `token` written in the configuration file, or a field of another method, is refused at start, naming it.
- `secrets/storage/isolation` [built] (D173): A task can use its worker's Vault login and its role's paths; teams kept apart run separate deployments, a federated UI showing them together.
