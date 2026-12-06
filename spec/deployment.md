# deployment

## chart

- `deployment/chart/ui` [built] (D37): The distributed chart deploys one UI replica and a Service on port 8082, its default deployment the release's webserver; no Ingress.
- `deployment/chart/standby-masters` [built] (D523): The chart's masters are `master.replicas` (1 by default), the Deployment `Recreate`; each extra master waits as a standby and migrates once it leads (`master --migrate`); a standby isn't ready, so the Service reaches the leader alone; refused outside mode distributed.
- `deployment/chart/mailbox` [built] (DN85): A standalone or distributed release exposes its mailbox port (8084) on its Service with `mailbox.enabled`, proven by mTLS naming `tls.postmanName` in `tls.mode` app, in mesh mode by Istio's policy admitting only the postman's accounts (`istio.authorizationPolicy.mailbox.principals`), otherwise by a token from an existing Secret (`mailbox.tokenSecret`).
- `deployment/chart/postman-tls` [built] (DN85): `mode: postman` in `tls.mode` app takes its certificate from `tls.existingSecrets` or cert-manager with an issuer the releases share; generating one is refused (each release's generated CA is its own).
- `deployment/chart/istio-mode` [built] (D545): With `istio.enabled`, `istio.mode` picks how the pods join Istio's mesh: `ambient` (the default) labels them `istio.io/dataplane-mode: ambient`, ztunnel carrying their mTLS; `sidecar` injects the sidecar (schedr started once its proxy is ready, the proxy kept until schedr's connections close, the workers' DestinationRule requiring the mesh's mTLS). A cluster without ambient leaves ambient pods outside the mesh: NOTES.txt and the guide say so and how to check.
- `deployment/chart/istio-ambient-policies` [built] (D545): In ambient mode, with `istio.authorizationPolicy` or `istio.requestAuthentication` on, the rules of ports reached through the API's and the UI's Services (a token, its claims, the documentation's paths, the mailbox's and UI port's callers) are enforced at a waypoint: the chart makes one (`<release>-waypoint`, a Gateway of class `istio-waypoint`) and binds those Services and policies to it (`istio.io/use-waypoint`, `targetRefs`), or uses the cluster's (`istio.waypoint.create: false`, `istio.waypoint.name`); those pods then take those ports only from the waypoint. Rules of ports reached at a pod's address (the master's and workers' gRPC and log ports, the ops port) stay on the pods, enforced by ztunnel.
- `deployment/chart/oauth2-proxy` [built] (D546): With `oauth2Proxy.enabled` (and Istio's token and authorization policies) the chart runs oauth2-proxy in front of the web UI: it signs a person in with the OIDC issuer (Keycloak) from `oauth2Proxy.existingSecret`'s client, refreshes its cookie before the token expires (`cookieRefresh`, 4m), and passes the ID token on, which Istio checks at the UI as at the API. The chart's VirtualService routes `/api/` to the webserver and the rest through the proxy, which only the ingress gateway's identities (`oauth2Proxy.gatewayPrincipals`), or namespaces in `oauth2Proxy.gatewayNamespaces` if set, may reach. The example manifest goes.

## images

- `deployment/images/kinds` [built] (D164, D383): The images are `schedr` (Python, schedr, every connection type), `schedr-slim` (without the database and SSH clients) and `schedr-server` (the server roles).
- `deployment/images/glibc-and-alpine` [built] (D454): Each image is built for x86_64 on glibc (`python:3.14.8-slim`, the plain tag) and on Alpine (tagged `-alpine`); the glibc images take PostgreSQL 18's client from PostgreSQL's apt source.

## upgrades

- `deployment/upgrades/unparsable-held` [built] (D441, D72): A DAG that no longer parses after an upgrade is held as any failing file's DAGs are, the reason naming the schedr version it failed with.

## trust

- `deployment/trust/nodes-trusted` [built] (D520): schedr trusts its nodes: a compromised node is out of scope (a plugin's local link unencrypted, no in-memory database, no plugin as its own OS user).
- `deployment/trust/worker-certificate` [built] (D520): The master requires a worker's client certificate to name `[tls] worker_name`; with `[tls] worker_identity = "certificate"` also its ID, as `<id>.<worker_name>`, checked at registration; in mesh mode an AuthorizationPolicy lets only the workers' service account reach the master's gRPC port.
- `deployment/trust/attempt-messages` [built] (D520): A worker message about an attempt is taken only from the attempt's worker; a parse upload only of the code the worker reported or a job it was given.
- `deployment/trust/standalone-private` [built] (D520): Standalone's gRPC port and log endpoint use mTLS made in memory at each start (24 h certificates, renewed after 12 h); its data directory is 0700 and its SQLite file 0600, readable existing ones warned of; its REST API with auth `none` is every local user's, warned of at start.
- `deployment/trust/automation-only` [built] (D547): schedr orchestrates automated workflows: DAGs run on their triggers (schedules, events, messages between deployments, other runs) and act through their connections with no person in the run. A run triggered, retried or cancelled by hand, or its params set by hand, is for diagnostics and administration, not a step of a workflow: no step waits for a person (no approvals, no questions).
- `deployment/trust/ui-admins` [built] (D547): The web UI, the API and the CLI are for administrators: whoever signs in sees and does everything in the deployments they reach (no roles, no per-DAG permissions). Who may sign in is decided in front of schedr (the issuer's groups as Istio's claims, a sign-in proxy), and must admit only administrators; a review doesn't count an administrator doing what an administrator can as a finding.
