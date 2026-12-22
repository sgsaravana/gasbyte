# Cluster and authentication test plan

> **Historical target:** This runbook was written for the 1.0 release and remains the manual
> cluster/SSO procedure. Current 1.2.0 release gates are tracked in
> [`RELEASE_CHECKLIST.md`](RELEASE_CHECKLIST.md). Re-run these gates for 1.2.0 if deployment,
> identity, or cluster behavior changed.

This plan closes the deployment, high-availability, SSO, and staged-observability gates in the
archived 1.0 checklist. It is written for a machine that can reach a Kubernetes cluster and a Google
Workspace tenant; it does not require this repository's development environment.

**Target release:** `1.0.0-beta.14` (image `ghcr.io/sgsaravana/gasbyte:1.0.0-beta.14`)

Record every result. A checklist box is ticked only after its acceptance criteria are fully met and
the evidence is attached.

---

## 1. Prerequisites

### Cluster

- Kubernetes 1.29+ with `kubectl` and `helm` available.
- A CNI that enforces `NetworkPolicy` (k3s default, Calico, or Cilium). kind's default CNI does not.
- `ingress-nginx` (or F5 NGINX Ingress Controller) installed and reachable from the test machine. The
  oauth example ships an Ingress for each.
- A default `StorageClass` if you keep the bundled Postgres.
- A `ReadWriteMany` `StorageClass` (for example EFS, Filestore, or NFS) for the worker volume: the
  chart refuses `worker.replicas > 1` without one, because workers share offloaded sync state.
- Ability to create namespaces, deployments, pods, ingresses, and network policies.
- At least 8 GB RAM free for 2 API, 2 worker, 2 scheduler pods, Postgres, oauth2-proxy, and ingress.
- Permission to delete and force-delete pods, and to read logs and endpoints.

### Network and DNS

- A hostname (for example `gasbyte.staging.example.com`) resolving to the ingress, with a TLS
  certificate. cert-manager + Let's Encrypt is fine; a supplied certificate/secret is fine too.
- Nodes can pull from `ghcr.io` and pods can reach `oauth2.googleapis.com` and
  `accounts.google.com`.
- If the cluster is private, expose the host through a tunnel (cloudflared, ngrok) that Google can
  redirect back to. The redirect URI must be exactly the public HTTPS URL.

### Google Workspace

- A Google Cloud project with an OAuth consent screen set to **Internal** for the Workspace domain.
- An OAuth client of type **Web application** with the redirect URI of the shared login host:

  ```text
  https://<OAUTH_HOST>/oauth2/callback
  ```

- Client ID and client secret.
- Three test identities:
  - admin: an exact email configured in `auth.adminEmails`
  - editor: an email configured in `auth.editorEmails`
  - viewer: an authenticated email in neither list (the `auth.defaultRole`)

### Tools used below

`bash`, `kubectl`, `helm`, `curl`, `jq`, `openssl`, and a browser for the UI checks. Run everything
from the repository root so the chart and example paths resolve.

---

## 2. Variables

Export these in every shell. Do not commit the resulting values file.

```bash
export NS=gasbyte
export HOST=gasbyte.staging.example.com
export DOMAIN=example.com
# Shared oauth2-proxy login host; its cookie covers every app under the parent domain.
export OAUTH_HOST=oauth.staging.example.com
export RWX_STORAGE_CLASS=efs-sc
export ADMIN_EMAIL=alice@example.com
export EDITOR_EMAIL=bob@example.com
export VIEWER_EMAIL=carol@example.com
export IMAGE_TAG=1.0.0-beta.14

export SECRET_KEY="$(openssl rand -base64 32)"
export API_TOKEN="$(openssl rand -hex 24)"
export POSTGRES_PASSWORD="$(openssl rand -hex 16)"
export POSTGRES_URL="postgres://gasbyte:${POSTGRES_PASSWORD}@postgres.${NS}.svc.cluster.local:5432/gasbyte"
```

For the proxy phase also export:

```bash
export GOOGLE_CLIENT_ID=...
export GOOGLE_CLIENT_SECRET=...
```

Create the namespace once:

```bash
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
```

---

## 3. Phase 0 — baseline deployment (token mode)

Token mode keeps the HA tests simple: no ingress session is needed, and an in-cluster client can call
the Service directly. The auth phase later upgrades the same release to proxy mode.

### 3.1 Postgres (skip if using an external database)

For a disposable test only; there is no persistent volume, so data is lost if this pod is replaced.

```bash
cat <<EOF | kubectl -n "$NS" apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
spec:
  replicas: 1
  selector:
    matchLabels: { app: postgres }
  template:
    metadata:
      labels: { app: postgres }
    spec:
      containers:
        - name: postgres
          image: postgres:16
          env:
            - { name: POSTGRES_USER, value: gasbyte }
            - { name: POSTGRES_PASSWORD, value: "${POSTGRES_PASSWORD}" }
            - { name: POSTGRES_DB, value: gasbyte }
          ports: [{ containerPort: 5432 }]
---
apiVersion: v1
kind: Service
metadata:
  name: postgres
spec:
  selector: { app: postgres }
  ports: [{ port: 5432, targetPort: 5432 }]
EOF
kubectl -n "$NS" rollout status deploy/postgres --timeout=180s
```

Seed 1,000,000 source rows (used by the worker-kill test):

```bash
kubectl -n "$NS" exec deploy/postgres -- psql -U gasbyte -c "
  create schema if not exists src;
  create table if not exists src.items (
    id bigint primary key,
    name text not null,
    amount numeric(12,2),
    updated_at timestamptz not null default now()
  );
  truncate src.items;
  insert into src.items (id, name, amount)
  select g, 'item-' || g, g * 1.5 from generate_series(1, 1000000) g;
  analyze src.items;"
```

### 3.2 Install Gasbyte with two replicas per workload

```bash
cat > /tmp/values-token.yaml <<EOF
fullnameOverride: gasbyte
image:
  tag: ${IMAGE_TAG}
databaseUrl: "${POSTGRES_URL}"
secretKey: "${SECRET_KEY}"
apiToken: "${API_TOKEN}"
api:
  replicas: 2
worker:
  replicas: 2
  persistence:
    accessMode: ReadWriteMany
    storageClass: ${RWX_STORAGE_CLASS}
  concurrency: 2
scheduler:
  replicas: 2
  intervalMs: 5000
EOF

helm upgrade --install gasbyte deploy/helm/gasbyte \
  --namespace "$NS" \
  -f /tmp/values-token.yaml \
  --wait --timeout 10m
kubectl -n "$NS" get pods -o wide
```

Expected: 2 API, 2 worker, 2 scheduler pods Running/Ready.

### 3.3 Seed configuration

Port-forward the Service and use the CLI:

```bash
kubectl -n "$NS" port-forward svc/gasbyte 3000:3000 >/tmp/pf.log 2>&1 &
export GASBYTE_API_URL=http://127.0.0.1:3000
export GASBYTE_API_TOKEN="$API_TOKEN"

gb source add --name src --connector source-postgres \
  --config "{\"url\":\"${POSTGRES_URL}\",\"schemas\":[\"src\"]}"
gb dest add --name dst --connector destination-postgres \
  --config "{\"url\":\"${POSTGRES_URL}\",\"schema\":\"dest\"}"
gb connection create --name ha --source src --destination dst \
  --stream src.items --read full_refresh --write append_deduped --pk id
```

If the CLI is not installed, use the same calls through `POST /api/sources`, `/api/destinations`, and
`/api/connections` with `Authorization: Bearer $API_TOKEN`.

Create an in-cluster client for Service-addressed tests:

```bash
kubectl -n "$NS" run client --image=curlimages/curl:latest --restart=Never \
  --command -- sleep 3600
kubectl -n "$NS" wait --for=condition=Ready pod/client --timeout=120s
```

The Service address from the client pod is `http://gasbyte:3000`.

---

## 4. Phase 1 — cluster and HA checks

Run each check independently and record the ID, command output, and outcome.

### HA-1 — API drain and Service routing with two replicas

Preconditions: 2 API replicas, a running job, and the client pod.

1. Start a job and capture its id:

   ```bash
   JOB=$(kubectl -n "$NS" exec client -- \
     curl -s -X POST -H "Authorization: Bearer $API_TOKEN" \
     http://gasbyte:3000/api/connections/ha/sync | jq -r '.job.id')
   echo "$JOB"
   ```

2. Start a request loop against the Service in the background:

   ```bash
   kubectl -n "$NS" exec client -- sh -c '
     : > /tmp/probe.log
     for i in $(seq 1 400); do
       code=$(curl -s -o /dev/null -w "%{http_code}" http://gasbyte:3000/api/health)
       echo "$code" >> /tmp/probe.log
       sleep 0.2
     done' &
   ```

3. Hold an SSE stream open (new terminal):

   ```bash
   kubectl -n "$NS" run sse --image=curlimages/curl:latest --restart=Never --command -- \
     curl -sN -H "Authorization: Bearer $API_TOKEN" \
     "http://gasbyte:3000/api/jobs/$JOB/events"
   kubectl -n "$NS" logs -f sse
   ```

4. Roll the API deployment:

   ```bash
   kubectl -n "$NS" rollout restart deploy/gasbyte-api
   kubectl -n "$NS" rollout status deploy/gasbyte-api --timeout=10m
   ```

5. Observe each terminating pod (`kubectl -n "$NS" describe pod <api-pod>`): readiness must flip to
   `503` before the container exits, and `terminationGracePeriodSeconds` must be 60.

6. Collect the loop results:

   ```bash
   kubectl -n "$NS" exec client -- sh -c 'sort /tmp/probe.log | uniq -c'
   ```

**Acceptance:** SSE reaches the job's `end` event (or completes without a transport error) within the
drain/grace window; the loop records no non-200 responses after readiness converges; `kubectl get
endpointslices` points at the new pods; no request is silently dropped.

**Evidence:** SSE log, probe histogram, `describe` output showing the 503-before-exit transition,
`rollout status`.

Maps to: *Verify API drain/failover with multiple replicas and in-flight requests behind a cluster
Service.*

### HA-2 — Rolling restart and pod termination

1. Repeat the probe loop from HA-1 without a job.
2. `kubectl -n "$NS" rollout restart deploy/gasbyte-api deploy/gasbyte-worker deploy/gasbyte-scheduler`
3. `kubectl -n "$NS" rollout status` each deployment.
4. Force-delete one API pod: `kubectl -n "$NS" delete pod <api-pod> --grace-period=0 --force`
5. Confirm the ReplicaSet recreates it and `/api/ready` returns 200.

**Acceptance:** every deployment converges to its replica count with all pods Ready; no pod remains
Terminating; the probe loop sees no non-200; a force-deleted pod is recreated and Ready.

**Evidence:** `kubectl get pods`, rollout statuses, probe histogram.

Maps to: *Verify rolling restart and pod termination behavior with the Helm chart.*

### HA-3 — Worker kill, lease recovery, exactly-one completion

1. Trigger the 1,000,000-row sync and capture `$JOB`.
2. Find the worker holding it:

   ```bash
   kubectl -n "$NS" logs -l app.kubernetes.io/component=worker --prefix --tail=200 | grep "$JOB"
   ```

3. Force-delete that pod mid-run:

   ```bash
   kubectl -n "$NS" delete pod <worker-pod> --grace-period=0 --force
   ```

4. Watch recovery. The default lease is 90 seconds (`GASBYTE_JOB_LEASE_SECONDS`) with a heartbeat at
   one third of the lease (capped at 15 seconds), and the reaper runs every 30 seconds:

   ```bash
   kubectl -n "$NS" logs -l app.kubernetes.io/component=worker --prefix -f | grep -E "lease|requeued|succeeded"
   ```

5. After completion, verify the job and destination:

   ```bash
   kubectl -n "$NS" exec client -- curl -s -H "Authorization: Bearer $API_TOKEN" \
     "http://gasbyte:3000/api/jobs/$JOB" | jq '.job | {status, attempts, error_class}'
   kubectl -n "$NS" exec deploy/postgres -- psql -U gasbyte -c \
     "select count(*) from dest.items;"
   ```

**Acceptance:** the peer reclaims the job after the lease expires; the job ends `succeeded` with
exactly one completion event; `dest.items` has 1,000,000 rows; no permanent `claimed`/`running` job
remains (`select status, count(*) from jobs group by status`).

**Evidence:** pre/post worker logs, job JSON, row count, job-status histogram.

Maps to: *Verify API replicas, scheduler leader election, worker leases, and pod restart behavior.*

### HA-4 — Scheduler leader kill without duplicate enqueue

1. Set a one-minute schedule:

   ```bash
   CONN=$(kubectl -n "$NS" exec client -- curl -s -H "Authorization: Bearer $API_TOKEN" \
     http://gasbyte:3000/api/connections | jq -r '.connections[] | select(.name=="ha") | .id')
   kubectl -n "$NS" exec client -- curl -s -X PATCH \
     -H "Authorization: Bearer $API_TOKEN" -H 'content-type: application/json' \
     -d '{"schedule":{"type":"interval","minutes":1}}' \
     "http://gasbyte:3000/api/connections/$CONN"
   ```

2. Identify the leader: the scheduler pod whose logs contain the most recent `scheduler pass`.

   ```bash
   kubectl -n "$NS" logs -l app.kubernetes.io/component=scheduler --prefix --tail=100 \
     | grep 'scheduler pass' | tail -5
   ```

3. Force-delete that pod.
4. Wait at least three scheduler intervals (about 1 minute plus `intervalMs`).
5. Count jobs created for the connection in the window:

   ```bash
   kubectl -n "$NS" exec client -- curl -s -H "Authorization: Bearer $API_TOKEN" \
     "http://gasbyte:3000/api/jobs?connection_id=$CONN&limit=50" \
     | jq '[.jobs[] | select(.trigger=="scheduled")] | length'
   ```

**Acceptance:** another replica logs `scheduler pass` after the kill; the surviving leader enqueues
each due run exactly once (no duplicate `scheduled` jobs for the same due time); no scheduling gap
longer than one interval + lock acquisition.

**Evidence:** leader logs before/after, job count per minute, `select count(*) from jobs where
connection_id = '...' and trigger = 'scheduled'`.

Maps to: *Verify API replicas, scheduler leader election, worker leases, and pod restart behavior.*

### HA-5 — Chart apply and workload verification

1. `kubectl -n "$NS" get deploy` shows API/worker/scheduler at the requested replica counts.
2. Only one scheduler passes the advisory lock per interval.
3. `kubectl -n "$NS" get pods -o wide` shows all pods Ready on expected nodes.
4. Restart one pod of each workload and confirm recovery (covered by HA-2/HA-3/HA-4).

**Acceptance:** chart applies from a clean namespace with the documented values; all workloads reach
Ready; leader election, leases, and pod restart behave as above.

**Evidence:** `helm get values`, `kubectl get deploy,pods`, leader log sample.

Maps to: *Apply the chart and ingress example to a real cluster; Verify API replicas, scheduler
leader election, worker leases, and pod restart behavior.*

### HA-6 — Service reachability, TLS, and NetworkPolicy

1. Apply the example policy (edit the namespace if yours differs from `gasbyte`):

   ```bash
   kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/networkpolicy.yaml
   ```

   After this, pods in other namespaces — including the `client` pod above — cannot reach the API
   Service. Use port-forward or the ingress for later phases, or add a temporary allow rule for the
   client namespace.

2. From a pod outside the namespace, direct access to the Service must fail:

   ```bash
   kubectl -n default run np-test --image=curlimages/curl:latest --restart=Never --rm -i \
     --command -- curl -m 5 -sS http://gasbyte.gasbyte.svc.cluster.local:3000/api/health
   ```

   Expected: timeout or connection refused, no HTTP body.

3. Through the ingress, the exempt health route must succeed:

   ```bash
   curl -sS -o /dev/null -w '%{http_code}\n' "https://${HOST}/api/health"   # 200
   ```

4. TLS: `curl -vI "https://${HOST}" 2>&1 | grep -E 'subject:|issuer:|HTTP/'` or
   `openssl s_client -connect ${HOST}:443 -servername ${HOST}`.

**Acceptance:** the Service is unreachable from another namespace; the ingress path works over valid
TLS; no `LoadBalancer`/`NodePort` exposes the API directly.

**Evidence:** failed direct curl, successful ingress curl, certificate output, `kubectl get svc`.

Maps to: *Confirm the Gasbyte Service is reachable only through the intended ingress, with TLS and a
NetworkPolicy.*

---

## 5. Phase 2 — authentication checks (proxy mode)

Deploy oauth2-proxy and upgrade Gasbyte to proxy mode.

If the cluster already fronts applications with a shared Google SSO, skip the bundled oauth2-proxy
and configure Gasbyte for the header that layer injects:

- Set `auth.header` to a plain email header (for example `X-Auth-Request-Email`). An ALB OIDC layer
  only passes `x-amzn-oidc-data` (a JWT); Gasbyte does not parse it, so a header-injecting proxy is
  required.
- Set `auth.trustedProxies` to the shared ingress/controller pod CIDR.
- Confirm the shared layer strips client-supplied copies of that header.
- Then run AUTH-1..AUTH-8, replacing the oauth2-proxy-specific sign-in/sign-out steps with the shared
  SSO flow.

### 5.1 Create the OAuth secret and deploy oauth2-proxy

Skip this if the cluster already runs a shared oauth2-proxy; use its login host as `OAUTH_HOST`.

```bash
kubectl create namespace oauth2-proxy --dry-run=client -o yaml | kubectl apply -f -
kubectl -n oauth2-proxy create secret generic oauth2-proxy \
  --from-literal=client-id="$GOOGLE_CLIENT_ID" \
  --from-literal=client-secret="$GOOGLE_CLIENT_SECRET" \
  --from-literal=cookie-secret="$(openssl rand -base64 32 | head -c 32)" \
  --dry-run=client -o yaml | kubectl apply -f -
```

Edit `deploy/helm/gasbyte/examples/oauth2-proxy/oauth2-proxy.yaml`:

- `--email-domain=${DOMAIN}`
- `--cookie-domain=.${DOMAIN}` and `--whitelist-domain=.${DOMAIN}`
- `--redirect-url=https://${OAUTH_HOST}/oauth2/callback`
- the login Ingress host and TLS secret: `${OAUTH_HOST}`

Then apply it:

```bash
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/oauth2-proxy.yaml
kubectl -n oauth2-proxy rollout status deploy/oauth2-proxy --timeout=5m
```

### 5.2 Upgrade Gasbyte to proxy mode

```bash
cat > /tmp/values-proxy.yaml <<EOF
fullnameOverride: gasbyte
image:
  tag: ${IMAGE_TAG}
databaseUrl: "${POSTGRES_URL}"
secretKey: "${SECRET_KEY}"
apiToken: ""
api:
  replicas: 2
worker:
  replicas: 2
  persistence:
    accessMode: ReadWriteMany
    storageClass: ${RWX_STORAGE_CLASS}
  concurrency: 2
scheduler:
  replicas: 2
  intervalMs: 5000
auth:
  mode: proxy
  header: X-Auth-Request-Email
  # Use the ingress-nginx pod CIDR, for example 10.42.0.0/16 on k3s.
  trustedProxies: "10.42.0.0/16"
  adminEmails: "${ADMIN_EMAIL}"
  editorEmails: "${EDITOR_EMAIL}"
  defaultRole: viewer
  allowToken: false
  allowUnsafe: false
  signOutUrl: "https://${OAUTH_HOST}/oauth2/sign_out?rd=https%3A%2F%2F${HOST}%2F"
EOF

helm upgrade --install gasbyte deploy/helm/gasbyte \
  --namespace "$NS" \
  -f /tmp/values-proxy.yaml \
  --wait --timeout 10m
```

If you must use `trustedProxies: "*"`, set `allowUnsafe: true`; the chart refuses to render otherwise.
Keep the NetworkPolicy in place.

### 5.3 Ingress

Edit `deploy/helm/gasbyte/examples/oauth2-proxy/ingress.yaml` (ingress-nginx) or
`ingress-f5-nginx.yaml` (F5 NGINX): host, TLS secret, `${OAUTH_HOST}` in the sign-in redirect, and the
oauth2-proxy Service address. Apply it:

```bash
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/ingress.yaml
kubectl -n "$NS" get ingress
```

### AUTH-1 — Google login and session

1. Open `https://${HOST}/` in a clean browser profile.
2. Sign in with the admin Google account and approve the app.
3. Confirm you return to the Gasbyte UI, the page loads, and **no API token prompt appears**.
4. Confirm `curl -s "https://${HOST}/api/auth/config"` reports `"mode":"proxy"`.

**Acceptance:** login completes through Google, the UI loads, no token prompt, and the config
endpoint reports proxy mode.

**Evidence:** browser screenshot, redirect chain (`curl -sI https://${HOST}/` → 302 to Google while
signed out), `api/auth/config` JSON.

Maps to: *Deploy the oauth2-proxy example with a real Google Workspace tenant; Verify Google login,
callback, `X-Auth-Request-Email` injection, and role mapping; Confirm the browser UI has no token
prompt in proxy mode.*

### AUTH-2 — Identity and role mapping

With the admin session cookie (copy the `Cookie` header from the browser if using curl):

```bash
curl -s -H "Cookie: <admin-cookie>" "https://${HOST}/api/auth/me" | jq
```

Expected: `actor` equals the admin email, `role` is `admin`.

Repeat for the editor and viewer accounts. Expected roles: `editor` and `viewer`.

**Acceptance:** each identity maps to the configured role; the admin can call an admin-only route
(`GET /api/audit` 200), the editor cannot (403), and the viewer cannot mutate (403).

**Evidence:** `api/auth/me` for all three, status codes for `/api/audit` and a mutating call.

Maps to: *Verify admin, editor, and viewer permissions against the real ingress; Verify Google login,
callback, header injection, and role mapping.*

### AUTH-3 — Forged identity header without a session

```bash
curl -sS -o /dev/null -w '%{http_code}\n' -H "X-Auth-Request-Email: ${ADMIN_EMAIL}" \
  "https://${HOST}/api/auth/me"
```

Expected: 302 to Google (or 401). It must not return an authenticated identity.

Also try a direct pod connection:

```bash
kubectl -n "$NS" port-forward svc/gasbyte 3000:3000 >/tmp/pf.log 2>&1 &
curl -sS -o /dev/null -w '%{http_code}\n' -H "X-Auth-Request-Email: ${ADMIN_EMAIL}" \
  http://127.0.0.1:3000/api/auth/me
```

Expected: 401 “request did not arrive through a trusted authentication proxy”.

**Acceptance:** a forged header is never accepted; the pod rejects headers from untrusted peers.

**Evidence:** status codes and response bodies; port-forward test output.

Maps to: *Verify an untrusted direct request with a forged header is rejected; Confirm the ingress
overrides or strips client-supplied identity headers.*

### AUTH-4 — Ingress cannot be overridden by a client header

Using the viewer session cookie, add a forged admin header:

```bash
curl -s -H "Cookie: <viewer-cookie>" -H "X-Auth-Request-Email: ${ADMIN_EMAIL}" \
  "https://${HOST}/api/auth/me" | jq
```

Expected: role remains `viewer`; the client-supplied header is replaced by the ingress's
`auth-response-headers` value.

**Acceptance:** the injected identity wins; the client header has no effect.

**Evidence:** response JSON, ingress-nginx access log showing the auth subrequest and upstream.

Maps to: *Verify a request through the ingress cannot override the injected header; Confirm the ingress
overrides or strips client-supplied identity headers.*

### AUTH-5 — Session expiry

1. Temporarily set `--cookie-expire=2m` and `--cookie-refresh=0` in
   `oauth2-proxy.yaml`, apply, and re-login.
2. Wait 2–3 minutes, then reload the UI or call `/api/auth/me` with the old cookie.
3. Restore the original flags and redeploy.

Expected: the expired session redirects to Google login; no Gasbyte API accepts the stale cookie.

**Acceptance:** expiry returns the UI to the ingress login flow.

**Evidence:** timestamps, response status/redirect, oauth2-proxy logs.

Maps to: *Verify session expiry returns the UI to the ingress login flow.*

### AUTH-6 — Sign-out

1. Click the UI sign-out control.
2. Confirm it opens `https://${OAUTH_HOST}/oauth2/sign_out?rd=...`.
3. Confirm the oauth2-proxy cookie is cleared and the next request redirects to Google.

Note: the user may remain signed in to Google itself; the test is the oauth2-proxy session.

**Acceptance:** the configured sign-out URL is used, the cookie is cleared, and the next request
requires login.

**Evidence:** browser network trace, `Set-Cookie` expiry, oauth2-proxy logs.

Maps to: *Verify sign-out clears the oauth2-proxy session and uses the configured sign-out URL.*

### AUTH-7 — Token mode still works (upgrade to token mode)

```bash
cat > /tmp/values-token-upgrade.yaml <<EOF
fullnameOverride: gasbyte
image:
  tag: ${IMAGE_TAG}
databaseUrl: "${POSTGRES_URL}"
secretKey: "${SECRET_KEY}"
apiToken: "${API_TOKEN}"
api:
  replicas: 2
worker:
  replicas: 2
  persistence:
    accessMode: ReadWriteMany
    storageClass: ${RWX_STORAGE_CLASS}
scheduler:
  replicas: 2
auth:
  mode: token
EOF
helm upgrade --install gasbyte deploy/helm/gasbyte -n "$NS" \
  -f /tmp/values-token-upgrade.yaml --wait --timeout 10m
```

The oauth ingress still enforces Google login, so bypass it for the token-mode checks:

```bash
kubectl -n "$NS" port-forward svc/gasbyte 3000:3000
```

1. `curl -s -H "Authorization: Bearer $API_TOKEN" http://127.0.0.1:3000/api/connections` → 200.
2. `curl -s http://127.0.0.1:3000/api/connections` → 401.
3. Open `http://127.0.0.1:3000` in a clean profile: it prompts for a token, and the token grants
   access.
4. Run `gb --api http://127.0.0.1:3000 --token "$API_TOKEN" connection list`.

**Acceptance:** API and CLI accept the token; unauthenticated requests are rejected; the UI prompts
for a token.

**Evidence:** status codes, CLI output, UI screenshot.

Maps to: *Verify the token mode still works for CLI and API clients; Confirm the browser UI has no
token prompt in proxy mode and still prompts in token mode.*

### AUTH-8 — Proxy mode with `allowToken` for CLI access

1. Upgrade back to proxy mode with `auth.allowToken: true` and a non-empty `apiToken`.
2. Port-forward the Service.
3. `gb --api http://127.0.0.1:3000 --token "$API_TOKEN" connection list` → success.
4. Set `allowToken: false`, upgrade, retry → 401 “missing X-Auth-Request-Email…”.

**Acceptance:** the bearer token works only when `allowToken` is enabled; the CLI reaches the API via
port-forward.

**Evidence:** CLI output and status codes for both settings.

Maps to: *Verify `proxy` mode with `GASBYTE_AUTH_ALLOW_TOKEN=true` for CLI access via port-forward, if
supported.*

### AUTH-9 — `none` mode (isolated cluster only)

Use a separate namespace or a disposable cluster. Set `auth.mode=none` and `auth.allowUnsafe=true`;
the chart refuses otherwise. Reach the UI through port-forward (the oauth ingress would still force
login). Confirm it loads without a login or token prompt and that `/api/auth/config` reports
`"mode":"none"`. Delete the namespace afterwards.

**Acceptance:** no banner or prompt; the mode is explicitly acknowledged as unsafe.

**Evidence:** screenshot and config JSON.

Maps to: *Verify token, proxy, and none modes through the browser UI.*

---

## 6. Phase 3 — observability and audit

Run this phase in the auth mode currently installed: token mode (after Phase 1 or AUTH-7) uses the
bearer token; proxy mode uses a browser session cookie or a bearer token when `allowToken` is on.

### OBS-1 — Audit survives API restarts

1. As admin, perform several audited actions (login, list, mutate).
2. `kubectl -n "$NS" rollout restart deploy/gasbyte-api` and wait.
3. Query the audit API and UI tab:

   ```bash
   # token mode
   curl -s -H "Authorization: Bearer $API_TOKEN" \
     "https://${HOST}/api/audit?limit=20" | jq '.audit | length'
   # proxy mode
   curl -s -H "Cookie: <admin-cookie>" "https://${HOST}/api/audit?limit=20" | jq '.audit | length'
   ```

**Acceptance:** rows written before the restart are still readable afterwards, with actor, action,
path, status, and timestamp; the UI Audit tab loads the same rows.

**Evidence:** before/after counts, sample rows, screenshot.

Maps to: *Verify audit logs survive API restarts and are readable in the staged deployment.*

### OBS-2 — Structured logs, job history, metrics, alerts

1. `kubectl -n "$NS" logs deploy/gasbyte-api --tail=20` and the worker/scheduler logs: JSON lines with
   `level`, `msg`, and contextual fields.
2. Job history: `curl -s -H "Authorization: Bearer $API_TOKEN" http://127.0.0.1:3000/api/jobs` shows
   the HA-3/HA-4 jobs with timings and attempts.
3. Metrics: `curl -s -H "Authorization: Bearer $API_TOKEN" http://127.0.0.1:3000/api/metrics` contains
   the Gasbyte job/attempt/connection series.
4. Alerts: create a channel to a reachable webhook receiver and trigger a failing job.

   ```bash
   gb alert add --name test --url https://webhook.site/<id> --events job_failed
   ```

   Use an in-cluster echo receiver if the cluster has no egress:
   `kubectl -n "$NS" run echo --image=mendhak/http-https-echo:latest --port 8080` and point the alert
   at `http://echo:8080`.

**Acceptance:** logs are structured; history and metrics reflect the test jobs; the alert is delivered
and recorded; the audit UI shows the corresponding events.

**Evidence:** log samples, metrics excerpt, webhook request body, job history JSON, screenshot.

Maps to: *Verify structured logs, job history, metrics, alerts, and audit in a staged deployment.*

---

## 7. Phase 4 — artifact checks (Docker host)

Run these on a machine with Docker or Podman.

### ART-1 — Compose deployment

```bash
cd deploy/compose   # or repo root for docker-compose.yml
IMAGE_TAG=1.0.0-beta.14 docker compose up -d
curl -s http://127.0.0.1:3000/api/health
curl -s http://127.0.0.1:3000/api/ready
docker compose ps
docker compose down -v
```

**Acceptance:** all services start; health and readiness return 200; the API reports the release
version.

Maps to: *Verify compose deployment with the release image.*

### ART-2 — Published image smoke (for `1.0.0`)

```bash
docker pull ghcr.io/sgsaravana/gasbyte:1.0.0
docker image inspect ghcr.io/sgsaravana/gasbyte:1.0.0 \
  --format '{{ index .Config.Labels "org.opencontainers.image.version" }}'
docker run --rm --entrypoint bun ghcr.io/sgsaravana/gasbyte:1.0.0 --version
```

Expected: label `1.0.0`, Bun `1.4.5`, and the image starts with the documented environment.

Maps to: *Smoke-test the published `1.0.0` image and chart, including the GitHub Container Registry
pull path.*

---

## 8. Results sheet

Copy this table into the PR or a `TEST_RESULTS.md` and fill it in.

| ID | Check | Result | Evidence |
|---|---|---|---|
| HA-1 | API drain behind Service | | |
| HA-2 | Rolling restart / pod termination | | |
| HA-3 | Worker kill / lease recovery | | |
| HA-4 | Scheduler leader kill | | |
| HA-5 | Chart apply / replicas / leases | | |
| HA-6 | TLS + NetworkPolicy | | |
| AUTH-1 | Google login, no token prompt | | |
| AUTH-2 | Identity and role mapping | | |
| AUTH-3 | Forged header rejected | | |
| AUTH-4 | Ingress cannot be overridden | | |
| AUTH-5 | Session expiry | | |
| AUTH-6 | Sign-out | | |
| AUTH-7 | Token mode (API/CLI/UI) | | |
| AUTH-8 | Proxy + allowToken CLI | | |
| AUTH-9 | None mode (isolated) | | |
| OBS-1 | Audit survives API restart | | |
| OBS-2 | Logs, jobs, metrics, alerts, audit | | |
| ART-1 | Compose deployment | | |
| ART-2 | Published image smoke (1.0.0) | | |

## 9. Stop conditions and cleanup

- If a check fails, capture `kubectl describe`, pod logs, API status codes, and the relevant database
  rows, then stop that phase. Do not tick the checklist item.
- Do not use `allowUnsafe` or `auth.mode=none` outside a disposable cluster.
- Delete the test namespace, port-forwards, and any webhook receiver afterwards.

```bash
kubectl delete namespace "$NS"
pkill -f "port-forward svc/gasbyte" || true
```
