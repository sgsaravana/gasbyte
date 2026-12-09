# Google Workspace login with oauth2-proxy

This example puts Gasbyte behind an nginx ingress that checks every request
against a shared [oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/)
using Google as the identity provider. oauth2-proxy runs on its own login host
and sets its session cookie on the parent domain, so one Google login covers
Gasbyte and any other app behind the same proxy. Gasbyte trusts the
`X-Auth-Request-Email` header the ingress sets, in `proxy` auth mode.

This is the layout of a working staging deployment: Google Workspace login,
two ingress controllers (ingress-nginx and F5 NGINX), and the NetworkPolicies
below.

| File | What it is |
|---|---|
| `oauth2-proxy.yaml` | Shared oauth2-proxy, its Service, and the login host Ingress (namespace `oauth2-proxy`) |
| `values-proxy.yaml` | Gasbyte chart values for `proxy` mode |
| `ingress.yaml` | Gasbyte Ingress for ingress-nginx (`nginx.ingress.kubernetes.io/*`) |
| `ingress-f5-nginx.yaml` | Gasbyte Ingress for F5 NGINX Ingress Controller (`nginx.org/*`) |
| `networkpolicy.yaml` | API reachable only from the ingress controllers; no egress to node metadata |

Replace `example.com`, `oauth.example.com`, `gasbyte.example.com`, the TLS
secret `example-tls`, and the Google Workspace domain before applying.

## How the header is set

1. The ingress makes an internal auth subrequest to oauth2-proxy's
   `/oauth2/auth`.
2. oauth2-proxy checks the session cookie. Signed in: it answers 202 and,
   because of `--set-xauthrequest=true`, returns `X-Auth-Request-Email`.
   Signed out: it answers 401 and the ingress redirects to
   `https://oauth.example.com/oauth2/start?rd=<original URL>`.
3. The ingress sets `X-Auth-Request-Email` on the request to Gasbyte from
   oauth2-proxy's answer, **replacing** any value the client sent
   (`auth-response-headers` on ingress-nginx, `proxy_set_header` on F5 NGINX).
4. Gasbyte accepts the header only from a peer in `auth.trustedProxies` and
   maps the email to a role.

The trusted-CIDR check only proves the request came from inside the pod
network. `networkpolicy.yaml` is what makes the ingress controllers the only
pods that can reach the API.

## 1. Create the Google OAuth client

In the Google Cloud console:

1. Configure the OAuth consent screen. For a Workspace-only deployment, choose
   **Internal** so only organization accounts can consent.
2. Create an OAuth client of type **Web application**.
3. Add the authorized redirect URI of the login host:

   ```text
   https://oauth.example.com/oauth2/callback
   ```

4. Save the client ID and client secret.

## 2. Deploy the shared oauth2-proxy

Skip this if your cluster already runs one; point the Gasbyte ingress at it in
step 4 instead.

```bash
kubectl create namespace oauth2-proxy --dry-run=client -o yaml | kubectl apply -f -

kubectl -n oauth2-proxy create secret generic oauth2-proxy \
  --from-literal=client-id="$GOOGLE_CLIENT_ID" \
  --from-literal=client-secret="$GOOGLE_CLIENT_SECRET" \
  --from-literal=cookie-secret="$(openssl rand -base64 32 | head -c 32)" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/oauth2-proxy.yaml
```

`cookie-secret` must be 16, 24, or 32 bytes.

## 3. Install Gasbyte in proxy mode

Edit `values-proxy.yaml`:

- Set `databaseUrl` and `secretKey`, or set `existingSecret` to a Secret you
  manage (for example from External Secrets) holding `DATABASE_URL` and
  `GASBYTE_SECRET_KEY`.
- Set `auth.trustedProxies` to the pod network the ingress controllers run in
  (for example the cluster VPC CIDR).
- Set `auth.adminEmails`, `auth.editorEmails`, and the sign-out URL for your
  domain. Both lists accept exact addresses or globs. Admin takes precedence over
  editor; users in neither list get `auth.defaultRole`. To keep everyone else a
  viewer, list only the editor addresses, for example
  `editorEmails: "bob@example.com,carol@example.com"`.

Then install:

```bash
helm upgrade --install gasbyte deploy/helm/gasbyte \
  --namespace gasbyte --create-namespace \
  -f deploy/helm/gasbyte/examples/oauth2-proxy/values-proxy.yaml
```

The values set `fullnameOverride: gasbyte`, so the chart Service is named
`gasbyte` as the ingresses expect. `apiToken` can stay empty in proxy mode.

## 4. Apply the NetworkPolicies, then the ingress

Apply the policies first, so the API is never reachable from other pods. Edit
the controller namespace names in `networkpolicy.yaml` to match your cluster.

```bash
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/networkpolicy.yaml
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/ingress.yaml          # ingress-nginx
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/ingress-f5-nginx.yaml # F5 NGINX, if used
```

## Verify

- `https://gasbyte.example.com/` redirects to Google through
  `oauth.example.com`, then returns to the Gasbyte UI.
- The UI does not ask for an API token; `/api/auth/config` returns
  `"mode":"proxy"`, and `/api/auth/me` returns the signed-in email as `actor`
  with its `role`.
- A forged header is replaced, not trusted:

  ```bash
  curl -s -b "_oauth2_proxy=<your session cookie>" \
    -H "X-Auth-Request-Email: someone-else@example.com" \
    https://gasbyte.example.com/api/auth/me
  ```

  The `actor` is your own email, not `someone-else@example.com`.
- Sign-out (the UI button) opens `auth.signOutUrl`, which clears the
  oauth2-proxy cookie for every app under `example.com`. The user may still be
  signed in to Google itself.

## CLI access

Proxy mode does not accept bearer tokens by default. To use the CLI against a
local port-forward:

```bash
GASBYTE_AUTH_ALLOW_TOKEN=true   # in values-proxy.yaml
GASBYTE_API_TOKEN=<token>       # set apiToken in values-proxy.yaml
kubectl -n gasbyte port-forward svc/gasbyte 3000:3000
GASBYTE_API_URL=http://127.0.0.1:3000 gb connection list
```

## Google Cloud IAP alternative

On GKE, IAP can perform the Google Workspace login instead of oauth2-proxy. IAP
injects:

```text
X-Goog-Authenticated-User-Email: accounts.google.com:user@example.com
```

Set:

```yaml
auth:
  mode: proxy
  header: X-Goog-Authenticated-User-Email
  trustedProxies: "10.0.0.0/8" # source range that reaches the pods
```

Attach an IAP-enabled `BackendConfig` to the chart's Service:

```yaml
apiVersion: cloud.google.com/v1
kind: BackendConfig
metadata:
  name: gasbyte-iap
  namespace: gasbyte
spec:
  iap:
    enabled: true
    oauthclientCredentials:
      secretName: gasbyte-iap-oauth
```

```bash
kubectl -n gasbyte create secret generic gasbyte-iap-oauth \
  --from-literal=client_id="$GOOGLE_CLIENT_ID" \
  --from-literal=client_secret="$GOOGLE_CLIENT_SECRET"

kubectl -n gasbyte annotate service gasbyte \
  cloud.google.com/backend-config='{"default":"gasbyte-iap"}'
```

Use the same GKE Ingress/BackendConfig setup you normally use for IAP. Gasbyte
strips the `accounts.google.com:` prefix automatically.
