# Google Workspace login with ingress-nginx and oauth2-proxy

This example puts Gasbyte behind an nginx ingress that delegates login to
[oauth2-proxy](https://oauth2-proxy.github.io/oauth2-proxy/) using Google as the
identity provider. oauth2-proxy performs the Google Workspace login and returns
the authenticated email in `X-Auth-Request-Email`; ingress-nginx copies that
header onto the request to Gasbyte, which trusts it in `proxy` auth mode.

The manifests use the `gasbyte` namespace and the host `gasbyte.example.com`.
Replace both, plus the Google Workspace domain, before applying.

## How the header is injected

1. ingress-nginx makes an internal auth subrequest to `/oauth2/auth`.
2. oauth2-proxy validates the session cookie and, because of
   `--set-xauthrequest=true`, returns `X-Auth-Request-Email`.
3. The ingress annotation
   `nginx.ingress.kubernetes.io/auth-response-headers` copies that response
   header onto the upstream request.
4. Gasbyte reads `X-Auth-Request-Email` from the trusted ingress peer and maps
   the address to a role.

Keep the Gasbyte Service internal (ClusterIP) and restrict it to the ingress
controller; the CIDR check only proves the request came from a proxy, not that
the proxy is the only reachable path.

## 1. Create the Google OAuth client

In the Google Cloud console:

1. Configure the OAuth consent screen. For a Workspace-only deployment, choose
   **Internal** so only organization accounts can consent.
2. Create an OAuth client of type **Web application**.
3. Add an authorized redirect URI:

   ```text
   https://gasbyte.example.com/oauth2/callback
   ```

4. Save the client ID and client secret.

## 2. Create the oauth2-proxy secret

```bash
kubectl create namespace gasbyte --dry-run=client -o yaml | kubectl apply -f -

kubectl -n gasbyte create secret generic oauth2-proxy \
  --from-literal=client-id="$GOOGLE_CLIENT_ID" \
  --from-literal=client-secret="$GOOGLE_CLIENT_SECRET" \
  --from-literal=cookie-secret="$(openssl rand -base64 32)" \
  --dry-run=client -o yaml | kubectl apply -f -
```

`cookie-secret` must be 16, 24, or 32 bytes. `openssl rand -base64 32` produces
a base64-encoded 32-byte value, which oauth2-proxy accepts.

## 3. Deploy oauth2-proxy

Edit `oauth2-proxy.yaml` and replace `example.com` and `gasbyte.example.com`,
then apply it:

```bash
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/oauth2-proxy.yaml
```

## 4. Install Gasbyte in proxy mode

Edit `values-proxy.yaml`:

- Set `databaseUrl` and `secretKey`.
- Set `auth.trustedProxies` to the CIDR used by your ingress-nginx controller
  pods. If you do not know it, use `*` only together with a NetworkPolicy that
  limits access to the ingress controller.
- Set `auth.adminEmails`, `auth.editorEmails`, and the sign-out URL for your
  domain.

Then install:

```bash
helm upgrade --install gasbyte deploy/helm/gasbyte \
  --namespace gasbyte \
  -f deploy/helm/gasbyte/examples/oauth2-proxy/values-proxy.yaml
```

The values set `fullnameOverride: gasbyte`, so the chart Service is named
`gasbyte` as referenced by the ingress. `apiToken` can stay empty in proxy mode.

## 5. Create the ingresses

Edit `ingress.yaml` for your host and TLS secret, then apply it:

```bash
kubectl apply -f deploy/helm/gasbyte/examples/oauth2-proxy/ingress.yaml
```

The first Ingress routes `/oauth2` to oauth2-proxy without authentication. The
second routes everything else to Gasbyte and uses oauth2-proxy as an external
auth service.

## Verify

- `https://gasbyte.example.com/` should redirect to Google, then return to the
  Gasbyte UI.
- `kubectl -n gasbyte logs deploy/oauth2-proxy` should show successful auth
  requests.
- The Gasbyte UI should not ask for an API token; `/api/auth/config` returns
  `"mode":"proxy"`.

The UI sign-out button opens
`https://gasbyte.example.com/oauth2/sign_out?rd=...`, which clears the
oauth2-proxy cookie. The user may still be signed in to Google itself.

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
