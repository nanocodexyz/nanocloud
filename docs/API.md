# nanocloud API

Every route is JSON over HTTP/1.1 on the serve port. This page covers authentication and API keys; the README lists the scope, session and automation routes.

## Authentication

`serve` turns bearer auth on when it gets an admin token: `admin_token=` on the command line or `NANOCLOUD_ADMIN_TOKEN` in the environment (the chart sets it from the Secret named by `api.adminTokenSecret`). Without one the API is open to anyone who reaches it, and `serve` says so at start.

With auth on, every route except `GET /healthz`, `GET /readyz`, `GET /metrics` and `POST /v1/hooks/{hook}` (whose path is its own secret) needs `Authorization: Bearer <token>`, where the token is the admin token or an API key. A missing token answers 401 `{"error":"unauthorized"}`, an unknown, revoked or expired one 401 `{"error":"invalid_api_key"}`, both with `www-authenticate: Bearer`; a key that is not an admin key answers 403 `{"error":"admin_only"}` on `/admin/*` and `/v1/keys`.

API keys are `nc_` followed by 64 hex characters. Postgres keeps only each key's SHA-256 (`nanocloud_api_key`, created by `migrate`), so a key is shown once, when it is created. Every replica checks keys against Postgres and remembers an answer for `auth_cache_ms` (default 1000), so a revoked key stops working on every replica within that window. Requests one replica forwards to another carry their `Authorization` header and are checked again there.

```sh
export NC=http://127.0.0.1:8080 ADMIN=...        # the admin token from the Secret
curl -s -X POST $NC/v1/keys -H "authorization: Bearer $ADMIN" -d '{"name":"ci"}'
# {"id":"key_3f…","name":"ci","key":"nc_9a…","prefix":"nc_9a1b2c3d","admin":false,"created_ms":…,"expires_ms":null}
export KEY=nc_9a…
curl -s $NC/v1/me -H "authorization: Bearer $KEY"
# {"id":"key_3f…","admin":false,"auth":true}
```

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/v1/me` | | `{"id","admin","auth"}`: the caller (`id` is `admin` for the admin token) |
| POST | `/v1/keys` | `{"name"?,"admin"?,"expires_ms"?}` | 201 `{"id","name","key","prefix","admin","created_ms","expires_ms"}`; `key` is shown only here |
| GET | `/v1/keys?before=ID&revoked=1` | | `{"keys":[{"id","name","prefix","admin","created_ms","expires_ms","revoked_ms","used_ms"}],"next"}`, newest first; `revoked=1` includes revoked keys; `next` is the `before` of the next page |
| DELETE | `/v1/keys/{id}` (or POST `/v1/keys/{id}/revoke`) | | `{"id","revoked":true,"revoked_ms"}`; revoking twice keeps the first time |

Only admin keys and the admin token manage keys. An admin key can do everything the admin token can, including minting more admin keys. `expires_ms` is a Unix time in milliseconds after which the key stops working. `used_ms` is when Postgres last checked the key, so it trails real use by up to `auth_cache_ms`.

```sh
curl -s "$NC/v1/keys" -H "authorization: Bearer $ADMIN"
curl -s -X DELETE $NC/v1/keys/key_3f… -H "authorization: Bearer $ADMIN"
```
