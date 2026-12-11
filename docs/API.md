# nanocloud API

Every route is JSON over HTTP/1.1 on the serve port. This page covers authentication and API keys, backends and models, sessions and turns, streaming, idempotency, usage, errors and pagination; the README covers scopes, automations and how sessions run.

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

## Backends and models

With `platform=1` a replica runs sessions on every nanocode backend it has a login for: `claude` and `codex` (subscriptions, see the README's Credentials), `antigravity` (Gemini) and `pi` (Anthropic, OpenAI or Gemini API keys). Each login is a file in the `credentials=DIR` directory that seeds Postgres the first time; after that Postgres holds it:

| Backend | File | Keys |
|---|---|---|
| `claude` | `claude.json` | Claude Code's `~/.claude/.credentials.json` |
| `codex` | `codex.json` | Codex's `~/.codex/auth.json` |
| `antigravity` | `antigravity.json` | `{"GEMINI_API_KEY"}` or `{"AGY_LLM_GATEWAY_URL"}` |
| `pi` | `pi.json` | any of `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, each with an optional `*_BASE_URL` |

A backend without a login is listed with `"available":false` and the reason, and creating a session on it answers 503 `backend_unavailable`.

```sh
curl -s $NC/v1/backends -H "authorization: Bearer $KEY"
# {"backends":[{"id":"claude","available":false,"error":"no Claude login: …","default_model":"claude-…","models":[…],"any_model":false},…,{"id":"pi","available":true,"providers":["anthropic"],…}]}
curl -s $NC/v1/models -H "authorization: Bearer $KEY"
# {"object":"list","data":[{"id":"claude-…","object":"model","owned_by":"claude","harness":"claude","name":"…","efforts":[…],"effort":"…","available":false},…]}
```

`claude` and `codex` take only the models nanocode pins for them; `antigravity` and `pi` (`any_model`) take any model id their provider serves.

## Sessions and turns

A session is one agent conversation on one backend and model. A turn is one prompt and the agent's work on it; turns run one at a time per session, in order.

| Method | Path | Body | Answer |
|---|---|---|---|
| POST | `/v1/sessions` | `{"scope","harness"?,"model"?,"thinking"?,"title"?,"instructions"?,"prompt"?}` | 201 session, with `"turn"` when `prompt` started one; 200 for a replayed `Idempotency-Key` |
| GET | `/v1/sessions?scope=S&limit=N&before=ID&deleted=1` | | `{"sessions":[session],"next"}`, newest first |
| GET | `/v1/sessions/{id}` | | session |
| POST | `/v1/sessions/{id}` | `{"title"}` | session; `null` clears the title |
| DELETE | `/v1/sessions/{id}` (or POST `…/delete`) | | `{"id","deleted":true,"deleted_ms","cancelled"}`; cancels its turns, refuses new ones |
| POST | `/v1/sessions/{id}/turns` (or `…/prompt`) | `{"prompt","request_id"?}` | 201 `{"id","session","turn","request_id","created"}`; queued behind earlier turns |
| GET | `/v1/sessions/{id}/turns?after=N&limit=N` | | `{"id","turns":[turn],"next"}` |
| GET | `/v1/sessions/{id}/turns/{turn}` | | turn |
| POST | `/v1/sessions/{id}/turns/{turn}/cancel` | | `{"id","turn","cancelling":true}`; 409 `turn_ended` once it ended |
| POST | `/v1/sessions/{id}/cancel` | | `{"id","cancelled":[turn]}`: every queued or running turn |
| GET | `/v1/sessions/{id}/events?after=N&wait_ms=W` | | `{"events":[{"seq","at_ms","turn","kind","data"}],"next"}`, at most `events_page` events after `N`, waiting up to `W` ms (at most `events_wait_ms_max`) for the first; or a stream (below) |
| GET | `/v1/sessions/{id}/usage` | | `{"id","harness","model","usage"}` |
| GET | `/v1/usage?scope=S&since=MS&until=MS` | | `{"models":[{"harness","model",…totals}],"total"}` over turns that ended in `[since, until)` |

`harness` defaults to `claude` and `model` to the backend's first model. `thinking` is a nanocode thinking level (`low`, `medium`, `high`, …); `instructions` are added to the agent's own system prompt.

A session is `{"id","scope","harness","model","title","thinking","created_ms","epoch","node","turns","events","state","error"?,"deleted_ms","usage"}`, where `state` is `queued` or `running` while a turn waits or runs, `failed` when the latest turn failed, else `idle`. A turn is `{"session","turn","request_id","origin","state","prompt","created_ms","started_ms","ended_ms","final_message","error","usage"}`, with `state` one of `queued`, `running`, `cancelling`, `done`, `failed`, `cancelled`. `usage` is `{"input_tokens","cached_input_tokens","cache_write_input_tokens","output_tokens","reasoning_output_tokens","total_tokens","cost_nano_usd"}` as the backend reported it, and a session's or `/v1/usage`'s totals sum it over turns (`cost_nano_usd` is `null` when no turn was priced).

```sh
S=$(curl -s -X POST $NC/v1/sessions -H "authorization: Bearer $KEY" \
  -d '{"scope":"demo","harness":"pi","model":"claude-sonnet-4-5","title":"hello"}' | jq -r .id)
curl -s -X POST $NC/v1/sessions/$S/turns -H "authorization: Bearer $KEY" -d '{"prompt":"Say hi"}'
# {"created":true,"id":"019…","request_id":null,"session":"019…","turn":1}
curl -s $NC/v1/sessions/$S/turns/1 -H "authorization: Bearer $KEY"
# {"state":"done","final_message":"Hi!","usage":{"input_tokens":12,…},…}
```

## Streaming

`GET /v1/sessions/{id}/events` with `Accept: text/event-stream` (or `?stream=1`) streams the session's events as server-sent events, each `id: SEQ`, `event: KIND` and `data: {"seq","at_ms","turn","kind","data"}`, starting after `?after=N` or the `Last-Event-ID` a reconnecting client sends, so a client that drops resumes where it left off. `?turn=N` ends the stream after that turn's `turn.done`, `turn.failed` or `turn.cancelled`. A quiet stream sends a `: keepalive` comment every `stream_keepalive_ms` (15 s), and every stream ends after `stream_ms_max` (5 min); reconnect with `Last-Event-ID` to go on.

`POST /v1/sessions` with a `prompt` and `POST /v1/sessions/{id}/turns` stream that turn the same way when the request carries `Accept: text/event-stream`, from the session's events just before the turn to its end.

```sh
curl -N -X POST $NC/v1/sessions/$S/turns -H "authorization: Bearer $KEY" \
  -H 'accept: text/event-stream' -d '{"prompt":"Count to three"}'
# id: 7
# event: turn.started
# data: {"seq":7,"at_ms":…,"turn":2,"kind":"turn.started","data":{"epoch":1,"prompt":"Count to three","origin":"api"}}
# …
# event: turn.done
# data: {"seq":12,…,"kind":"turn.done","data":{"final_message":"1, 2, 3","usage":{…}}}
```

## Idempotency

`POST /v1/sessions` with an `Idempotency-Key` header creates at most one session per scope and key: a retry answers 200 with the same session (and the same turn when it carried a `prompt`). `POST …/turns` takes the key as `request_id` in the body or the `Idempotency-Key` header, and a retry with the same key answers `"created":false` with the turn the first request made instead of queueing another. Keys are up to 64 letters, digits, `-`, `_`, `.` or `:`.

## Errors and pagination

Every error is a JSON body `{"error":"<kind>"}` with its status: 400 names the bad field (`scope`, `harness`, `model`, `prompt`, `thinking`, `limit`, `idempotency_key`, `body`), 401 `unauthorized` or `invalid_api_key`, 403 `admin_only`, 404 `not_found`, 409 `deleted`, `turn_ended` or `request_in_flight`, 503 `backend_unavailable` or `store`, 507 `response_bytes`.

Lists page with a cursor: each answer carries `next`, `null` once a page comes back short, which the next request passes as `before` (sessions, keys) or `after` (turns, events). `limit` is at most `events_page` (64).
