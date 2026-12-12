# nanocloud API

Every route is JSON over HTTP/1.1 on the serve port. This page covers authentication and API keys, backends and models, sessions and turns, streaming, OpenAI-compatible chat completions, hands, workspace files, subagents, webhooks, idempotency, usage, errors and pagination; the README covers scopes, automations and how sessions run.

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
| `claude` | `claude_api.json` | `{"ANTHROPIC_API_KEY"}` with an optional `ANTHROPIC_BASE_URL`; used instead of `claude.json` when present |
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
| POST | `/v1/sessions` | `{"scope","harness"?,"model"?,"thinking"?,"title"?,"instructions"?,"hand"?,"prompt"?}` | 201 session, with `"turn"` when `prompt` started one; 200 for a replayed `Idempotency-Key` |
| GET | `/v1/sessions?scope=S&limit=N&before=ID&deleted=1` | | `{"sessions":[session],"next"}`, newest first |
| GET | `/v1/sessions/{id}` | | session |
| POST | `/v1/sessions/{id}` | `{"title"}` | session; `null` clears the title |
| DELETE | `/v1/sessions/{id}` (or POST `…/delete`) | | `{"id","deleted":true,"deleted_ms","cancelled"}`; cancels its turns, refuses new ones |
| POST | `/v1/sessions/{id}/turns` (or `…/prompt`) | `{"prompt","request_id"?,"hand"?}` | 201 `{"id","session","turn","request_id","created"}`; queued behind earlier turns |
| GET | `/v1/sessions/{id}/turns?after=N&limit=N` | | `{"id","turns":[turn],"next"}` |
| GET | `/v1/sessions/{id}/turns/{turn}` | | turn |
| POST | `/v1/sessions/{id}/turns/{turn}/cancel` | | `{"id","turn","cancelling":true}`; 409 `turn_ended` once it ended |
| POST | `/v1/sessions/{id}/cancel` | | `{"id","cancelled":[turn]}`: every queued or running turn |
| GET | `/v1/sessions/{id}/events?after=N&wait_ms=W` | | `{"events":[{"seq","at_ms","turn","kind","data"}],"next"}`, at most `events_page` events after `N`, waiting up to `W` ms (at most `events_wait_ms_max`) for the first; or a stream (below) |
| GET | `/v1/sessions/{id}/usage` | | `{"id","harness","model","usage"}` |
| GET | `/v1/usage?scope=S&since=MS&until=MS` | | `{"models":[{"harness","model",…totals}],"total"}` over turns that ended in `[since, until)` |

`harness` defaults to the server's `harness=` setting (`claude` when unset) and `model` to that harness's entry in `models=HARNESS:MODEL,...` (for example `models=codex:gpt-6.2-astra`), else the backend's default model. `thinking` is a nanocode thinking level (`low`, `medium`, `high`, …); `instructions` are added to the agent's own system prompt.

A session is `{"id","scope","harness","model","title","thinking","hand","created_ms","epoch","node","turns","events","state","error"?,"deleted_ms","usage"}`, where `state` is `queued` or `running` while a turn waits or runs, `failed` when the latest turn failed, else `idle`. A turn is `{"session","turn","request_id","origin","state","prompt","created_ms","started_ms","ended_ms","final_message","error","usage"}`, with `state` one of `queued`, `running`, `cancelling`, `done`, `failed`, `cancelled`. `usage` is `{"input_tokens","cached_input_tokens","cache_write_input_tokens","output_tokens","reasoning_output_tokens","total_tokens","cost_nano_usd"}` as the backend reported it, and a session's or `/v1/usage`'s totals sum it over turns (`cost_nano_usd` is `null` when no turn was priced).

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

## Chat completions (OpenAI and AI SDK clients)

`POST /v1/chat/completions` takes an OpenAI chat completions request and runs it as a turn of a nanocode session, so OpenAI SDKs and the AI SDK's OpenAI-compatible provider work against nanocloud by pointing their base URL at `$NC/v1` and their API key at a nanocloud key. `GET /v1/models` is the matching model list.

| Field | Meaning |
|---|---|
| `model` | a model id from `/v1/models`, `HARNESS/MODEL` (`pi/claude-sonnet-4-5`), or a bare backend name for its default model; a bare model id goes to the first available backend that lists it |
| `messages` | `system`/`developer` messages become the session's instructions; the last message must be `user` and is the prompt; earlier turns are folded into it as a transcript |
| `stream` | `true` answers OpenAI `chat.completion.chunk` server-sent events ending in `data: [DONE]`, with `stream_options.include_usage` adding a final usage chunk |
| `reasoning_effort` | a nanocode thinking level |
| `session` | (nanocloud) continue an existing session: only the last user message is sent, since the session remembers the rest |
| `scope` | (nanocloud) the scope of the new session, or `?scope=`; default `default` |

The answer is a `chat.completion` whose `choices[0].message` carries the agent's final message (and `reasoning_content` when the backend streamed reasoning), `usage` in OpenAI's shape, and the nanocloud `session` and `turn` so a client can continue it or read its events. The agent runs its own tools on its hand, so a request with `tools` answers 400 `tools`, and `n` must be 1. `Idempotency-Key` works as on `POST /v1/sessions`. A turn that fails answers 502 `turn_failed` (in a stream, an `error` chunk); one still running after `stream_ms_max` answers 504 `timeout` with its session and turn.

```sh
curl -s $NC/v1/chat/completions -H "authorization: Bearer $KEY" \
  -d '{"model":"pi/claude-sonnet-4-5","messages":[{"role":"user","content":"Say hi"}]}'
# {"id":"chatcmpl-019…-1","object":"chat.completion","model":"pi/claude-sonnet-4-5","choices":[{"index":0,"message":{"role":"assistant","content":"Hi!"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,…},"session":"019…","turn":1}
curl -sN $NC/v1/chat/completions -H "authorization: Bearer $KEY" \
  -d '{"model":"pi/claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"Count to three"}]}'
# data: {"id":"chatcmpl-…","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}],…}
# data: {…"delta":{"content":"1, 2"}…}
# data: {…"delta":{},"finish_reason":"stop"}…}
# data: [DONE]
```

```ts
import { createOpenAICompatible } from "@ai-sdk/openai-compatible";
import { streamText } from "ai";
const nanocloud = createOpenAICompatible({ name: "nanocloud", baseURL: process.env.NC + "/v1", apiKey: process.env.KEY });
const result = streamText({ model: nanocloud("pi/claude-sonnet-4-5"), prompt: "Count to three" });
for await (const text of result.textStream) process.stdout.write(text);
```

## Hands

A session's tools run on a hand. The agent gets its harness's own tools (Claude: Claude Code's `Bash`, `Read`, `Write`, `Edit` and `TaskStop`, called directly or from Code Mode cells, with `Bash` covering file search; Codex: Code Mode cells calling the same tools), and nanocode's remote Code Mode carries each call to the hand and its answer back. There are two kinds:

- **hosted** (the default): the scope's own sandbox in the cluster (`hands=sandboxless` or a kata pod), whose `/work` persists across the scope's sessions and is the workspace the Files routes below read. It starts with the scope's first session on the replica holding the scope and stops when its last session there lets go.
- **native**: a machine of yours. One command on it dials out to nanocloud over a WebSocket (no inbound port), registers under the API key's owner, reconnects by itself after a drop, and serves the tools in the directory you pick:

```sh
NANOCLOUD_KEY=$KEY nanocloud connect $NC name=laptop dir=~/work
# nanocloud hand laptop serving /Users/me/work through http://…
# hand: connected
```

`connect` takes `key=` (or `NANOCLOUD_KEY`), `name=` (lowercase letters, digits, `.`, `_`, `-`; default the machine's name) and `dir=` (default the current directory). An `https://` URL is dialled as `wss://`; a plain `http://` URL on a private network (a tailnet) is dialled through a loopback relay the command runs, since the hand sends its key in the clear only to loopback.

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/v1/hands` | | `{"hands":[{"id","name","kind","os","directory","online","seen_ms","created_ms"}]}`: the caller's native hands (every one for an admin key), `online` while one is connected and seen within the last 30 s |

`POST /v1/sessions` with `"hand":"<id or name>"` runs the session on that native hand; without it the session runs on its scope's hosted hand. A native hand's session is driven by the replica holding that hand's partition, and a hand that dials another replica is relayed there, so the session and the hand's socket meet on one replica. Every call a hand gets is recorded in Postgres before it is sent: a call in flight when its hand drops is answered from the hand's own record if the same hand process reconnects within 15 s, and otherwise ends as a `tool.result` with `"status":"unknown"` and `"outcome_unknown":true` (the agent is told it may or may not have run and not to repeat it blindly), never sent again. A turn can move its session to another hand: `POST /v1/sessions/{id}/turns` with `"hand":"<id or name>"` (or `"hosted"` for the scope's hosted hand, a name no native hand may take) while no earlier turn is queued or running; otherwise it answers 409 `session_busy`. The move bumps the session's epoch, so its previous driver is fenced from every later write, and the replica holding the new hand's partition resumes the session from its log and tells the agent where its tools now run. A turn whose hand is offline waits 15 s for it and then fails its tool calls as not dispatched.

```sh
curl -s $NC/v1/hands -H "authorization: Bearer $KEY"
# {"hands":[{"id":"h3f2a…","name":"laptop","kind":"native","os":"macos","directory":"/Users/me/work","online":true,"seen_ms":…,"created_ms":…}]}
curl -sN -X POST $NC/v1/sessions -H "authorization: Bearer $KEY" -H 'accept: text/event-stream' \
  -d '{"scope":"demo","harness":"codex","hand":"laptop","prompt":"Create notes.md listing the files here"}'
```

## Files

Every session of a scope that runs on its hosted hand shares one workspace: the hosted hand's `/work` directory. These routes read and change it from outside, on the node holding the scope (another node forwards the request there). `path` is relative to the workspace, without `..` segments.

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/v1/scopes/{scope}/files?path=DIR` | | `{"scope","path","entries":[{"name","type","bytes"}]}`, `type` one of `file`, `dir`, `link`; `path` defaults to the workspace root |
| GET | `/v1/scopes/{scope}/files/content?path=FILE` | | `{"scope","path","bytes","content_base64","content"?}`; `content` when the file is UTF-8 |
| POST | `/v1/scopes/{scope}/files/content?path=FILE` | `{"content"}` or `{"content_base64"}` | `{"scope","path","bytes"}`; creates parent directories and replaces the file |
| DELETE | `/v1/scopes/{scope}/files?path=P` | | `{"scope","path","deleted":true}`; removes a file or a whole directory |

A missing path answers 404 `not_found`, a directory where a file is wanted 409 `not_a_file`, a file too large for one answer 507 `response_bytes`, and a write whose content does not fit one hand script (`value_bytes_max`) or a hand that cannot run it 503 `hand`.

```sh
curl -s -X POST "$NC/v1/scopes/demo/files/content?path=notes/todo.md" -H "authorization: Bearer $KEY" -d '{"content":"- ship it\n"}'
# {"scope":"demo","path":"notes/todo.md","bytes":10}
curl -s "$NC/v1/scopes/demo/files?path=notes" -H "authorization: Bearer $KEY"
# {"scope":"demo","path":"notes","entries":[{"name":"todo.md","type":"file","bytes":10}]}
curl -s "$NC/v1/scopes/demo/files/content?path=notes/todo.md" -H "authorization: Bearer $KEY"
# {"scope":"demo","path":"notes/todo.md","bytes":10,"content_base64":"LSBzaGlwIGl0Cg==","content":"- ship it\n"}
curl -s -X DELETE "$NC/v1/scopes/demo/files?path=notes" -H "authorization: Bearer $KEY"
```

## Subagents

A `claude` session's agent can start subagents inside its session with nanocode's own tools (`spawn_agent`, `send_agent_message`, `list_agents`, `wait_agent`, `interrupt_agent`, `close_agent`). Their state lives in the session's durable log beside the agent's own, so a session that went idle and reopens still lists them. Subagents report back to the agent: a result that arrives after a turn ended waits for the agent's next turn, and only queued turns start turns. A session stays open while any of its subagents runs, past `session_idle_ms`, and when a node stops driving a session (shutdown, or the scope moving away) it cancels the session's running subagents. Sessions on the other backends have no subagent tools yet: the durable log reads model responses in Claude's format, so a subagent a `claude` session starts on another backend fails at its first tool call with a durability error in its status.

These routes act on them from outside while the session is open (during a turn and until it goes idle), on the node holding the session (another node forwards the request there); a session that is not open answers 409 `session_idle`. `agent_id` is the number nanocode gives each subagent, `1` for the first.

| Method | Path | Body | Answer |
|---|---|---|---|
| GET | `/v1/sessions/{id}/subagents?after=AGENT&limit=N` | | `{"session","agents":[{"agent_id","role","task","parent_agent_id","status":{"state",…},"last_output"?,"model"?,…}],"next"}`, in `agent_id` order; `next` is the `after` of the next page |
| GET | `/v1/sessions/{id}/subagents/{agent_id}` | | one entry of that list |
| POST | `/v1/sessions/{id}/subagents/{agent_id}/messages` | `{"message","priority"?}` | the receipt `{"message_id","thread_id","from","to_agent_id","disposition"}`; `priority` `urgent` steers its running turn, `deferred` (the default) queues behind it |
| POST | `/v1/sessions/{id}/subagents/{agent_id}/interrupt` | | `{"agents":[…]}`: the subagent and its descendants, interrupted |
| POST | `/v1/sessions/{id}/subagents/{agent_id}/close` | | `{"agents":[…]}`: the subagent and its descendants, closed |
| POST | `/v1/sessions/{id}/subagents/{agent_id}/side_question` | `{"question"}` | `{"agent_id","answer"}`: an answer from its last completed turn that leaves its work alone |

`state` is one of `pending`, `running`, `completed` (with `output`), `interrupted`, `failed` (with `error`), `closing` or `closed`. nanocode refusing a request (an unknown `agent_id`, a closed subagent) answers 409 `{"error":"subagent","message"}`.

```sh
curl -s -X POST $NC/v1/sessions/$SID/turns -H "authorization: Bearer $KEY" \
  -d '{"prompt":"Spawn a subagent that benchmarks zlib, bz2 and lzma, then report."}'
curl -s $NC/v1/sessions/$SID/subagents -H "authorization: Bearer $KEY"
# {"session":"019…","agents":[{"agent_id":1,"role":"benchmarker","task":"…","parent_agent_id":null,"status":{"state":"running"},"can_message":true,"can_manage":true,…}],"next":null}
curl -s -X POST $NC/v1/sessions/$SID/subagents/1/messages -H "authorization: Bearer $KEY" \
  -d '{"message":"Stop after lzma","priority":"urgent"}'
curl -s -X POST $NC/v1/sessions/$SID/subagents/1/interrupt -H "authorization: Bearer $KEY"
```

## Webhooks

An automation's `hook` is an inbound webhook: `POST /v1/hooks/{hook}` needs no API key (the 32-character hook is the secret), appends its request body to the automation's prompt after a blank line and queues it as the next turn of the automation's session, answering `{"session","turn"}`, or 409 `paused` while the automation is paused. Point GitHub, Linear or any service that posts on events at it, and follow the turn with the session's event stream. The README's Automations section has the rest of the automation routes.

```sh
H=$(curl -s -X POST $NC/v1/automations -H "authorization: Bearer $KEY" \
  -d '{"scope":"demo","harness":"pi","prompt":"Triage this event."}' | jq -r .hook)
curl -s -X POST $NC/v1/hooks/$H -d '{"action":"opened","title":"Crash on start"}'
# {"session":"019…","turn":1}
```

## Idempotency

`POST /v1/sessions` with an `Idempotency-Key` header creates at most one session per scope and key: a retry answers 200 with the same session (and the same turn when it carried a `prompt`). `POST …/turns` takes the key as `request_id` in the body or the `Idempotency-Key` header, and a retry with the same key answers `"created":false` with the turn the first request made instead of queueing another. Keys are up to 64 letters, digits, `-`, `_`, `.` or `:`.

## Errors and pagination

Every error is a JSON body `{"error":"<kind>"}` with its status: 400 names the bad field (`scope`, `harness`, `model`, `prompt`, `thinking`, `limit`, `idempotency_key`, `body`, for chat completions `messages`, `tools`, `n`, `stream`, `reasoning_effort`, for files `path`, `content`, `content_base64`, for subagents `agent_id`, `message`, `priority`, `question`), 401 `unauthorized` or `invalid_api_key`, 403 `admin_only`, 404 `not_found`, 409 `deleted`, `turn_ended`, `request_in_flight`, `not_a_file`, `paused`, `session_idle`, `session_busy` or `subagent` (with `message`), 502 `turn_failed`, 503 `backend_unavailable`, `store`, `hand` or `not_owner`, 504 `timeout`, 507 `response_bytes`.

Lists page with a cursor: each answer carries `next`, `null` once a page comes back short, which the next request passes as `before` (sessions, keys) or `after` (turns, events). `limit` is at most `events_page` (64).
