# pushover-queue

A small store-and-forward buffer for Pushover notifications. Clients send
notifications to it on the local network. It writes each one to disk and
replies right away. It then delivers them to `api.pushover.net` **in the order
they arrived**, retrying until the network comes back, including across
container restarts.

It was built for Uptime Kuma. When the internet link drops, Uptime Kuma fires
"DOWN" alerts, but its Pushover provider can't reach Pushover, so those alerts
are lost.

```
 Uptime Kuma ──webhook──▶ pushover-queue ──HTTPS──▶ api.pushover.net
  (LAN, always up)          │  /data/pending/00…01.json
                            │  /data/pending/00…02.json   (fsynced FIFO)
                            └─ retries head of queue with backoff
```

## Design

| Concern | Decision |
|---|---|
| Durability | Each message is one JSON file. It is written to `tmp/`, fsynced, renamed into `pending/`, and the directory is fsynced. Only then does the client get `200`. A crash before that point means the client got an error (or nothing) and can retry. |
| Ordering | File names are a zero-padded, increasing sequence number, assigned under a lock. One sender always delivers the oldest file first. It does not move on until that message is delivered or permanently rejected (head-of-line blocking is deliberate). On restart, numbering continues from the highest existing file. |
| Original time | A `timestamp` (the time the message was received) is added if the client didn't set one. Pushover then shows when the event actually happened, not when the network came back. |
| Retry policy | Network errors, timeouts, and 5xx are retried with exponential backoff from `RETRY_MIN` (5s, the minimum Pushover allows) up to `RETRY_MAX` (60s). Delivery resumes within about a minute of the network returning. |
| Rate limiting | See [Rate limiting](#rate-limiting). |
| What counts as delivered | Only an HTTP 200 whose JSON body has `"status":1`, [as Pushover defines it](https://pushover.net/api#friendly). Any other reply, including a captive portal or proxy answering `200` with an HTML page while the link is half-up, leaves the message queued for retry. Redirects are not followed. |
| Permanent failures | A 4xx, or a 200 whose body has `"status"` other than 1 (e.g. a bad user key), moves the message to `failed/`, with a `.reason.txt` next to it. Pushover says repeating such a request never works, and a failed message can't block the queue forever. A 4xx that is *not* a Pushover response (captive portal, proxy) is treated as transient. |
| Delivery guarantee | At-least-once. If the process dies after Pushover accepted a message but before the file was deleted, that message is sent again on restart. |
| Image | Static Go binary with no dependencies beyond the standard library, on `scratch`. The image is about 7 MB, runs as non-root uid 65532, and builds for `linux/amd64` and `linux/arm64`. |

## Rate limiting

This follows Pushover's [API guidance](https://pushover.net/api#friendly):

- **Bursts are paced.** At most one request starts every `SEND_INTERVAL` (default 1s). If 15 monitors go down at once, or an outage leaves a backlog, the messages go out about one per second, in order, instead of all at once. Messages are only ever sent from the head of the queue, so pacing never reorders anything.
- **One connection.** Requests are sent one after another over a single keep-alive connection. Pushover's limit is 2 concurrent connections.
- **At least 5s before a retry** after a 5xx or network error. `RETRY_MIN` can't be set lower when talking to the real API.
- **Repeated 4xx responses slow down.** Pushover temporarily blocks IPs that send many requests it rejects within a few minutes. Consecutive rejections, e.g. a backlog sent with a revoked token, are spaced out using the same 5s→60s backoff instead of being sent back-to-back.
- **Monthly quota (429).** Pushover counts this with the 4xx errors that shouldn't be retried, so the sender stops completely until the reset time in `X-Limit-App-Reset`, or 24h if that header is missing. The queue is held, not discarded. If you raise your quota sooner, restart the container and it retries immediately.

Pushover doesn't publish a per-second limit, so `SEND_INTERVAL=1s` is a conservative default. A backlog of 100 alerts drains in under 2 minutes. Lower it (e.g. `250ms`) to drain faster, or raise it to be gentler.

## Endpoints

### `POST /uptime-kuma` (Uptime Kuma Webhook)

Uptime Kuma's Pushover provider has `https://api.pushover.net` hard-coded, so
it can't be pointed at a proxy. Use Uptime Kuma's **Webhook** notification
type instead. This endpoint takes its default JSON payload
(`{heartbeat, monitor, msg}`) and builds the same message the built-in Pushover
provider would: the `Time (tz): …` line, `html=1`, the up-sound, and the
monitor link.

In Uptime Kuma, choose Notification type **Webhook**:

- **Post URL**: `http://pushover-queue:8080/uptime-kuma?token=APP_TOKEN&user=USER_KEY&priority=1&sound=siren&sound_up=magic`
- **Request Body**: `application/json` (the default preset)

Query parameters:

| Parameter | Meaning |
|---|---|
| `token`, `user` | Pushover app token and user key. If omitted, `PUSHOVER_TOKEN` / `PUSHOVER_USER` are used. |
| `sound_up` | Sound to use for UP events (same as the built-in provider's "Up sound"). |
| `base_url` | Your Uptime Kuma URL, e.g. `https://status.example.com`. Adds a "Link to Monitor". |
| anything else | Passed through to Pushover unchanged: `priority`, `sound`, `title`, `device`, `ttl`, `retry`, `expire`, … |

With `priority=2` (emergency), `retry=30` and `expire=3600` are filled in
unless you set them.

### `POST /1/messages.json` (Pushover API drop-in)

Same request and response format as the real Pushover API. JSON, form, and
multipart bodies are all accepted; multipart (attachments) is forwarded
byte-for-byte. Point any client that lets you change the Pushover URL at
`http://pushover-queue:8080/1/messages.json`. Requests missing
`token`/`user`/`message` are rejected immediately with `400`, so the queue
doesn't fill with messages that can never be delivered.

### `GET /status`, `GET /healthz`

`/status` returns `{"pending":N,"failed":N}`. `/healthz` is used by the
image's `HEALTHCHECK` (`/pushover-queue healthcheck`).

## Configuration

| Env var | Default | |
|---|---|---|
| `LISTEN_ADDR` | `:8080` | |
| `DATA_DIR` | `/data` | Mount a volume here. |
| `PUSHOVER_TOKEN`, `PUSHOVER_USER` | – | Defaults when a request doesn't include them. |
| `SEND_INTERVAL` | `1s` | Minimum time between the start of two requests (burst pacing). `0` disables it. |
| `RETRY_MIN` / `RETRY_MAX` | `5s` / `60s` | Backoff range. `RETRY_MIN` must be ≥ 5s for the real API. |
| `SEND_TIMEOUT` | `20s` | Per delivery attempt. |
| `MAX_AGE` | `0s` (off) | Move messages older than this to `failed/` instead of sending them. |
| `PUSHOVER_API_URL` | `https://api.pushover.net/1/messages.json` | |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. |
| `HTTP_PROXY`/`HTTPS_PROXY` | – | Honoured for outbound requests. |

## Running

```sh
docker compose up -d                       # see docker-compose.yml
# or build multi-arch and push:
docker buildx build --platform linux/amd64,linux/arm64 -t you/pushover-queue:latest --push .
```

The container runs as uid 65532. A named volume (as in `docker-compose.yml`)
gets the right ownership automatically. If you use a bind mount instead, run
`chown 65532:65532 ./data` first.

The service has no authentication. Anyone who can reach it can send
notifications using the default token/user. Keep it on a private Docker
network, or leave the port unpublished, as the compose file does.

### Inspecting and replaying

```sh
docker compose exec pushover-queue /pushover-queue healthcheck
curl http://localhost:8080/status
# Failed messages: /data/failed/<seq>.json and <seq>.reason.txt.
# To retry one after fixing the cause, move its .json back into /data/pending/
# (it keeps its original position by sequence number).
```

## Development

```sh
go test -race ./...
```
