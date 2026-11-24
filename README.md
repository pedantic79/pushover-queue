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
| Credentials | `token` and `user` always come from the client. They are stored in the queued message exactly as sent, and forwarded unchanged through every relay to Pushover. The service has no default token or user, so a request without both is rejected with `400`. Messages to different apps and recipients can share one queue. |
| User-Agent | Outbound requests send `pushover-queue` followed by the User-Agent of the client that sent the message, e.g. `pushover-queue Uptime-Kuma/2.5.12`. The client's part is stored with the message, kept across relays, and limited to 256 printable ASCII characters. |
| Original time | A `timestamp` (the time the message was received) is added if the client didn't set one. Pushover then shows when the event actually happened, not when the network came back. |
| Retry policy | Network errors, timeouts, and 5xx are retried with exponential backoff from `RETRY_MIN` (5s, the minimum Pushover allows) up to `RETRY_MAX` (60s). Delivery resumes within about a minute of the network returning. |
| Rate limiting | See [Rate limiting](#rate-limiting). |
| What counts as delivered | Only an HTTP 200 whose JSON body has `"status":1`, [as Pushover defines it](https://pushover.net/api#friendly). Any other reply, including a captive portal or proxy answering `200` with an HTML page while the link is half-up, leaves the message queued for retry. Redirects are not followed. |
| Permanent failures | A 4xx, or a 200 whose body has `"status"` other than 1 (e.g. a bad user key), moves the message to `failed/`, with a `.reason.txt` next to it. Pushover says repeating such a request never works, and a failed message can't block the queue forever. A 4xx that is *not* a Pushover response (captive portal, proxy) is treated as transient. |
| Delivery guarantee | At-least-once. If the process dies after Pushover accepted a message but before the file was deleted, that message is sent again on restart. |
| Image | Static Go binary with no dependencies beyond the standard library, on `scratch`. The image is about 7 MB, runs as non-root uid 65532, and builds for `linux/amd64` and `linux/arm64`. |

## Rate limiting

This follows Pushover's [API guidance](https://pushover.net/api#friendly):

- **One connection, reused.** Pushover's limit is ["no more than 2 concurrent HTTP requests (TCP connections)"](https://pushover.net/api#friendly), and it asks for multiple requests to be sent "in sequence over the same TCP connection using HTTP keep-alive". The sender has only one request in flight at a time, the HTTP client is capped at one connection, and that connection is kept open between requests. If 15 monitors go down at once, or an outage leaves a backlog, the messages go out back-to-back, in order, over that connection.
- **Optional pacing.** `SEND_INTERVAL` (default `0`, off) sets a minimum time between the start of two requests, if you want bursts spread out. Messages are only ever sent from the head of the queue, so pacing never reorders anything.
- **At least 5s before a retry** after a 5xx or network error. `RETRY_MIN` can't be set lower when talking to the real API.
- **Repeated 4xx responses slow down.** Pushover temporarily blocks IPs that send many requests it rejects within a few minutes. Consecutive rejections, e.g. a backlog sent with a revoked token, are spaced out using the same 5s→60s backoff instead of being sent back-to-back.
- **Monthly quota (429).** Pushover counts this with the 4xx errors that shouldn't be retried, so the sender stops completely until the reset time in `X-Limit-App-Reset`, or 24h if that header is missing. The queue is held, not discarded. If you raise your quota sooner, restart the container and it retries immediately. A 429 that isn't from Pushover (a proxy, or anything in relay mode, since a parent pushover-queue never sends one), or that has a `Retry-After` header, is ordinary throttling: it's retried after `Retry-After`, or with the usual backoff. Any other retried reply with `Retry-After` (e.g. a 503) also waits that long. `Retry-After` is capped at 24h: a longer one is retried after 24h.

Pushover doesn't publish a per-second limit; its concern is the number of connections. With no pacing, a backlog drains as fast as Pushover answers, one request at a time.

## Relay mode

Pushover allows [at most 2 concurrent HTTP requests](https://pushover.net/api#friendly)
from a client. With several pushover-queue instances, each sending directly,
a flood of alerts can exceed that. In relay mode, an instance forwards its
queue to another pushover-queue instead of to Pushover. Instances can form a
tree, and only the root talks to `api.pushover.net`, over its single
connection:

```
 site A: Uptime Kuma ─▶ pushover-queue (UPSTREAM_URL=http://hub:8080) ─┐
 site B: Uptime Kuma ─▶ pushover-queue (UPSTREAM_URL=http://hub:8080) ─┤
                                                                        ▼
                              hub: pushover-queue (UPSTREAM_URL=http://root:8080)
                                                                        │
                                          root: pushover-queue ─HTTPS─▶ api.pushover.net
```

Every node is the same store-and-forward queue, so a network partition
anywhere in the tree only buffers messages below it. When the link comes
back, each node drains its backlog to its parent, oldest first.

- **Turn it on** with `UPSTREAM_URL=http://parent:8080`. Messages go to the
  parent's `POST /1/messages.json` as the same request this node would have
  sent to Pushover. The parent's reply is classified with the same rules as
  Pushover's: `200` with `"status":1` means stored, `4xx` with `"status":0`
  moves the message to this node's `failed/`, and anything else is retried.
- **One connection per link.** Each node holds one keep-alive connection to
  its parent, so however many messages a flood produces, only the root holds a
  connection to Pushover. The `RETRY_MIN` ≥ 5s rule only applies when sending
  to Pushover itself.
- **Credentials come from the client.** `token` and `user` are required at
  the first node, the same as without relay mode. They are part of the
  stored body, so every hop forwards them unchanged, and the root sends to
  Pushover with exactly what the client sent. No node needs any credentials
  of its own.
- **Message identity is kept across hops.** The relay sends
  `X-Pushover-Queue-Id`, `-Hops`, `-Received-At`, `-Source` and
  `-Client-User-Agent` headers. The parent keeps the original ID (logs can be
  matched across nodes), the original receive time (`MAX_AGE` and the logged
  delay are end to end), the source endpoint, and the original client's
  User-Agent.
- **Duplicates from retries are dropped.** If a parent stores a message but
  the reply is lost (e.g. the link drops mid-response), the relay sends it
  again. The parent remembers relayed IDs for 24h and acknowledges the repeat
  without queueing it twice. This memory is not persisted, so a parent restart
  inside that window can still let a duplicate through. Delivery is still
  at-least-once overall.
- **Loops are caught.** A node rejects a message with `400` if it has already
  passed through that node (it comes back with a different hop count than it
  was accepted with), so a misconfigured cycle (A → B → A) ends up in a
  `failed/` directory instead of being dropped as a duplicate or circulating
  forever. As a backstop, a message that has passed through more than 16
  relays is rejected the same way.
- **Ordering.** Each node delivers in the order it received messages, so
  messages from one site stay in order all the way up. Messages from
  different sites are interleaved by the order they reach the root, so a
  site's backlog arrives after newer alerts from sites that stayed connected.
  Pushover still shows each one at its original `timestamp`.

## Endpoints

### `POST /1/messages.json` (Pushover API drop-in)

Same request and response format as the real Pushover API. Point any client
that lets you change the Pushover URL at
`http://pushover-queue:8080/1/messages.json`. The three body types Pushover
accepts are all handled the same way:

| Content-Type | Typical client |
|---|---|
| `application/x-www-form-urlencoded` | `curl -d` / `--data-urlencode`, most HTTP libraries |
| `multipart/form-data` | `curl --form-string` / `-F` (needed for binary attachments) |
| `application/json` | Uptime Kuma (below) |

Requests missing `token`/`user`/`message` are rejected immediately with
`400`, so the queue doesn't fill with messages that can never be delivered.
If there is no `timestamp`, the time of receipt is added. Multipart bodies
otherwise keep their exact bytes, attachments included: the `timestamp` is
added as one extra part. Fields must be in the body; query parameters are
ignored, as in Pushover's API.

#### Uptime Kuma

Uptime Kuma's Pushover provider has `https://api.pushover.net` hard-coded, so
it can't be pointed at a proxy. Use its **Webhook** notification type with a
custom body that builds the Pushover request itself:

- **Post URL**: `http://127.0.0.1:8081/1/messages.json` with the compose file's
  loopback port and Uptime Kuma on `network_mode: host`, or
  `http://pushover-queue:8080/1/messages.json` on a shared Docker network
- **Request Body**: Custom Body
- **Additional Headers**: `{"Content-Type": "application/json"}`. Required:
  Uptime Kuma sends the Custom Body without a Content-Type of its own, so its
  HTTP client labels it `application/x-www-form-urlencoded`. Like Pushover,
  the queue parses the body by its Content-Type, so a JSON body labelled as a
  form is rejected with `400` (the error says to send
  `Content-Type: application/json`).
- **Custom Body**:

  ```liquid
  {
    "token": "APP_TOKEN",
    "user": "USER_KEY",
    "message": {{ msg | json }},
    "priority": 1,
    "sound": "{% if heartbeatJSON.status == 1 %}magic{% else %}siren{% endif %}"
  }
  ```

`{{ msg | json }}` outputs the message as a quoted, escaped JSON string; a
plain `"{{ msg }}"` breaks on alerts that contain quotes or newlines. The
`if` picks the sound for UP and DOWN events (the Test button sends no
heartbeat, so it gets the DOWN sound). To link to the monitor, add
`"url": "https://status.example.com/dashboard/{{ monitorJSON.id }}"`. Any
other Pushover parameter (`title`, `device`, `ttl`, `html`, …) can be added
the same way; with `"priority": 2` (emergency), also set `retry` and
`expire`. The time of the alert is kept by the `timestamp` added on receipt.

### `GET /status`, `GET /healthz`

`/status` returns `{"pending":N,"failed":N}`, or a `500` if the queue directories can't be read. `/healthz` is used by the
image's `HEALTHCHECK` (`/pushover-queue healthcheck`).

## Configuration

| Env var | Default | |
|---|---|---|
| `LISTEN_ADDR` | `:8080` | |
| `DATA_DIR` | `/data` | Mount a volume here. Only one instance can use it at a time; a second one refuses to start. |
| `SEND_INTERVAL` | `0s` (off) | Minimum time between the start of two requests (optional burst pacing). |
| `RETRY_MIN` / `RETRY_MAX` | `5s` / `60s` | Backoff range. `RETRY_MIN` must be ≥ 5s for the real API. |
| `SEND_TIMEOUT` | `20s` | Per delivery attempt. Must be positive. |
| `MAX_AGE` | `0s` (off) | Move messages older than this to `failed/` instead of sending them. |
| `PUSHOVER_API_URL` | `https://api.pushover.net/1/messages.json` | |
| `UPSTREAM_URL` | – | Relay mode: forward to this pushover-queue (e.g. `http://parent:8080`) instead of Pushover. See [Relay mode](#relay-mode). Can't be combined with `PUSHOVER_API_URL`. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. |
| `HTTP_PROXY`/`HTTPS_PROXY` | – | Honoured for outbound requests. |

## Running

```sh
docker compose up -d                       # see docker-compose.yml
# or pull the prebuilt multi-arch image (linux/amd64, linux/arm64):
docker pull ghcr.io/pedantic79/pushover-queue:latest
# or build multi-arch and push yourself:
docker buildx build --platform linux/amd64,linux/arm64 -t you/pushover-queue:latest --push .
```

GitHub Actions (`.github/workflows/docker.yml`) runs the tests and builds the
image for both architectures on every push and pull request. Pushes to `main`
publish `ghcr.io/pedantic79/pushover-queue:latest` and `:sha-<commit>`. Tags
like `v1.2.3` also publish `:1.2.3` and `:1.2`. Pull requests build the image
but don't push it.

The compose file publishes host port 8081 on `127.0.0.1` only. A client on the same
host, including a container using `network_mode: host` (a common way to run
Uptime Kuma), reaches it at `http://127.0.0.1:8081/1/messages.json`; the LAN
can't. If Uptime Kuma runs on a regular Docker network instead, attach both
services to a shared external network and use
`http://pushover-queue:8080/1/messages.json`.

The container runs as uid 65532. A named volume (as in `docker-compose.yml`)
gets the right ownership automatically. If you use a bind mount instead, run
`chown 65532:65532 ./data` first.

The service has no authentication. It holds no credentials of its own, so a
caller can only send with a token and user key it already has. A caller can
still fill the disk or delay other messages, though. Keep it on a private
Docker network, or publish the port on loopback only, as the compose file does.
Queued messages, including their `token` and `user`, are stored in plain
text under `/data`.

### Inspecting and replaying

```sh
docker compose exec pushover-queue /pushover-queue healthcheck
curl http://127.0.0.1:8081/status   # the compose file's published port
# Failed messages: /data/failed/<seq>.json and <seq>.reason.txt.
# To retry one after fixing the cause, move its .json back into /data/pending/
# (it keeps its original position by sequence number). An idle sender picks it
# up within RETRY_MAX.
```

## Development

```sh
go test -race ./...
```
