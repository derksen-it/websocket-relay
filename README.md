# WebSocket Relay

A single Go process forwards complete text and binary WebSocket messages to
other connected peers in the same channel. All state lives in RAM. The server
has no accounts, application protocol, broker, persistence or TLS endpoint.
Read [the client security contract](SECURITY.md) before using it with devices.

## Local quickstart

Use Go 1.26.12 or newer. If your distribution pins an older local Go, enable
automatic toolchain selection in this shell with `export GOTOOLCHAIN=auto`.

```sh
go build -o /tmp/websocket-relay .
/tmp/websocket-relay --version
RELAY_LISTEN=127.0.0.1:8080 RELAY_ADMIN_LISTEN=127.0.0.1:8081 /tmp/websocket-relay
```

In two other terminals run this same command with a disposable test channel.
Type a line in either terminal. Only the other terminal should receive it.

```sh
websocat "ws://127.0.0.1:8080/$(printf '%064d' 1)"
```

Check `curl -fsS http://127.0.0.1:8081/readyz` and
`curl -fsS http://127.0.0.1:8081/metrics`. Stop with Ctrl+C or SIGTERM.
To stamp a release, build with
`go build -ldflags "-X main.version=$VERSION -X main.commit=$(git rev-parse HEAD)" .`.
Otherwise the binary reports embedded Go build information when available.

## Wire contract

The intended public address is `wss://relay.heishapanel.net/<channel-id>`.
A trusted reverse proxy must terminate TLS and preserve the original request
target. The public listener accepts HTTP/1.1 WebSocket upgrades using GET on
exactly one slash and 64 lowercase hexadecimal digits. Clients generate a
fresh random 32-byte value per pairing. Encoded paths, extra segments, a
trailing slash and even an empty query are invalid (400 before upgrade).
Origins must be absent or match one configured value exactly (403).
Rate limits return 429 and exhausted capacity returns 503. Invalid upgrades
release any reservation. No listing or admin endpoints are exposed here.

The first successful upgrade activates a channel. The last departure removes
it. Each recipient gets the same message type and bytes, in sender order.
There is no echo, global ordering, delivery acknowledgment or history. Control
frames stay local. The relay continues forwarding messages while waiting for
a pong and closes the connection if the pong deadline expires. Text must be valid UTF-8. Compression is disabled.
Clients must read continuously to answer pings, implement request timeouts,
and reconnect with exponential backoff and jitter. A restart loses every
connection. Independent processes have separate channels, so run one instance.
On shutdown readiness fails, admission closes and clients receive a best-effort
1001 close before remaining sockets are interrupted at the deadline.

## Configuration

Environment variables override built-in defaults. Numeric limits must be
positive. Durations use Go syntax from 1ms through 24h. IP expiry is at least
1s. Each byte budget must accommodate one maximum message.

| Variable | Default | Meaning |
| --- | --- | --- |
| RELAY_LISTEN | :8080 | HTTP/WS bind address |
| RELAY_ADMIN_LISTEN | :8081 | Private HTTP bind address |
| RELAY_LOG_LEVEL | info | debug, info, warn or error |
| RELAY_MAX_CONNECTIONS | 1000 | Active and reserved upgrades |
| RELAY_MAX_CHANNELS | 1000 | Includes pending channel reservations |
| RELAY_MAX_CONNECTIONS_PER_CHANNEL | 5 | Includes pending upgrades |
| RELAY_MAX_MESSAGE_BYTES | 4096 | Whole reassembled input (4 KiB) |
| RELAY_QUEUE_MESSAGES | 8 | Waiting deliveries per recipient |
| RELAY_QUEUE_BYTES_PER_CLIENT | 262144 | Outstanding bytes per recipient |
| RELAY_QUEUE_BYTES_GLOBAL | 33554432 | Outstanding bytes across recipients |
| RELAY_MESSAGES_PER_SECOND | 20 | Inbound messages per connection |
| RELAY_BYTES_PER_SECOND | 16384 | Inbound payload bytes per connection (16 KiB/s) |
| RELAY_HANDSHAKES_PER_SECOND | 100 | Global public request attempts |
| RELAY_HANDSHAKES_PER_IP_PER_SECOND | 5 | Public attempts per source IP |
| RELAY_MAX_IPS | 10000 | New addresses rejected when full |
| RELAY_IP_TTL | 5m | Idle expiry checked during admission |
| RELAY_HANDSHAKE_TIMEOUT | 5s | HTTP read and write deadlines |
| RELAY_PING_INTERVAL | 30s | Server ping interval |
| RELAY_PONG_TIMEOUT | 10s | Ping completion deadline |
| RELAY_WRITE_TIMEOUT | 5s | Per message write deadline |
| RELAY_SHUTDOWN_TIMEOUT | 15s | Graceful shutdown budget |
| RELAY_ALLOWED_ORIGINS | empty | Comma-separated exact HTTP(S) origins without trailing slash |
| RELAY_TRUSTED_PROXIES | empty | Comma-separated canonical proxy CIDRs |

Each token bucket permits a one-second burst. Message or byte rate violations
close the sender (1008). Oversized messages trigger 1009. A full queue or
exhausted byte budget disconnects the affected recipient. Each delivery is
charged in full until its write finishes, including shared payloads. Queue
limits exclude read buffers, queue metadata, sockets and runtime overhead.
HTTP MaxHeaderBytes is 8 KiB plus Go's read-ahead allowance. The public
listener allows 64 extra TCP sockets for HTTP parsing and capacity responses.
The admin listener accepts up to 32 sockets and two concurrent scrapes.

## Diagnostics and verification

Keep the admin port private. GET /healthz returns 200, GET /readyz returns
200 or 503 while draining, and GET /metrics exports Prometheus process, Go
and relay metrics. Received counters count accepted messages once even with
no peers. Forwarded counters count successful local writes once per recipient.
Check relay_rejected_total for origin, upgrade and capacity failures and
relay_disconnects_total for backpressure, write failures and rate limits.
The protocol_or_read category includes abrupt disconnects. The relay uses
structured logs and omits request targets, client addresses and payloads.

```sh
go mod verify
go vet ./...
go test ./...
go test -race ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
```

Historical smoke measurement before the 16 KiB/s default on Linux amd64, Intel Core Ultra 5 125H, Go 1.26.12,
with 100 loopback clients in 50 pairs and both handshake rates raised to 150/s.
At a paced 20 messages/s per sender, 5,000 binary messages of 1,024 bytes
reached their recipients in 5.001 seconds. Relay peak RSS was 20,024 KiB.
This five-second run excludes TLS and proxies and does not establish capacity
under sustained load, larger fan-out or slow readers.

Original work is licensed under Apache-2.0. Include LICENSE, NOTICE and
THIRD_PARTY_NOTICES.txt with distributions.

## Container

Build locally with `docker build -t websocket-relay:local .`. For a local
test, run the image with a read-only filesystem and loopback port bindings.

```sh
docker run --rm --read-only --cap-drop=ALL \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:8081:8081 websocket-relay:local
```

GitHub Actions uses GitHub-hosted Ubuntu runners for verification and publication.
Pull requests and pushes to main run the checks. Pushing a version tag such
as `v1.0.0` runs the checks and publishes a Linux amd64/arm64 image
to `ghcr.io/derksen-it/websocket-relay` under that tag. Verify package
visibility and anonymous pull access before deploying to a public service.
Use a specific version or digest. Set a termination grace period longer than
the shutdown budget and replace the old instance before starting another.
