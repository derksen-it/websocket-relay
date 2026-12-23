# WebSocket Relay

Read [README.md](README.md) for the wire contract and configuration and
[SECURITY.md](SECURITY.md) for the trust boundaries. If AGENTS.local.md
exists alongside this file, read it for the maintainer's ChatGPT project
Space and implementation specification. Contributors can work from the
repository alone.

## Relay changes

- Preserve message type, payload and per-sender order. Deliver only to
  other active clients in the same channel. Keep channel state in memory.
- Keep queues and connection reservations bounded. Avoid network I/O
  while holding the registry lock. Test cleanup on failure and shutdown.
- Keep admin endpoints separate. Never expose channel IDs, full request
  URLs, secrets or payloads in logs, errors or metric labels.
- Update the public documentation and tests when the contract changes.

## Verification

Format changed Go files with gofmt. Run the following from the repository root
after Go changes.

```sh
go build ./...
go vet ./...
go test ./...
go test -race ./...
```
