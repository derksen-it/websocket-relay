# Security boundary

Treat the relay as untrusted transport. A channel ID routes messages. Anyone
with the ID can join, consume capacity, read traffic and inject messages.
Intermediaries can see metadata and can drop, replay or alter traffic.
Use only non-sensitive test data until the clients implement the protections
below. No device control or end-to-end cryptography is implemented here.

## Client contract

* Enable remote access only by explicit choice. Keep the relay URL configurable
  and local control independent of the internet, app and relay.
* Generate an independent 256-bit channel ID and 256-bit pairing secret
  locally on the panel using a cryptographically secure generator. Reveal
  them only during local pairing. Protect them in secure device storage and
  the app's OS keystore. Never send the pairing secret to the relay.
* Validate the WSS certificate and hostname. Before any real command, establish
  a mutually authenticated end-to-end encrypted session using a reviewed
  protocol and audited libraries available on both platforms. Require fresh
  session keys after reconnect and replay protection. Validate commands on the
  panel and reject stale or repeated requests. Rotate or revoke pairings
  locally and discard active sessions.
* Exclude channel IDs, secrets, payloads and full URLs from errors, telemetry,
  logs and shell history on clients and intermediaries.

## Network boundary

Restrict the admin listener to monitoring and local operators. Both default
bind addresses listen on all interfaces. Only the TLS proxy should reach the
public listener. Reject external plaintext, disable path logging, forward
WebSocket upgrades, preserve raw paths and set idle timeouts above the ping
interval plus pong deadline. Limit connection attempts at the edge as well.
After upgrade the relay enforces message and byte limits.

Leave RELAY_TRUSTED_PROXIES empty for direct connections. The relay ignores
X-Forwarded-For from untrusted peers. For a proxy, allow only its actual
source CIDRs and require it to overwrite untrusted forwarding headers with
the observed address or append verified hops. The relay walks right to left
from the TCP peer until it reaches an untrusted address. Missing or malformed
required hops cause rejection. Broad trust ranges allow spoofing. Clients
behind CGNAT share one rate limit. Tune with observed reconnect traffic.
Browser Origin checks limit browser access only. Native clients can omit or
forge this header.

Report suspected vulnerabilities privately to the repository maintainers.
Use disposable identifiers and remove sensitive data from reproductions.
