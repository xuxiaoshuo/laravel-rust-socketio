# Security Policy

## Supported versions

| Version | Supported |
| --- | --- |
| 0.1.x | Yes |
| < 0.1.0 | No |

## Reporting a vulnerability

Please **do not** open a public issue for security problems. Report them privately through GitHub's
private vulnerability reporting:

<https://github.com/xuxiaoshuo/laravel-rust-socketio/security/advisories/new>

Include, when possible:

- the affected crate version and enabled features (`redis-stream`, `msgpack`, `laravel`),
- a minimal reproduction or proof of concept,
- the impact you expect (for example memory exhaustion, panic, protocol smuggling, cross-tenant
  broadcast, or denial of service),
- any suggested fix or mitigation.

You can expect an initial acknowledgement within a few business days and a coordinated disclosure
timeline after the report is triaged. Fixes are released as patch versions on the latest 0.1.x line
and documented in [CHANGELOG.md](CHANGELOG.md).

## Scope

In scope:

- memory safety, panics or unbounded resource usage triggered by remote network input,
- decoder bugs in the Engine.IO v4 / Socket.IO v5 JSON or MessagePack parsers,
- WebSocket upgrade, long-polling payload, binary attachment or connection state recovery bugs,
- admission-control or middleware bypasses reachable from unauthenticated clients,
- Redis Streams adapter issues that cause cross-cluster delivery to the wrong namespace/room.

Out of scope:

- vulnerabilities in dependencies with no trigger through this crate (report them upstream),
- deployments that disable authentication on Redis or expose admin/diagnostic endpoints publicly,
- denial of service requiring an already-authenticated peer to allocate arbitrary server memory
  beyond the documented queue and payload limits (`max_payload`, `max_inbound_queue`,
  `max_inbound_bytes`, `max_outbound_queue`, `max_outbound_bytes`, `max_pending_acks`, decoder
  attachment caps).