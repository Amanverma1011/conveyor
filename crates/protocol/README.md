# conveyor-protocol

The message types of [conveyor](../../README.md): the bodies of the producer's HTTP routes, the
frames and close codes of the worker WebSocket, and the input limits. The server and the
[Rust client](../client) both use them, so they cannot drift apart. No IO and no behaviour.

To write a client in another language, start from
[docs/USAGE.md](../../docs/USAGE.md#workers-in-other-languages-websocket).

The WebSocket protocol has its own version, `ws::PROTOCOL_VERSION`. The server refuses a
`hello` with another one.
