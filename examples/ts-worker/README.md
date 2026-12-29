# TypeScript worker

A conveyor worker in TypeScript, speaking the WebSocket protocol in
[docs/USAGE.md](../../docs/USAGE.md#workers-in-other-languages-websocket). No
runtime dependencies: Node 24 runs `.ts` files directly and has a WebSocket
client built in.

```bash
cargo run -p conveyor -- serve --migrate --api-token dev-token   # in the repo root
CONVEYOR_API_TOKEN=dev-token CONVEYOR_WORKER_ID=ts-1 npm start
```

It connects to `ws://localhost:8080/v1/workers/connect` and runs `demo.noop`,
`demo.sleep` (`{"ms": 300}`) and `demo.fail`. Each handler runs under the job's
`timeout_secs`. The worker sends pings, acks every job as `ok`, `retryable`
or `permanent`, and reconnects with backoff. It stops if the server replaces
it (4001, same worker id elsewhere), rejects it (1008) or its key was revoked (4005).

Add a handler in [src/handlers.ts](src/handlers.ts). Throw `permanentError(...)`
when a retry cannot help; any other error is retried with backoff.

`npm install && npm run typecheck` checks the types.
