# conveyor-sdk

TypeScript client for the [conveyor](../../README.md) job queue. It has no dependencies. A
service needs only the URL of the API and an [API key](../../docs/USAGE.md#api-keys).

| Import | For | Runs on |
|---|---|---|
| `conveyor-sdk` | Enqueueing | Anything with `fetch`: Node, Bun, edge functions |
| `conveyor-sdk/worker` | Running jobs | Node 22.18 or newer, Bun |
| `conveyor-sdk/delivery` | Checking jobs that conveyor sends over HTTPS | Anything with Web Crypto |

The package is not on a registry yet. Build it from the repository and install the folder:

```bash
cd sdk/typescript && npm install && npm run build
cd /path/to/your/service && npm install /path/to/conveyor/sdk/typescript
```

## Enqueue

```ts
import { Client } from 'conveyor-sdk'

const client = new Client({ url: 'https://queue.example.com', apiKey })
const { job, duplicate } = await client.enqueue({
    queue: 'default',
    kind: 'email.send',
    payload: { to: 'ada@example.com' },
    idempotencyKey: 'welcome-ada',
})
```

- Failed requests are repeated with backoff: no answer, 408, 429 (after `Retry-After`) and 5xx.
- Every job is sent with an idempotency key, so a repeated request creates one job. Without a
  key of yours the client makes one up. It covers that one call; if your program may enqueue the
  same thing twice, set the key yourself.
- `enqueueBatch` sends up to 500 jobs, all or none.
- An error reply throws an `ApiError` with `status` and `code`; no answer after every try throws
  an `UnreachableError`.

## Run jobs

```ts
import { PermanentError, Worker } from 'conveyor-sdk/worker'

const worker = new Worker({ url: 'https://queue.example.com', apiKey, queue: 'default', workerId: 'pod-1' })
worker.on('email.send', async (email, { jobId, signal }) => {
    await sendEmail(email, { idempotencyKey: jobId, signal })
}, parseEmail)
await worker.run(stop.signal)
```

- `parseEmail` turns the JSON payload into what the handler expects. If it throws, the job fails
  for good. Leave it out to get the payload unchecked.
- An error is retried with the server's backoff. `RetryLaterError` waits at least as long as you
  say, and `PermanentError` makes the job dead.
- `signal` aborts when the job is cancelled, times out, or the connection is lost. Pass it on to
  whatever the handler waits for: JavaScript cannot stop a function from outside, so a handler
  that ignores it keeps running while the server already counts its slot as free.
- When `stop` aborts, the worker takes no more jobs and finishes the ones in hand for up to
  `drainGraceMs` (25 s).
- A lost connection is opened again with backoff. `run` rejects with a `WorkerStoppedError` only
  if going on is pointless: the key was refused or revoked, or another process uses the same
  `workerId`.

Delivery is at least once: a handler must tolerate running twice for the same `jobId`.

## Receive jobs over HTTPS

```ts
import { verifyDelivery } from 'conveyor-sdk/delivery'

const delivery = await verifyDelivery(request, { secret })
```

It throws a `SignatureError` if the request was not signed with this secret, or more than five
minutes ago. How deliveries work is in [docs/USAGE.md](../../docs/USAGE.md#http-delivery).

## Samples

[`examples/typescript`](../../examples/typescript) has a producer and a worker,
[`examples/edge`](../../examples/edge) a function that enqueues and receives.

## Development

```bash
npm install
npm run typecheck
npm test
```

The behaviour is tested together with the Rust client, against a real server:
`cargo test -p conveyor-e2e --test conformance`.
