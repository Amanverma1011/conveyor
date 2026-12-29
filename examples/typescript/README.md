# TypeScript samples

A producer and a worker built on the [TypeScript SDK](../../sdk/typescript). They need
Node 22.18 or newer, which runs `.ts` files directly.

```bash
# in the repository root: start the API
cargo run -p conveyor -- serve --migrate --api-token dev-token

# build the SDK, then the samples
(cd sdk/typescript && npm install && npm run build)
cd examples/typescript
npm install
export CONVEYOR_URL=http://localhost:8080 CONVEYOR_API_KEY=dev-token
npm run producer
npm run worker      # Ctrl-C finishes the jobs in hand and stops
```

Outside a sample, give each program an [API key](../../docs/USAGE.md#api-keys) with the role
it needs instead of the root token.
