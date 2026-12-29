# Edge function sample

A function on both ends of the queue, for platforms that run a `fetch` handler close to the
visitor. Such a function cannot hold a worker connection open, so conveyor calls it:

- `POST /signup` enqueues a `welcome.send` job with the [SDK](../../sdk/typescript).
- `POST /jobs` runs the jobs that conveyor [delivers over HTTPS](../../docs/USAGE.md#http-delivery).
  It checks the signature first.

## Run it locally

Four terminals, starting in the repository root.

```bash
# 1. the API
cargo run -p conveyor -- serve --migrate --api-token dev-token
```

```bash
# 2. the function, on port 8787
(cd sdk/typescript && npm install && npm run build)
cd examples/edge
npm install
printf 'CONVEYOR_API_KEY=dev-token\nDELIVERY_SECRET=local-secret-of-32-characters-or-more\n' > .dev.vars
npm run dev
```

```bash
# 3. a worker that delivers welcome.send to the function
cat > target/endpoints.json <<'JSON'
[{ "kind": "welcome.send", "url": "http://localhost:8787/jobs", "secret": "local-secret-of-32-characters-or-more" }]
JSON
cargo run -p conveyor -- work --metrics-bind 127.0.0.1:9091 --worker-id deliverer \
  --endpoints-file target/endpoints.json --dev-insecure-endpoints
```

```bash
# 4. a visitor
curl -X POST localhost:8787/signup -H 'content-type: application/json' -d '{"email":"ada@example.com"}'
```

The second terminal prints the welcome email. `--dev-insecure-endpoints` allows plain HTTP and
private addresses; leave it out for a deployed function.

For a deploy, put the public URL of your API in `wrangler.jsonc`, set `CONVEYOR_API_KEY` (a
`producer` key) and `DELIVERY_SECRET` with `npx wrangler@4 secret put`, and run
`npm run deploy`.
