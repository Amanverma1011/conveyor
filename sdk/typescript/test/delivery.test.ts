/*
 *  Checking signed deliveries
 *  Created On 29 December 2026
 */

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { SignatureError, verifyDelivery } from '../src/delivery.ts'

// the server's tests use the same file
const signedUrl = new URL('../../../crates/delivery/testdata/signature.json', import.meta.url)
const { signature }: { signature: string } = JSON.parse(readFileSync(signedUrl, 'utf8'))

function request(headers: Record<string, string>, body = '{"a":1}'): Request {
    return new Request('https://jobs.example.com/', { method: 'POST', headers, body })
}

const good = { 'conveyor-timestamp': '1700000000', 'conveyor-signature': signature }

test('a delivery signed by conveyor is accepted', async () => {
    const delivery = await verifyDelivery(request(good), { secret: 'secret', now: 1_700_000_100 })
    assert.deepEqual(delivery, { a: 1 })
})

test('anything else is refused', async () => {
    const cases: [string, Request, string, number][] = [
        ['changed body', request(good, '{"a":2}'), 'secret', 1_700_000_100],
        ['other secret', request(good), 'other', 1_700_000_100],
        ['replayed later', request(good), 'secret', 1_700_000_301],
        ['new timestamp', request({ ...good, 'conveyor-timestamp': '1700000200' }), 'secret', 1_700_000_200],
        ['no headers', request({}), 'secret', 1_700_000_100],
        ['no signature', request({ 'conveyor-timestamp': '1700000000' }), 'secret', 1_700_000_100],
        ['nonsense', request({ 'conveyor-timestamp': 'soon', 'conveyor-signature': 'v1=xyz' }), 'secret', 1_700_000_100],
    ]
    for (const [name, sent, secret, now] of cases) {
        await assert.rejects(verifyDelivery(sent, { secret, now }), SignatureError, name)
    }
})
