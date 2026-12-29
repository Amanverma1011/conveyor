/*
 *  Enqueues one job, then several in one request
 *  Created On 29 December 2026
 */

import { Client } from 'conveyor-sdk'
import { requireEnv } from './env.ts'

const client = new Client({
    url: requireEnv('CONVEYOR_URL'),
    apiKey: requireEnv('CONVEYOR_API_KEY'),
})

// the key makes this safe to repeat: run the sample twice, and there is one job
const { job, duplicate } = await client.enqueue({
    queue: 'default',
    kind: 'email.send',
    payload: { to: 'ada@example.com', subject: 'Welcome' },
    idempotencyKey: 'welcome-ada-ts',
})
console.log(`job ${job.id} (duplicate: ${duplicate})`)

const reminders = await client.enqueueBatch(['grace@example.com', 'alan@example.com'].map((to) => ({
    queue: 'default',
    kind: 'email.send',
    payload: { to, subject: 'Reminder' },
    group: 'reminders',
})))
console.log(`${reminders.length} reminders`)
