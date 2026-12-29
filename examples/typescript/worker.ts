/*
 *  Runs the jobs that producer.ts enqueues, until Ctrl-C
 *  Created On 29 December 2026
 */

import { setTimeout } from 'node:timers/promises'
import { PermanentError, Worker } from 'conveyor-sdk/worker'
import { requireEnv } from './env.ts'

interface Email {
    to: string
    subject: string
}

function parseEmail(payload: unknown): Email {
    const { to, subject } = payload as Partial<Email>
    if (typeof to != 'string' || typeof subject != 'string') {
        throw new Error('to and subject are required')
    }
    return { to, subject }
}

const worker = new Worker({
    url: requireEnv('CONVEYOR_URL'),
    apiKey: requireEnv('CONVEYOR_API_KEY'),
    queue: 'default',
    workerId: `sample-${process.pid}`,
    concurrency: 8,
    log: console.log,
})

worker.on('email.send', async function sendEmail({ to, subject }, { attempt, signal }) {
    if (!to.includes('@')) {
        // trying again cannot help
        throw new PermanentError('not an email address')
    }
    // stands in for a call to a mail service. The signal stops it if the job is cancelled
    await setTimeout(100, undefined, { signal })
    console.log(`${subject} to ${to} (attempt ${attempt})`)
}, parseEmail)

const stop = new AbortController()
process.once('SIGINT', () => stop.abort())
process.once('SIGTERM', () => stop.abort())
await worker.run(stop.signal)
