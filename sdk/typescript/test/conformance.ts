/*
 *  The TypeScript side of the SDK conformance test (crates/e2e/tests/conformance.rs), the
 *  same program as crates/e2e/src/bin/conformance-agent.rs
 *  Created On 29 December 2026
 */

import { ApiError, Client, type NewJob } from '../src/index.ts'
import { type JobContext, PermanentError, RetryLaterError, Worker, WorkerStoppedError } from '../src/worker.ts'

function env(name: string): string {
    const value = process.env[name]
    if (!value) {
        throw new Error(`set ${name}`)
    }
    return value
}

interface Spec {
    queue: string
    kind: string
    payload: unknown
    key?: string
    priority?: number
}

type Step = { op: 'enqueue', job: Spec } | { op: 'batch', jobs: Spec[] } | { op: 'get', id: string }

function newJob({ key, ...job }: Spec): NewJob {
    return key == undefined ? job : { ...job, idempotencyKey: key }
}

async function take(client: Client, step: Step): Promise<unknown> {
    if (step.op == 'enqueue') {
        const { job, duplicate } = await client.enqueue(newJob(step.job))
        return { id: job.id, duplicate }
    }
    if (step.op == 'batch') {
        return await client.enqueueBatch(step.jobs.map(newJob))
    }
    return await client.job(step.id)
}

async function produce(): Promise<void> {
    const client = new Client({ url: env('CONVEYOR_URL'), apiKey: env('CONVEYOR_API_KEY') })
    const results = []
    for (const step of JSON.parse(env('CONVEYOR_STEPS')) as Step[]) {
        try {
            results.push({ ok: await take(client, step) })
        } catch (error) {
            results.push({ error: error instanceof ApiError ? { status: error.status, code: error.code } : { other: String(error) } })
        }
    }
    console.log(JSON.stringify(results))
}

function typed(payload: unknown): { n: number } {
    if (typeof payload == 'object' && payload != null && 'n' in payload && typeof payload.n == 'number') {
        return { n: payload.n }
    }
    throw new Error('n must be a number')
}

function failFirst(error: () => Error): (payload: unknown, context: JobContext) => Promise<void> {
    return async function failOnce(_, { attempt }) {
        if (attempt == 1) {
            throw error()
        }
    }
}

async function work(): Promise<void> {
    const worker = new Worker({
        url: env('CONVEYOR_URL'),
        apiKey: env('CONVEYOR_API_KEY'),
        queue: env('CONVEYOR_QUEUE'),
        workerId: env('CONVEYOR_WORKER_ID'),
        concurrency: 4,
    })
        .on('c.ok', async () => {})
        .on('c.flaky', failFirst(() => new Error('first try')))
        .on('c.crash', failFirst(() => new TypeError('boom')))
        .on('c.later', failFirst(() => new RetryLaterError('busy', 2)))
        .on('c.permanent', async () => {
            throw new PermanentError('no such customer')
        })
        .on('c.typed', async ({ n }) => {
            if (n != 7) {
                throw new PermanentError('wrong number')
            }
        }, typed)
        .on<{ ms: number }>('c.slow', async ({ ms }, { jobId }) => {
            console.log(`started ${jobId}`)
            await new Promise((resolve) => setTimeout(resolve, ms))
        })
        .on('c.hang', async (_, { jobId, signal }) => {
            console.log(`started ${jobId}`)
            await new Promise((resolve) => signal.addEventListener('abort', resolve))
            console.log(`cancelled ${jobId}`)
        })
    const stop = new AbortController()
    process.stdin.on('end', () => stop.abort())
    process.stdin.resume()
    try {
        await worker.run(stop.signal)
        console.log('drained')
        process.exit(0)
    } catch (error) {
        if (!(error instanceof WorkerStoppedError)) {
            throw error
        }
        console.log(`fatal ${error.code}`)
        process.exit(3)
    }
}

await (process.argv[2] == 'produce' ? produce() : work())
