/*
 *  Producer: enqueues jobs over HTTP. It needs nothing but fetch, so it also runs in edge
 *  functions
 *  Created On 29 December 2026
 */

import { type Backoff, backoffMs, defaultBackoff, sleep } from './backoff.ts'

export interface ClientOptions {
    // base URL of the API, e.g. https://queue.example.com
    url: string
    // a `producer` key
    apiKey: string
    // longest wait for one answer
    timeoutMs?: number
    // tries per request, the first included
    maxTries?: number
    backoff?: Backoff
}

export interface JobOptions {
    // enqueueing the same job again with the same key returns the first one. Without a key
    // the client makes one up, which covers its own retries only
    idempotencyKey?: string
    // the tenant, campaign or event the job belongs to
    group?: string
    // from -100 to 100, higher first
    priority?: number
    maxAttempts?: number
    // longest a single attempt may run
    timeoutSecs?: number
    // start no earlier than this. Set runAt or delaySecs, not both
    runAt?: Date
    delaySecs?: number
}

export interface NewJob extends JobOptions {
    queue: string
    // picks the handler
    kind: string
    // what the handler receives; anything JSON can hold
    payload: unknown
}

export type JobState = 'available' | 'running' | 'succeeded' | 'dead' | 'cancelled'

// a job as the API shows it
export interface JobView {
    id: string
    queue: string
    kind: string
    payload: unknown
    state: JobState
    priority: number
    attempt: number
    max_attempts: number
    run_at: string
    timeout_secs: number
    idempotency_key: string | null
    group_key: string | null
    locked_by: string | null
    lease_expires_at: string | null
    last_error: string | null
    created_at: string
    started_at: string | null
    finished_at: string | null
    cancel_requested_at: string | null
}

export interface Enqueued {
    job: JobView
    // true if the idempotency key had already created this job
    duplicate: boolean
}

export interface BatchItem {
    id: string
    duplicate: boolean
}

// the API answered with an error; `code` is stable, e.g. 'forbidden'
export class ApiError extends Error {
    readonly status: number
    readonly code: string

    constructor(status: number, code: string, message: string) {
        super(`the API answered ${status} ${code}: ${message}`)
        this.name = 'ApiError'
        this.status = status
        this.code = code
    }
}

// no answer, after every try; `cause` is the last failure
export class UnreachableError extends Error {
    constructor(cause: unknown) {
        super(`could not reach the API: ${cause instanceof Error ? cause.message : String(cause)}`, { cause })
        this.name = 'UnreachableError'
    }
}

export class Client {
    readonly #base: string
    readonly #apiKey: string
    readonly #timeoutMs: number
    readonly #maxTries: number
    readonly #backoff: Backoff

    constructor(options: ClientOptions) {
        this.#base = baseUrl(options.url)
        this.#apiKey = options.apiKey
        this.#timeoutMs = options.timeoutMs ?? 10_000
        this.#maxTries = options.maxTries ?? 5
        this.#backoff = options.backoff ?? defaultBackoff
        if (!Number.isInteger(this.#maxTries) || this.#maxTries < 1) {
            throw new TypeError('maxTries must be a whole number of at least 1')
        }
    }

    async enqueue(job: NewJob): Promise<Enqueued> {
        const response = await this.#send('POST', '/v1/jobs', body(job))
        return { job: await response.json() as JobView, duplicate: response.status == 200 }
    }

    // enqueues up to 500 jobs, all or none; the answer has one entry per job, in order
    async enqueueBatch(jobs: NewJob[]): Promise<BatchItem[]> {
        const response = await this.#send('POST', '/v1/jobs/batch', { jobs: jobs.map(body) })
        const reply = await response.json() as { jobs: BatchItem[] }
        return reply.jobs
    }

    async job(id: string): Promise<JobView> {
        const response = await this.#send('GET', `/v1/jobs/${encodeURIComponent(id)}`)
        return await response.json() as JobView
    }

    // sends a request until it succeeds, fails for good, or the tries are used up. Every
    // request this client sends can be repeated safely
    async #send(method: string, path: string, json?: unknown): Promise<Response> {
        const headers: Record<string, string> = { authorization: `Bearer ${this.#apiKey}` }
        const init: RequestInit = { method, headers, redirect: 'manual' }
        if (json !== undefined) {
            headers['content-type'] = 'application/json'
            init.body = JSON.stringify(json)
        }
        for (let failures = 1; ; failures += 1) {
            let waitMs = backoffMs(this.#backoff, failures)
            try {
                const response = await fetch(this.#base + path, { ...init, signal: AbortSignal.timeout(this.#timeoutMs) })
                if (response.ok) {
                    return response
                }
                if (failures >= this.#maxTries || !isTransient(response.status)) {
                    throw await apiError(response)
                }
                waitMs = Math.max(waitMs, retryAfterMs(response))
            } catch (error) {
                if (error instanceof ApiError) {
                    throw error
                }
                if (failures >= this.#maxTries) {
                    throw new UnreachableError(error)
                }
            }
            await sleep(waitMs)
        }
    }
}

export function baseUrl(text: string): string {
    const url = new URL(text)
    if (url.protocol != 'http:' && url.protocol != 'https:') {
        throw new TypeError(`the URL must be http or https, not ${url.protocol}`)
    }
    return url.origin + url.pathname.replace(/\/+$/, '')
}

function body(job: NewJob): Record<string, unknown> {
    // JSON.stringify leaves out what is undefined, and the server then uses its defaults
    return {
        queue: job.queue,
        kind: job.kind,
        payload: job.payload,
        // a retry after a lost answer must not enqueue the job twice
        idempotency_key: job.idempotencyKey ?? crypto.randomUUID(),
        group_key: job.group,
        priority: job.priority,
        max_attempts: job.maxAttempts,
        timeout_secs: job.timeoutSecs,
        run_at: job.runAt?.toISOString(),
        delay_secs: job.delaySecs,
    }
}

function isTransient(status: number): boolean {
    return status >= 500 || status == 429 || status == 408
}

function retryAfterMs(response: Response): number {
    const secs = Number(response.headers.get('retry-after'))
    return Number.isFinite(secs) && secs > 0 ? secs * 1000 : 0
}

async function apiError(response: Response): Promise<ApiError> {
    const text = await response.text()
    try {
        const { error } = JSON.parse(text) as { error: { code: string, message: string } }
        return new ApiError(response.status, error.code, error.message)
    } catch {
        // something between here and the API answered, e.g. a proxy
        return new ApiError(response.status, 'unknown', 'no conveyor error body')
    }
}
