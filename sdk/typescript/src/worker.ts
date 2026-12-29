/*
 *  Worker: runs jobs over a WebSocket, on Node and Bun
 *  Created On 29 December 2026
 */

import { type Backoff, backoffMs, defaultBackoff, sleep } from './backoff.ts'
import { baseUrl } from './index.ts'
import { type Handlers, Session } from './session.ts'

export { PermanentError, RetryLaterError } from './session.ts'
export type { JobContext } from './session.ts'

export interface WorkerOptions {
    // base URL of the API, e.g. https://queue.example.com
    url: string
    // a `worker` key
    apiKey: string
    queue: string
    // unique per process, e.g. the pod name. A second connection with the same id replaces
    // the first, and the replaced worker stops
    workerId: string
    // most jobs at the same time, from 1 to 256
    concurrency?: number
    // how long run() waits for the jobs in hand when it is told to stop
    drainGraceMs?: number
    // waits between reconnects
    backoff?: Backoff
    // told about connections, lost ones included. Silent by default
    log?: (message: string) => void
}

export type Handler<P> = (payload: P, context: import('./session.ts').JobContext) => Promise<void>

// the worker cannot go on: `code` is the HTTP status that refused the key, or the close
// code of the connection
export class WorkerStoppedError extends Error {
    readonly code: number

    constructor(code: number, reason: string) {
        super(`the worker stopped (${code}): ${reason}`)
        this.name = 'WorkerStoppedError'
        this.code = code
    }
}

// a connection that lasted this long was a good one: the next failure starts the backoff
// from the beginning
const stableMs = 10_000

export class Worker {
    readonly #options: WorkerOptions
    readonly #handlers: Handlers = new Map()

    constructor(options: WorkerOptions) {
        this.#options = options
    }

    // registers the handler for `kind`. `parse` turns the JSON payload into what the handler
    // expects; if it throws, the job fails for good. Without it the payload is not checked.
    //
    // The context's signal aborts when the job is cancelled, times out, or the connection
    // is lost. Pass it on to whatever the handler waits for: JavaScript cannot stop a
    // function from outside
    on<P = unknown>(kind: string, handler: Handler<P>, parse?: (payload: unknown) => P): this {
        this.#handlers.set(kind, { run: handler as Handler<unknown>, parse })
        return this
    }

    // runs until `signal` aborts, then finishes the jobs in hand for up to drainGraceMs.
    // Reconnects after every lost connection; rejects only if going on is pointless, for
    // example because the key was revoked
    async run(signal: AbortSignal): Promise<void> {
        const { queue, workerId, apiKey } = this.#options
        const log = this.#options.log ?? (() => {})
        const url = `${baseUrl(this.#options.url)}/v1/workers/connect`
        if (this.#handlers.size == 0) {
            throw new TypeError('register at least one handler')
        }
        let failures = 0
        while (!signal.aborted) {
            const begun = Date.now()
            const session = new Session({
                url: url.replace(/^http/, 'ws'),
                apiKey,
                queue,
                workerId,
                credits: this.#options.concurrency ?? 16,
                drainGraceMs: this.#options.drainGraceMs ?? 25_000,
                handlers: this.#handlers,
                log,
            })
            const end = await session.run(signal)
            if (end.kind == 'drained' || signal.aborted) {
                return
            }
            if (end.kind == 'fatal') {
                throw new WorkerStoppedError(end.code, end.reason)
            }
            if (!end.opened) {
                await checkKey(url, apiKey)
            }
            if (Date.now() - begun >= stableMs) {
                failures = 0
            }
            failures += 1
            const waitMs = backoffMs(this.#options.backoff ?? defaultBackoff, failures)
            log(`connection to conveyor lost (${end.reason}); reconnecting in ${Math.round(waitMs)} ms`)
            await sleep(waitMs, signal)
        }
    }
}

// a WebSocket does not say why it could not open. A plain request does: with a good key it
// gets another answer than 401 and 403
async function checkKey(url: string, apiKey: string): Promise<void> {
    let status
    try {
        const response = await fetch(url, {
            headers: { authorization: `Bearer ${apiKey}` },
            signal: AbortSignal.timeout(10_000),
        })
        status = response.status
    } catch {
        // not reachable at all: the caller tries again later
        return
    }
    if (status == 401 || status == 403) {
        throw new WorkerStoppedError(status, 'the API refused the key')
    }
}
