/*
 *  One WebSocket connection of a worker, from hello to close
 *  Created On 29 December 2026
 */

import { type AckOutcome, type ClientFrame, type HelloFrame, type JobFrame, closeCodes, parseServerFrame, protocolVersion } from './protocol.ts'

const minPingMs = 10
const maxPingMs = 60_000

export interface JobContext {
    jobId: string
    kind: string
    // from 1
    attempt: number
    maxAttempts: number
    // the server cancels the attempt after this long
    timeoutSecs: number
    // aborts when the job is cancelled, times out, or the connection is lost
    signal: AbortSignal
}

// throw it when a retry cannot help: the job is dead
export class PermanentError extends Error {
    override name = 'PermanentError'
}

// throw it to retry, but not before `waitSecs` have passed
export class RetryLaterError extends Error {
    override name = 'RetryLaterError'
    readonly waitSecs: number

    constructor(message: string, waitSecs: number) {
        super(message)
        this.waitSecs = waitSecs
    }
}

export type Handlers = Map<string, {
    run: (payload: unknown, context: JobContext) => Promise<void>
    parse: ((payload: unknown) => unknown) | undefined
}>

export interface SessionOptions {
    url: string
    apiKey: string
    queue: string
    workerId: string
    credits: number
    drainGraceMs: number
    handlers: Handlers
    log: (message: string) => void
}

export type End =
    | { kind: 'drained' }
    // reconnect; `opened` is false if the connection was refused
    | { kind: 'lost', reason: string, opened: boolean }
    // do not reconnect
    | { kind: 'fatal', code: number, reason: string }

// longest wait for a connection and for the server's hello
const openTimeoutMs = 10_000
// the server closes a connection that sends a frame over 64 KiB
const maxMessageLength = 8 * 1024

// reconnecting cannot help if another process has this worker's id, the server rejects what
// this client sends, or the key is gone
const fatalCodes = new Set<number>([closeCodes.replaced, closeCodes.invalid, closeCodes.keyRevoked, closeCodes.duplicateHandshake])

interface Result {
    outcome: AckOutcome
    message?: string
    retry_after_secs?: number
}

export class Session {
    readonly #options: SessionOptions
    readonly #running = new Map<string, AbortController>()
    readonly #timers: ReturnType<typeof setTimeout>[] = []
    #socket: WebSocket | undefined
    #silence: ReturnType<typeof setTimeout> | undefined
    #silenceMs = openTimeoutMs
    #opened = false
    #draining = false
    #finish: (end: End) => void = () => {}

    constructor(options: SessionOptions) {
        this.#options = options
    }

    // resolves when the connection is over
    async run(stop: AbortSignal): Promise<End> {
        const drain = () => this.#drain()
        try {
            return await new Promise<End>((resolve) => {
                this.#finish = resolve
                this.#connect()
                stop.addEventListener('abort', drain)
            })
        } finally {
            stop.removeEventListener('abort', drain)
            this.#cleanUp()
        }
    }

    #connect(): void {
        // Node and Bun take headers here; the DOM type does not know about it
        const init = { headers: { authorization: `Bearer ${this.#options.apiKey}` } }
        const socket = new WebSocket(this.#options.url, init as unknown as string[])
        this.#socket = socket
        this.#watchSilence()
        socket.addEventListener('open', () => {
            this.#opened = true
            this.#send({
                type: 'hello',
                protocol: protocolVersion,
                worker_id: this.#options.workerId,
                queue: this.#options.queue,
                kinds: [...this.#options.handlers.keys()],
                credits: this.#options.credits,
            })
        })
        socket.addEventListener('message', (event) => this.#onFrame(String(event.data)))
        socket.addEventListener('close', (event) => this.#onClose(event.code, event.reason))
        // a close event with the details follows every error
        socket.addEventListener('error', () => {})
    }

    #onFrame(text: string): void {
        this.#watchSilence()
        let frame
        try {
            frame = parseServerFrame(text)
        } catch (error) {
            this.#lose(`bad frame: ${messageOf(error)}`)
            return
        }
        if (frame.type == 'hello') {
            this.#onHello(frame)
        } else if (frame.type == 'job') {
            void this.#work(frame)
        } else if (frame.type == 'cancel') {
            this.#running.get(key(frame))?.abort(new Error('cancelled by the server'))
        } else if (frame.type == 'drain') {
            this.#options.log('the server is stopping; finishing the jobs in hand')
        }
    }

    #onHello(frame: HelloFrame): void {
        this.#options.log(`connected to conveyor, session ${frame.session_id.replace(/\n|\r/g, '')}`)
        this.#silenceMs = frame.silence_timeout_ms
        // a wrong interval must neither flood the server nor stop the pings
        const askedMs = frame.ping_interval_ms
        const pingMs = askedMs < maxPingMs ? Math.max(askedMs, minPingMs) : maxPingMs
        const begun = Date.now()
        this.#timers.push(setInterval(() => this.#send({ type: 'ping', t: Date.now() - begun }), pingMs))
    }

    #onClose(code: number, reason: string): void {
        if (this.#draining) {
            this.#finish({ kind: 'drained' })
        } else if (fatalCodes.has(code)) {
            this.#finish({ kind: 'fatal', code, reason })
        } else {
            this.#finish({ kind: 'lost', reason: `closed with ${code} ${reason}`.trim(), opened: this.#opened })
        }
    }

    async #work(job: JobFrame): Promise<void> {
        const controller = new AbortController()
        this.#running.set(key(job), controller)
        const result = await this.#attempt(job, controller.signal)
        this.#running.delete(key(job))
        // the server gave the attempt up and expects no answer
        if (!controller.signal.aborted) {
            this.#send({ type: 'ack', job_id: job.job_id, attempt: job.attempt, ...result })
        }
    }

    // turns what the handler does into an ack
    async #attempt(job: JobFrame, signal: AbortSignal): Promise<Result> {
        const handler = this.#options.handlers.get(job.kind)
        if (handler == undefined) {
            // the server sends only kinds from hello; another worker may have this one
            return { outcome: 'retryable', message: `this worker has no handler for ${job.kind}` }
        }
        let payload = job.payload
        if (handler.parse != undefined) {
            try {
                payload = handler.parse(payload)
            } catch (error) {
                // it will not match on the next attempt either
                return { outcome: 'permanent', message: shorten(`payload does not match ${job.kind}: ${messageOf(error)}`) }
            }
        }
        const context: JobContext = {
            jobId: job.job_id,
            kind: job.kind,
            attempt: job.attempt,
            maxAttempts: job.max_attempts,
            timeoutSecs: job.timeout_secs,
            signal,
        }
        try {
            await handler.run(payload, context)
            return { outcome: 'ok' }
        } catch (error) {
            const message = shorten(messageOf(error))
            if (error instanceof PermanentError) {
                return { outcome: 'permanent', message }
            }
            if (error instanceof RetryLaterError) {
                return { outcome: 'retryable', message, retry_after_secs: Math.ceil(error.waitSecs) }
            }
            return { outcome: 'retryable', message }
        }
    }

    #drain(): void {
        if (this.#socket?.readyState != WebSocket.OPEN) {
            this.#finish({ kind: 'drained' })
            return
        }
        this.#options.log(`stopping; finishing ${this.#running.size} jobs`)
        this.#draining = true
        // the server closes the connection once every job is acknowledged
        this.#send({ type: 'drain' })
        this.#timers.push(setTimeout(() => this.#finish({ kind: 'drained' }), this.#options.drainGraceMs))
    }

    #send(frame: ClientFrame): void {
        if (this.#socket?.readyState == WebSocket.OPEN) {
            this.#socket.send(JSON.stringify(frame))
        }
    }

    #watchSilence(): void {
        clearTimeout(this.#silence)
        this.#silence = setTimeout(() => this.#lose('the server went silent'), this.#silenceMs)
    }

    #lose(reason: string): void {
        this.#finish(this.#draining ? { kind: 'drained' } : { kind: 'lost', reason, opened: this.#opened })
    }

    #cleanUp(): void {
        clearTimeout(this.#silence)
        for (const timer of this.#timers) {
            clearTimeout(timer)
        }
        // the server has already given these jobs to someone else, or will
        for (const controller of this.#running.values()) {
            controller.abort(new Error('the connection to conveyor is gone'))
        }
        this.#socket?.close()
    }
}

function key(attempt: { job_id: string, attempt: number }): string {
    return `${attempt.job_id}:${attempt.attempt}`
}

function messageOf(error: unknown): string {
    return error instanceof Error ? error.message : String(error)
}

function shorten(message: string): string {
    return message.slice(0, maxMessageLength)
}
