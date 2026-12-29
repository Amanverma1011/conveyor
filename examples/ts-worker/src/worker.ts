/*
 *  Sample conveyor worker over the WebSocket protocol, reconnecting with backoff
 *  Created On 25 December 2026
 */

import { type Handler, handlers, isPermanent } from './handlers.ts'
import { type AckOutcome, type JobFrame, closeCodes, parseServerFrame, protocolVersion } from './protocol.ts'

const conveyorUrl = 'ws://localhost:8080/v1/workers/connect'
const queue = 'default'
const credits = 8
const maxBackoffMs = 10_000

function requireEnv(name: string): string {
    const value = process.env[name]
    if (!value) {
        throw new Error(`${name} env is required`)
    }
    return value
}

const token = requireEnv('CONVEYOR_API_TOKEN')
const workerId = requireEnv('CONVEYOR_WORKER_ID')

// runs the handler under the job's timeout and returns the ack to send. `cancelled`
// aborts when the server gives the attempt up
async function runJob(job: JobFrame, cancelled: AbortSignal): Promise<{ outcome: AckOutcome, message?: string }> {
    const handler: Handler | undefined = handlers[job.kind]
    if (handler == undefined) {
        return { outcome: 'retryable', message: `no handler for ${job.kind} in the ts worker` }
    }
    const signal = AbortSignal.any([cancelled, AbortSignal.timeout(job.timeout_secs * 1000)])
    // a handler that ignores the signal must not hold its slot past the timeout
    const aborted = new Promise<never>((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true })
    })
    try {
        await Promise.race([handler(job.payload, signal), aborted])
        return { outcome: 'ok' }
    } catch (error) {
        // the catch turns a handler error into an ack; it does not swallow it
        const message = error instanceof Error ? error.message : String(error)
        if (isPermanent(error)) {
            return { outcome: 'permanent', message }
        }
        return { outcome: 'retryable', message }
    }
}

// one connection; resolves with the close code when it ends
function session(): Promise<number> {
    return new Promise((resolve) => {
        const running = new Map<string, AbortController>()
        let pinger: ReturnType<typeof setInterval> | undefined
        let roundTripMs = 0
        const socket = new WebSocket(conveyorUrl, { headers: { authorization: `Bearer ${token}` } })
        socket.addEventListener('open', () => {
            socket.send(JSON.stringify({ type: 'hello', protocol: protocolVersion, worker_id: workerId, queue, kinds: Object.keys(handlers), credits }))
        })
        socket.addEventListener('message', async (event) => {
            const frame = parseServerFrame(String(event.data))
            if (frame.type == 'pong') {
                roundTripMs = Date.now() - frame.t
            } else if (frame.type == 'job') {
                const key = `${frame.job_id}:${frame.attempt}`
                const controller = new AbortController()
                running.set(key, controller)
                const ack = await runJob(frame, controller.signal)
                running.delete(key)
                if (controller.signal.aborted) {
                    return
                }
                socket.send(JSON.stringify({ type: 'ack', job_id: frame.job_id, attempt: frame.attempt, ...ack }))
            } else if (frame.type == 'cancel') {
                running.get(`${frame.job_id}:${frame.attempt}`)?.abort()
            } else if (frame.type == 'hello') {
                console.log(`connected: session ${frame.session_id}, ${frame.credits} credits`)
                pinger = setInterval(() => socket.send(JSON.stringify({ type: 'ping', t: Date.now() })), frame.ping_interval_ms)
            } else {
                console.log(`server is draining (round trip ${roundTripMs} ms); finishing jobs in hand`)
            }
        })
        socket.addEventListener('close', (event) => {
            clearInterval(pinger)
            // the server has already failed these jobs; stop the work
            for (const controller of running.values()) {
                controller.abort()
            }
            resolve(event.code)
        })
    })
}

export async function main(): Promise<void> {
    let backoffMs = 250
    for (;;) {
        const startedAt = Date.now()
        const code = await session()
        console.log(`socket closed with ${code}`)
        if (code == closeCodes.replaced || code == closeCodes.invalid || code == closeCodes.keyRevoked) {
            // another process owns this worker id, or this worker is broken: stop
            return
        }
        if (Date.now() - startedAt > maxBackoffMs) {
            backoffMs = 250
        }
        await new Promise((resolve) => setTimeout(resolve, backoffMs))
        backoffMs = Math.min(backoffMs * 2, maxBackoffMs)
    }
}

await main()
