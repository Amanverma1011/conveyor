/*
 *  Frames of the conveyor worker WebSocket, protocol version 1
 *  Created On 29 December 2026
 */

export const protocolVersion = 1

export const closeCodes = {
    drained: 1000,
    goingAway: 1001,
    invalid: 1008,
    heartbeatTimeout: 4000,
    replaced: 4001,
    handshakeTimeout: 4002,
    duplicateHandshake: 4003,
    slowConsumer: 4004,
    keyRevoked: 4005,
} as const

export type AckOutcome = 'ok' | 'retryable' | 'permanent'

export interface HelloFrame {
    type: 'hello'
    protocol: number
    session_id: string
    ping_interval_ms: number
    silence_timeout_ms: number
    credits: number
}

export interface JobFrame {
    type: 'job'
    job_id: string
    attempt: number
    max_attempts: number
    kind: string
    payload: unknown
    timeout_secs: number
}

export type ServerFrame =
    | HelloFrame
    | JobFrame
    | { type: 'cancel', job_id: string, attempt: number }
    | { type: 'pong', t: number }
    | { type: 'drain' }

export type ClientFrame =
    | { type: 'hello', protocol: number, worker_id: string, queue: string, kinds: string[], credits: number }
    | { type: 'ack', job_id: string, attempt: number, outcome: AckOutcome, message?: string, retry_after_secs?: number }
    | { type: 'ping', t: number }
    | { type: 'drain' }

const serverTypes = new Set(['hello', 'job', 'cancel', 'pong', 'drain'])
const minPingIntervalMs = 100
const maxPingIntervalMs = 60_000

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value == 'object' && value != null
}

function isString(value: unknown): value is string {
    return typeof value == 'string'
}

function isFiniteInteger(value: unknown): value is number {
    return typeof value == 'number' && Number.isFinite(value) && Number.isInteger(value)
}

export function parseServerFrame(text: string): ServerFrame {
    const value: unknown = JSON.parse(text)
    if (!isRecord(value) || !('type' in value) || !serverTypes.has(String(value.type))) {
        throw new Error('unknown frame from the server')
    }

    if (value.type == 'hello') {
        if (
            isFiniteInteger(value.protocol) &&
            isString(value.session_id) &&
            isFiniteInteger(value.ping_interval_ms) &&
            value.ping_interval_ms >= minPingIntervalMs &&
            value.ping_interval_ms <= maxPingIntervalMs &&
            isFiniteInteger(value.silence_timeout_ms) &&
            value.silence_timeout_ms > 0 &&
            isFiniteInteger(value.credits) &&
            value.credits >= 0
        ) {
            return value as HelloFrame
        }
        throw new Error('invalid hello frame from the server')
    }

    if (value.type == 'job') {
        if (
            isString(value.job_id) &&
            isFiniteInteger(value.attempt) &&
            value.attempt >= 1 &&
            isFiniteInteger(value.max_attempts) &&
            value.max_attempts >= 1 &&
            isString(value.kind) &&
            'payload' in value &&
            isFiniteInteger(value.timeout_secs) &&
            value.timeout_secs > 0
        ) {
            return value as JobFrame
        }
        throw new Error('invalid job frame from the server')
    }

    if (value.type == 'cancel') {
        if (isString(value.job_id) && isFiniteInteger(value.attempt) && value.attempt >= 1) {
            return value as ServerFrame
        }
        throw new Error('invalid cancel frame from the server')
    }

    if (value.type == 'pong') {
        if (isFiniteInteger(value.t) && value.t >= 0) {
            return value as ServerFrame
        }
        throw new Error('invalid pong frame from the server')
    }

    return { type: 'drain' }
}
