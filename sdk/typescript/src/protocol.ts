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

export function parseServerFrame(text: string): ServerFrame {
    const value: unknown = JSON.parse(text)
    if (typeof value == 'object' && value != null && 'type' in value && serverTypes.has(String(value.type))) {
        return value as ServerFrame
    }
    throw new Error('unknown frame from the server')
}
