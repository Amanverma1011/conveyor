/*
 *  Frame types of the conveyor worker WebSocket, protocol version 1
 *  Created On 25 December 2026
 */

export const protocolVersion = 1

// close codes sent by the server
export const closeCodes = {
    heartbeatTimeout: 4000,
    replaced: 4001,
    handshakeTimeout: 4002,
    duplicateHandshake: 4003,
    slowConsumer: 4004,
    keyRevoked: 4005,
    invalid: 1008,
    goingAway: 1001,
}

export type AckOutcome = 'ok' | 'retryable' | 'permanent'

export interface ServerHello {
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

export interface PongFrame {
    type: 'pong'
    t: number
}

export interface DrainFrame {
    type: 'drain'
}

// the server gave this attempt up: stop working on it, an ack would be ignored
export interface CancelFrame {
    type: 'cancel'
    job_id: string
    attempt: number
}

export type ServerFrame = ServerHello | JobFrame | CancelFrame | PongFrame | DrainFrame

export function parseServerFrame(text: string): ServerFrame {
    const value: unknown = JSON.parse(text)
    if (typeof value != 'object' || value == null || !('type' in value)) {
        throw new Error(`frame without a type: ${text}`)
    }
    const type = value.type
    if (type == 'hello' || type == 'job' || type == 'cancel' || type == 'pong' || type == 'drain') {
        return value as ServerFrame
    }
    throw new Error(`unknown frame type: ${String(type)}`)
}
