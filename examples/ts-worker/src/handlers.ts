/*
 *  Demo job handlers, the same kinds as the Rust demo worker
 *  Created On 25 December 2026
 */

import { setTimeout } from 'node:timers/promises'

// a handler throws a permanent error when a retry cannot help; any other error
// counts as retryable
export interface PermanentError extends Error {
    permanent: true
}

export function permanentError(message: string): PermanentError {
    return Object.assign(new Error(message), { permanent: true as const })
}

export function isPermanent(error: unknown): error is PermanentError {
    return error instanceof Error && 'permanent' in error && error.permanent == true
}

// the signal aborts when the job times out or the server cancels it
export type Handler = (payload: unknown, signal: AbortSignal) => Promise<void>

function readNumber(payload: unknown, field: string): number {
    if (typeof payload != 'object' || payload == null || !(field in payload)) {
        throw permanentError(`payload.${field} is required`)
    }
    const value = (payload as Record<string, unknown>)[field]
    if (typeof value != 'number') {
        throw permanentError(`payload.${field} must be a number`)
    }
    return value
}

export const handlers: Record<string, Handler> = {
    'demo.noop': async function noop() {},
    'demo.sleep': async function sleepFor(payload, signal) {
        await setTimeout(readNumber(payload, 'ms'), undefined, { signal })
    },
    'demo.fail': async function fail() {
        throw permanentError('demo.fail always fails')
    },
}
