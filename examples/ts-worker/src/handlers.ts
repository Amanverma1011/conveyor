/*
 *  Demo job handlers, the same kinds as the Rust demo worker
 *  Created On 25 December 2026
 */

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

export type Handler = (payload: unknown) => Promise<void>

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

async function sleep(ms: number): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, ms))
}

export const handlers: Record<string, Handler> = {
    'demo.noop': async function noop() {},
    'demo.sleep': async function sleepFor(payload) {
        await sleep(readNumber(payload, 'ms'))
    },
    'demo.fail': async function fail() {
        throw permanentError('demo.fail always fails')
    },
}
