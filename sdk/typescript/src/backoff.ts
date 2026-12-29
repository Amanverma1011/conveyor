/*
 *  Exponential backoff with jitter, as in the Rust client
 *  Created On 29 December 2026
 */

export interface Backoff {
    baseMs: number
    maxMs: number
}

export const defaultBackoff: Backoff = { baseMs: 250, maxMs: 10_000 }

// the wait after failed try number `failures` (from 1), drawn from the upper half of the
// range so that clients that failed together do not come back together
export function backoffMs(backoff: Backoff, failures: number, unit: number = Math.random()): number {
    const ceiling = Math.min(backoff.maxMs, backoff.baseMs * 2 ** Math.min(failures - 1, 31))
    return ceiling / 2 + (ceiling / 2) * unit
}

export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
        if (signal?.aborted) {
            resolve()
            return
        }
        const done = () => {
            clearTimeout(timer)
            signal?.removeEventListener('abort', done)
            resolve()
        }
        const timer = setTimeout(done, ms)
        signal?.addEventListener('abort', done)
    })
}
