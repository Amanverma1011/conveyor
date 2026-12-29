/*
 *  Receiver of HTTP delivery jobs: checks that a request came from conveyor. It uses only
 *  Web Crypto, so it also runs in edge functions
 *  Created On 29 December 2026
 */

// the body of a delivery
export interface Delivery {
    // the same for every attempt: use it to recognise a repeat
    job_id: string
    kind: string
    attempt: number
    max_attempts: number
    payload: unknown
}

export class SignatureError extends Error {
    override name = 'SignatureError'
}

export interface VerifyOptions {
    // the secret of this endpoint in conveyor's endpoints file
    secret: string
    // how old a request may be. The default also allows for clocks that disagree
    toleranceSecs?: number
    // seconds since 1970, for tests
    now?: number
}

// returns the delivery, or throws a SignatureError if the request is not from conveyor or
// too old
export async function verifyDelivery(request: Request, options: VerifyOptions): Promise<Delivery> {
    const timestamp = request.headers.get('conveyor-timestamp') ?? ''
    const signature = request.headers.get('conveyor-signature') ?? ''
    const now = options.now ?? Date.now() / 1000
    const age = Math.abs(now - Number(timestamp))
    if (timestamp == '' || !(age <= (options.toleranceSecs ?? 300))) {
        throw new SignatureError('the timestamp is missing or too old')
    }
    const body = await request.text()
    const encoder = new TextEncoder()
    const algorithm = { name: 'HMAC', hash: 'SHA-256' }
    const key = await crypto.subtle.importKey('raw', encoder.encode(options.secret), algorithm, false, ['verify'])
    // verify() compares in constant time
    const valid = await crypto.subtle.verify('HMAC', key, bytes(signature), encoder.encode(`${timestamp}.${body}`))
    if (!valid) {
        throw new SignatureError('the signature does not match')
    }
    return JSON.parse(body) as Delivery
}

function bytes(signature: string): Uint8Array<ArrayBuffer> {
    const hex = /^v1=([0-9a-f]{64})$/.exec(signature)?.[1]
    if (hex == undefined) {
        throw new SignatureError('the signature is missing or malformed')
    }
    return Uint8Array.from(hex.match(/../g) ?? [], (pair) => parseInt(pair, 16))
}
