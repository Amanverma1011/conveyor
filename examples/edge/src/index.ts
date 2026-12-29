/*
 *  An edge function on both ends of the queue: POST /signup enqueues a job, and POST /jobs
 *  runs the jobs that conveyor delivers
 *  Created On 29 December 2026
 */

import { Client } from 'conveyor-sdk'
import { type Delivery, SignatureError, verifyDelivery } from 'conveyor-sdk/delivery'

interface Env {
    CONVEYOR_URL: string
    // a `producer` key
    CONVEYOR_API_KEY: string
    // the secret of this endpoint in conveyor's endpoints file
    DELIVERY_SECRET: string
}

async function signup(request: Request, env: Env): Promise<Response> {
    const { email } = await request.json() as { email?: unknown }
    if (typeof email != 'string') {
        return Response.json({ error: 'email is required' }, { status: 400 })
    }
    const client = new Client({ url: env.CONVEYOR_URL, apiKey: env.CONVEYOR_API_KEY })
    const { job, duplicate } = await client.enqueue({
        queue: 'default',
        kind: 'welcome.send',
        payload: { to: email },
        // a visitor who clicks twice gets one email
        idempotencyKey: `welcome-${email}`,
    })
    return Response.json({ job: job.id, duplicate }, { status: 202 })
}

// 2xx ends the job, 429 and 5xx retry it, anything else makes it dead
async function runJob(request: Request, env: Env): Promise<Response> {
    let delivery: Delivery
    try {
        delivery = await verifyDelivery(request, { secret: env.DELIVERY_SECRET })
    } catch (error) {
        if (error instanceof SignatureError) {
            return new Response(error.message, { status: 401 })
        }
        throw error
    }
    // a job can be delivered twice: pass job_id on to the mail service as its idempotency key
    console.log(`welcome email for job ${delivery.job_id}, attempt ${delivery.attempt}`)
    return new Response(null, { status: 204 })
}

export default {
    async fetch(request: Request, env: Env): Promise<Response> {
        const route = `${request.method} ${new URL(request.url).pathname}`
        if (route == 'POST /signup') {
            return await signup(request, env)
        }
        if (route == 'POST /jobs') {
            return await runJob(request, env)
        }
        return new Response('not found', { status: 404 })
    },
}
