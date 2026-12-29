/*
 *  Checks a running conveyor from the outside: the demo of what the project promises, and
 *  the test CI runs against a cluster. Needs the demo handlers of `conveyor work` on the
 *  queue `default`. See docs/DEPLOY.md
 *  Created On 29 December 2026
 */

import { execFileSync, spawn } from 'node:child_process'
import { setTimeout as sleep } from 'node:timers/promises'
import { Client, type JobView } from '../sdk/typescript/src/index.ts'
import { Worker } from '../sdk/typescript/src/worker.ts'

function requireEnv(name: string): string {
    const value = process.env[name]
    if (!value) {
        throw new Error(`${name} env is required`)
    }
    return value
}

const url = requireEnv('CONVEYOR_URL')
const apiKey = requireEnv('CONVEYOR_API_KEY')
// the namespace of a cluster to test; without it only the checks that need no kubectl run
const namespace = process.env['CONVEYOR_NAMESPACE']
const client = new Client({ url, apiKey, maxTries: 10 })
const run = Date.now()

function kubectl(...args: string[]): string {
    return execFileSync('kubectl', ['--namespace', namespace ?? '', ...args], { encoding: 'utf8' })
}

function check(condition: boolean, what: string): void {
    if (!condition) {
        throw new Error(`FAILED: ${what}`)
    }
    console.log(`ok: ${what}`)
}

// a request the SDK has no method for, as an admin
async function api(method: string, path: string, body?: unknown): Promise<unknown> {
    const response = await fetch(url + path, {
        method,
        headers: { authorization: `Bearer ${apiKey}`, 'content-type': 'application/json' },
        ...(body == undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(10_000),
    })
    if (!response.ok) {
        throw new Error(`${method} ${path} answered ${response.status}: ${await response.text()}`)
    }
    return response.status == 204 ? undefined : await response.json()
}

async function waitFor(id: string, done: (job: JobView) => boolean, limitMs: number): Promise<JobView> {
    const deadline = Date.now() + limitMs
    for (;;) {
        const job = await client.job(id)
        if (done(job)) {
            return job
        }
        if (Date.now() > deadline) {
            throw new Error(`job ${id} is still ${job.state} after ${limitMs} ms`)
        }
        await sleep(100)
    }
}

function ended(job: JobView): boolean {
    return job.state == 'succeeded' || job.state == 'dead' || job.state == 'cancelled'
}

async function runsAJob(): Promise<void> {
    const { job } = await client.enqueue({ queue: 'default', kind: 'demo.noop', payload: {} })
    const done = await waitFor(job.id, ended, 60_000)
    check(done.state == 'succeeded', 'a job is enqueued and run')
}

async function holdsARateLimit(): Promise<void> {
    const queue = `smoke-limit-${run}`
    await api('PUT', `/v1/queues/${queue}/kinds/limited/limits`, { rate_per_sec: 5, burst: 1 })
    const starts: number[] = []
    const stop = new AbortController()
    // two workers: the limit holds over both together
    const workers = ['a', 'b'].map((name) => {
        const worker = new Worker({ url, apiKey, queue, workerId: `${queue}-${name}` })
        worker.on('limited', async () => {
            starts.push(Date.now())
        })
        return worker.run(stop.signal)
    })
    const jobs = Array.from({ length: 16 }, () => ({ queue, kind: 'limited', payload: {} }))
    const items = await client.enqueueBatch(jobs)
    await Promise.all(items.map(({ id }) => waitFor(id, ended, 30_000)))
    stop.abort()
    await Promise.all(workers)
    const secs = (Math.max(...starts) - Math.min(...starts)) / 1000
    // 15 intervals of 200 ms, less a little for the network
    check(starts.length == 16 && secs >= 2.7, `a limit of 5 per second holds over two workers (16 jobs in ${secs.toFixed(1)} s)`)
}

async function login(): Promise<string> {
    const response = await fetch(`${url}/ui/login`, {
        method: 'POST',
        headers: { origin: new URL(url).origin },
        body: new URLSearchParams({ key: apiKey }),
        redirect: 'manual',
    })
    const cookie = response.headers.get('set-cookie')?.split(';')[0]
    if (cookie == undefined) {
        throw new Error(`the login answered ${response.status} without a cookie`)
    }
    return cookie
}

async function retriesFromTheDashboard(): Promise<void> {
    const { job } = await client.enqueue({ queue: 'default', kind: 'demo.fail', payload: {} })
    const dead = await waitFor(job.id, ended, 30_000)
    check(dead.state == 'dead', 'a job that cannot succeed ends dead')
    const response = await fetch(`${url}/ui/jobs/${job.id}/retry`, {
        method: 'POST',
        headers: { cookie: await login(), origin: new URL(url).origin },
        redirect: 'manual',
    })
    check(response.status == 303, 'the dashboard takes the retry')
    await waitFor(job.id, ended, 30_000)
    const { attempts } = await api('GET', `/v1/jobs/${job.id}/attempts`) as { attempts: unknown[] }
    check(attempts.length == 2, 'the dead job ran again')
}

async function survivesAKilledWorker(): Promise<void> {
    const { job } = await client.enqueue({ queue: 'default', kind: 'demo.sleep', payload: { ms: 6_000 } })
    const running = await waitFor(job.id, ({ state }) => state == 'running', 30_000)
    // locked_by is the pod's name and the process id
    const pod = String(running.locked_by).replace(/-\d+$/, '')
    kubectl('delete', 'pod', pod, '--grace-period=0', '--force')
    const killed = Date.now()
    const again = await waitFor(job.id, ({ attempt, state }) => attempt == 2 && state != 'available', 60_000)
    const secs = (Date.now() - killed) / 1000
    check(again.locked_by != running.locked_by, `a killed worker's job runs on another one after ${secs.toFixed(1)} s`)
    const done = await waitFor(job.id, ended, 60_000)
    check(done.state == 'succeeded', 'and succeeds there')
}

// replaces every API pod while a worker holds a WebSocket and jobs keep coming
async function losesNothingInARollout(): Promise<void> {
    const queue = `smoke-rollout-${run}`
    const runs = new Map<string, number>()
    let connections = 0
    const stop = new AbortController()
    const worker = new Worker({
        url,
        apiKey,
        queue,
        workerId: queue,
        log(message) {
            console.log(`   ${message}`)
            connections += message.startsWith('connected') ? 1 : 0
        },
    })
    worker.on('slow', async (_, { jobId }) => {
        runs.set(jobId, (runs.get(jobId) ?? 0) + 1)
        await sleep(1_500)
    })
    const working = worker.run(stop.signal)
    const rolloutRestart = spawn('kubectl', ['-n', namespace ?? '', 'rollout', 'restart', 'deploy/conveyor-api'], { stdio: 'inherit' })
    let rolling = true
    const rolled = new Promise<number | null>((resolve) => rolloutRestart.on('exit', (restartCode) => {
        if (restartCode != 0) {
            rolling = false
            resolve(restartCode)
            return
        }
        const rolloutStatus = spawn('kubectl', ['-n', namespace ?? '', 'rollout', 'status', 'deploy/conveyor-api', '--timeout=300s'], { stdio: 'inherit' })
        rolloutStatus.on('exit', (statusCode) => {
            rolling = false
            resolve(statusCode)
        })
    }))
    const ids: string[] = []
    // go on for a while after the new pods are ready: the old ones are still draining
    let last = 0
    while (rolling || Date.now() - last < 30_000) {
        if (rolling) {
            last = Date.now()
        }
        const { job } = await client.enqueue({ queue, kind: 'slow', payload: {} })
        ids.push(job.id)
        await sleep(200)
    }
    check(await rolled == 0, 'every API pod was replaced')
    const jobs = await Promise.all(ids.map((id) => waitFor(id, ended, 60_000)))
    stop.abort()
    await working
    check(connections > 1, `the worker was drained and reconnected (${connections} connections)`)
    check(jobs.every(({ state }) => state == 'succeeded'), `none of ${ids.length} jobs was lost or stuck`)
    const repeated = jobs.filter(({ attempt }) => attempt > 1).length
    check(repeated == 0 && [...runs.values()].every((n) => n == 1), 'and none ran twice')
}

await runsAJob()
await holdsARateLimit()
await retriesFromTheDashboard()
if (namespace != undefined) {
    await survivesAKilledWorker()
    await losesNothingInARollout()
}
console.log('all checks passed')
