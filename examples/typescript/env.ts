/*
 *  Reads the settings of the samples
 *  Created On 29 December 2026
 */

export function requireEnv(name: string): string {
    const value = process.env[name]
    if (!value) {
        throw new Error(`${name} env is required`)
    }
    return value
}
