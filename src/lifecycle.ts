import { randomUUID } from 'node:crypto'

export class MemoriaError extends Error {
  readonly code: string

  constructor (code: string, cause?: unknown, detail?: string) {
    super(detail ? `${code}: ${detail}` : code, { cause })
    this.code = code
  }
}

export const kInitialize = Symbol('plt.memoria.initialize')
export const kClose = Symbol('plt.memoria.close')

class CleanupErrors extends AggregateError {}

// Invoke each cleanup independently: a synchronous throw must not prevent the
// other resources from starting shutdown, and an async failure must not end it early.
export async function closeAll (...steps: (() => unknown)[]): Promise<void> {
  const results = await Promise.allSettled(steps.map(step => Promise.resolve().then(step)))
  const failures: unknown[] = []
  for (const result of results) {
    if (result.status === 'fulfilled') {
      continue
    }
    const error = result.reason
    const cause = error instanceof MemoriaError && error.code === 'MEMORIA_CLOSE_FAILED' ? error.cause : error
    if (cause instanceof CleanupErrors) {
      failures.push(...cause.errors)
    } else {
      failures.push(cause)
    }
  }

  if (failures.length === 1) {
    throw failures[0]
  }
  if (failures.length > 1) {
    throw new CleanupErrors(failures, 'Multiple resource cleanup failures')
  }
}

export abstract class Lifecycle {
  readonly id: string

  #initialized: boolean
  #starting?: Promise<void>
  #closing?: Promise<void>
  #pending: Set<Promise<unknown>>

  constructor () {
    this.id = randomUUID()
    this.#initialized = false
    this.#pending = new Set()
  }

  get initialized () {
    return this.#initialized && !this.#closing
  }

  initialize (): Promise<void> {
    if (this.#closing) {
      return Promise.reject(new MemoriaError('MEMORIA_CLOSED'))
    }

    // Concurrent callers share the attempt. A failed attempt can be retried.
    this.#starting ??= Promise.resolve()
      .then(() => this[kInitialize]())
      .then(() => {
        this.#initialized = true
      })
      .catch(cause => {
        this.#starting = undefined
        throw cause instanceof MemoriaError ? cause : new MemoriaError('MEMORIA_INITIALIZATION_FAILED', cause)
      })

    return this.#starting
  }

  close (): Promise<void> {
    this.#closing ??= Promise.resolve().then(async () => {
      // Initialization may have acquired resources even if it failed.
      await this.#starting?.catch(() => {})
      await Promise.allSettled(this.#pending)

      try {
        await this[kClose]()
      } catch (cause) {
        throw new MemoriaError('MEMORIA_CLOSE_FAILED', cause)
      }
    })

    return this.#closing
  }

  protected check () {
    if (this.#closing) {
      throw new MemoriaError('MEMORIA_CLOSED')
    }
    if (!this.#initialized) {
      throw new MemoriaError('MEMORIA_NOT_INITIALIZED')
    }
  }

  protected async run<R> (fn: () => Promise<R>): Promise<R> {
    this.check()

    // Register the operation before it starts so close() can wait for it.
    const work = Promise.resolve().then(fn)
    this.#pending.add(work)

    try {
      return await work
    } finally {
      this.#pending.delete(work)
    }
  }

  abstract [kInitialize] (): Promise<void>

  abstract [kClose] (): Promise<void>
}
