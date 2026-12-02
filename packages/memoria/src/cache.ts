import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import { MemoryProvider } from './provider.ts'
import { createWorkerProvider } from './server.ts'
import { MemoriaError, Protocol } from './shared.ts'
import type {
  CacheAPI,
  CacheOptions,
  ChildrenIteratorOptions,
  ChildrenOptions,
  CloseListener,
  Entry,
  GetOptions,
  IteratorOptions,
  LifecycleStatus,
  ListItem,
  ListOptions,
  ProviderAPI,
  ProviderOperation,
  SetOptions,
  TagFilter,
  Unsubscribe,
  WorkerProviderOptions
} from './types.ts'

export class Cache<T = unknown> implements CacheAPI<T> {
  #id: string
  #provider: ProviderAPI<T>
  #closeProvider: boolean
  #status: LifecycleStatus
  #closePromise?: Promise<void>
  #closeError?: Error
  #events: EventEmitter
  #unsubscribeClose?: Unsubscribe
  #requests: Set<Promise<unknown>>

  constructor (options: CacheOptions<T> = {}) {
    if (options.provider) {
      for (const key of ['ttl', 'staleTtl', 'expirationResolution', 'maxEntries'] as const) {
        if (options[key] !== undefined) {
          throw new MemoriaError(`The option ${key} cannot be used with provider.`, 'MEMORIA_INVALID_OPTIONS')
        }
      }

      if (options.provider.status !== 'ready') {
        throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
      }
    }

    this.#id = randomUUID()
    this.#provider = options.provider ?? new MemoryProvider<T>(options)
    this.#closeProvider = options.provider === undefined || options.closeProvider === true
    this.#status = 'ready'
    this.#requests = new Set()
    this.#events = new EventEmitter({ captureRejections: true })
    this.#unsubscribeClose = this.#provider.onClose((error): Promise<void> => {
      this.#closeError ??= error
      return this.close()
    })
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.#closeResources().finally((): void => {
        this.#status = 'closed'
        try {
          this.#events.emit('close', this.#closeError)
        } finally {
          this.#events.removeAllListeners()
        }
      })
    }

    return this.#closePromise
  }

  get (key: string, options?: GetOptions): Promise<Entry<T> | undefined> {
    return this.#request<Entry<T> | undefined>({ type: Protocol.GET, key, options })
  }

  set (key: string, value: T, options?: SetOptions): Promise<void> {
    return this.#request<void>({ type: Protocol.SET, key, value, options })
  }

  delete (key: string): Promise<void> {
    return this.#request<void>({ type: Protocol.DELETE, key })
  }

  updateValidity (key: string, expiresAt: number | null): Promise<void> {
    return this.#request<void>({ type: Protocol.UPDATE_VALIDITY, key, expiresAt })
  }

  list<O extends ListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    return this.#request<ListItem<T, O>[]>({
      type: Protocol.LIST,
      options: { ...options, offset: 0, limit: Number.MAX_SAFE_INTEGER }
    })
  }

  listByTags<O extends ListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    return this.#request<ListItem<T, O>[]>({
      type: Protocol.LIST_BY_TAGS,
      tags,
      options: { ...options, offset: 0, limit: Number.MAX_SAFE_INTEGER }
    })
  }

  children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]> {
    return this.#request<ListItem<T, O>[]>({
      type: Protocol.CHILDREN,
      key,
      options: { ...options, offset: 0, limit: Number.MAX_SAFE_INTEGER }
    })
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#request({
          type: Protocol.LIST,
          options: { ...options, offset, limit }
        }),
      options
    )
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#request({
          type: Protocol.LIST_BY_TAGS,
          tags,
          options: { ...options, offset, limit }
        }),
      options
    )
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#request({
          type: Protocol.CHILDREN,
          key,
          options: { ...options, offset, limit }
        }),
      options
    )
  }

  onClose (listener: CloseListener): Unsubscribe {
    this.#assertReady()

    this.#events.on('close', listener)
    return (): void => {
      this.#events.off('close', listener)
    }
  }

  #assertReady (): void {
    if (this.#status !== 'ready') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }
  }

  async #closeResources (): Promise<void> {
    // Let accepted operations finish before releasing the close listener and owned resources.
    await Promise.allSettled(this.#requests)

    try {
      try {
        const unsubscribeClose = this.#unsubscribeClose
        this.#unsubscribeClose = undefined
        unsubscribeClose?.()
      } finally {
        if (this.#closeProvider) {
          await this.#provider.close()
        }
      }
    } catch (cause) {
      this.#closeError = new MemoriaError('The cache could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
      throw this.#closeError
    }
  }

  async #request<R> (operation: ProviderOperation<T>): Promise<R> {
    this.#assertReady()

    const request = this.#provider.dispatch(operation, this.id)
    this.#requests.add(request)

    try {
      return (await request) as R
    } finally {
      this.#requests.delete(request)
    }
  }

  // eslint-disable-next-line @stylistic/generator-star-spacing
  async *#iterate<O extends IteratorOptions> (
    page: (offset: number, limit: number) => Promise<ListItem<T, O>[]>,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    const batchSize = options?.batchSize ?? 10
    let offset = options?.offset ?? 0
    if (!Number.isSafeInteger(batchSize) || batchSize <= 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new MemoriaError(
        'The batchSize must be a positive safe integer, and the offset must be a non-negative safe integer.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Each page is a separate operation; abandoning an iterator leaves no cursor in the provider.
    while (true) {
      const items = await page(offset, batchSize)
      // eslint-disable-next-line @stylistic/yield-star-spacing
      yield* items
      if (items.length < batchSize) {
        return
      }
      offset += items.length
    }
  }
}

export function createCache<T = unknown> (options?: CacheOptions<T>): CacheAPI<T> {
  return new Cache<T>(options)
}

export async function createWorkerCache<T = unknown> (options: WorkerProviderOptions): Promise<CacheAPI<T>> {
  const provider = await createWorkerProvider<T>(options)

  try {
    return new Cache<T>({ provider, closeProvider: true })
  } catch (cause) {
    try {
      await provider.close()
    } catch (error) {
      throw Object.assign(
        new AggregateError(
          [cause, error],
          'The worker cache could not be created and its provider could not be closed.'
        ),
        { code: 'MEMORIA_INITIALIZATION_FAILED' }
      )
    }
    throw cause
  }
}
