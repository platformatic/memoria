import {
  MemoriaError,
  NamespacedCache,
  createMemoryCache,
  isPublicTag,
  tagFor,
  type BaseListOptions,
  type Cache,
  type ChildrenIteratorOptions,
  type ChildrenOptions,
  type CloseListener,
  type DisconnectListener,
  type Entry,
  type GetOptions,
  type IteratorOptions,
  type LifecycleStatus,
  type ListItem,
  type NamespaceDefaults,
  type ReconnectListener,
  type SetOptions,
  type TagFilter,
  type TaggedListOptions,
  type TraversalContext,
  type Unsubscribe,
  type ValkeyCacheInfo
} from '@platformatic/memoria'
import {
  validateEntryNames,
  validateName,
  validateSchema,
  validateTagFilter,
  validateValue
} from '@platformatic/memoria/validators'
import type { Cluster, Command, Redis } from 'iovalkey'
import { forEach } from 'hwp'
import type { MessagePack } from 'msgpack5'
import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import {
  childrenKey,
  decodeEvent,
  encodeEvent,
  entryId,
  entryKey,
  entryPrefix,
  tagKey,
  type PeerEvent,
  type ValkeyEvent
} from './protocol.ts'
import type {
  Client,
  Deserializer,
  IndexListOptions,
  Indexes,
  Serializer,
  Subscription,
  ValkeyCacheOptions
} from './types.ts'

export type { ValkeyCacheInfo } from '@platformatic/memoria'
export type { Deserializer, Serializer, Tracking, ValkeyCacheOptions } from './types.ts'

const fields = ['id', 'parentIds', 'tags', 'createdAt', 'updatedAt', 'staleAt', 'expiresAt']
const registry = 'memoria:v2:caches'

function validateInterval (delay: number): void {
  if (!Number.isInteger(delay) || delay < 0 || delay > 2147483647) {
    throw new MemoriaError('The reconnect interval must be a valid delay in milliseconds.', 'MEMORIA_INVALID_OPTIONS')
  }
}

export class ValkeyCache<T = unknown> implements Cache<T> {
  #id: string
  #status: LifecycleStatus
  #connected: boolean
  #cache: Cache<Entry<T>>
  #closeCache: boolean
  #cacheWrites: Set<Promise<void>>
  #cacheInvalidations: Set<Promise<void>>
  #events: EventEmitter
  #closePromise?: Promise<void>
  #closeError?: Error
  #requests: Set<Promise<void>>
  #retryTimer?: NodeJS.Timeout
  #setup?: PromiseWithResolvers<never>
  #options: ValkeyCacheOptions<T>
  #prefix: string
  #serializer?: Serializer<T>
  #deserializer?: Deserializer<T>
  #metadataCodec?: MessagePack
  #pendingCacheUpdates: Map<string, number>
  #cacheUpdateSequence: number
  #client?: Client
  #connectPromise?: Promise<void>
  #subscriptions: Map<Redis, Subscription>
  #nativeTracking?: boolean
  #fieldCommand?: typeof Command

  constructor (options: ValkeyCacheOptions<T>) {
    validateSchema(options.schema)
    for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution', 'reconnectAttempts'] as const) {
      const value = options[key]
      if (key === 'reconnectAttempts' && value === Infinity) {
        continue
      }
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }
    if (typeof options.reconnectInterval !== 'function') {
      validateInterval(options.reconnectInterval ?? 1000)
    }
    validateName(options?.prefix, 'prefix')
    if (options.cache !== undefined && options.cache.status !== 'ready') {
      throw new MemoriaError('The internal cache is closed.', 'MEMORIA_CLOSED')
    }
    if (
      (options.serializer !== undefined || options.deserializer !== undefined) &&
      (typeof options.serializer !== 'function' || typeof options.deserializer !== 'function')
    ) {
      throw new MemoriaError('Provide both serializer and deserializer functions.', 'MEMORIA_INVALID_OPTIONS')
    }
    if (options.tracking !== undefined && !['auto', 'native', 'pubsub'].includes(options.tracking)) {
      throw new MemoriaError('The tracking option must be auto, native, or pubsub.', 'MEMORIA_INVALID_OPTIONS')
    }
    const { cluster, nodes, connection } = options
    if ((cluster && !nodes) || nodes?.length === 0 || connection?.keyPrefix || cluster?.redisOptions?.keyPrefix) {
      throw new MemoriaError('Use prefix for key names and supply nodes for cluster mode.', 'MEMORIA_INVALID_OPTIONS')
    }

    this.#options = { ...options }
    this.#id = randomUUID()
    this.#status = 'ready'
    this.#connected = false
    this.#cache =
      options.cache ??
      createMemoryCache<Entry<T>>({
        discoverable: false,
        maxEntries: options.maxEntries,
        expirationResolution: options.expirationResolution
      })
    this.#closeCache = options.cache === undefined || options.closeCache === true
    this.#cacheWrites = new Set()
    this.#cacheInvalidations = new Set()
    this.#events = new EventEmitter({ captureRejections: true })
    this.#requests = new Set()
    this.#prefix = `${options.prefix}:v2:`

    this.#serializer = options.serializer
    this.#deserializer = options.deserializer
    this.#pendingCacheUpdates = new Map()
    this.#cacheUpdateSequence = 0
    this.#subscriptions = new Map()
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  namespace<V = T> (name: string, defaults?: NamespaceDefaults): Cache<V> {
    return new NamespacedCache<V>(this, name, defaults, this.#options.namespace)
  }

  ref (id: string): string {
    validateName(id, 'id')
    return id
  }

  belongsTo (id: string): boolean {
    validateName(id, 'id')
    return true
  }

  async get (key: string, options?: GetOptions): Promise<Entry<T> | undefined> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      return await this.#get(key, options ?? {})
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async set (key: string, value: T, options?: SetOptions): Promise<void> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      await this.#set(key, value, options ?? {}, this.id)
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async delete (key: string): Promise<void> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      await this.#delete(key, this.#createTraversal(key, 'delete', this.id))
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async deleteByTags (tags: TagFilter, internalTag?: string): Promise<void> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      // Collect IDs before deletion changes the indexes. Matches can share descendants.
      const ids = await this.#listByTags(tags, { internalTag, offset: 0, batchSize: Number.MAX_SAFE_INTEGER }) as string[]
      if (ids.length) {
        await this.#deleteMany(ids, this.#createTraversal(ids[0], 'delete', this.id))
      }
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  listCaches (): Promise<ValkeyCacheInfo[]> {
    return this.#discover('list')
  }

  async pruneEmptyCaches (): Promise<string[]> {
    const removed = await this.#discover('prune')
    return removed.map(cache => cache.prefix)
  }

  async updateValidity (key: string, expiresAt: number | null): Promise<void> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      if (expiresAt !== null && !Number.isSafeInteger(expiresAt)) {
        throw new MemoriaError('The value of expiresAt must be null or a safe integer.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entry = await this.#read(key)
      if (expiresAt !== null && expiresAt < (entry?.expiresAt ?? Infinity)) {
        await this.#limitValidity(key, expiresAt, this.#createTraversal(key, 'limit', this.id))
      } else {
        await this.#extendValidity(key, expiresAt, this.id)
      }
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async getMetadata (key: string, options?: GetOptions): Promise<unknown> {
    this.#assertReady()
    const client = this.#assertConnected()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const [bytes, staleAt, expiresAt] = await client.hmgetBuffer(
        this.#entryKey(key),
        'metadata',
        'staleAt',
        'expiresAt'
      )
      this.#assertConnected(client)
      const now = Date.now()
      if (
        bytes?.length &&
        (expiresAt === null || Number(expiresAt) > now) &&
        (options?.allowStale || staleAt === null || Number(staleAt) > now)
      ) {
        return await this.#decodeMetadata(bytes)
      }
    } catch (cause) {
      throw this.#commandError(cause)
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async updateMetadata (id: string, metadata: unknown): Promise<void> {
    this.#assertReady()
    const client = this.#assertConnected()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const key = this.#entryKey(id)
      const bytes = metadata === undefined ? '' : await this.#encodeMetadata(metadata)
      this.#assertConnected(client)

      // FXX prevents a concurrent expiration from creating a metadata-only hash.
      const command = new this.#fieldCommand!('hsetex', [key, 'FXX', 'FIELDS', 1, 'metadata', bytes])
      command.getKeys = this.#commandKeys.bind(this, key)
      const changed = await client.sendCommand(command)
      this.#assertConnected(client)
      if (changed) {
        await this.#invalidateCache(id)
        await this.#publish({ type: 'updateMetadata', id, source: this.id })
      }
    } catch (cause) {
      throw this.#commandError(cause)
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entries = await this.#list({ ...options, offset, batchSize: limit })
      return entries as ListItem<T, O>[]
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async listByTags<O extends BaseListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entries = await this.#listByTags(tags, { ...options, offset, batchSize: limit })
      return entries as ListItem<T, O>[]
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  async children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entries = await this.#children(
        key,
        { ...options, offset, batchSize: limit },
        this.#createTraversal(key, 'children', this.id)
      )
      return entries as ListItem<T, O>[]
    } finally {
      this.#requests.delete(promise)
      resolve()
    }
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.list({ ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.listByTags(tags, { ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.children(key, { ...options, offset, limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  onDisconnect (listener: DisconnectListener): Unsubscribe {
    return this.#listen('disconnect', listener)
  }

  onReconnect (listener: ReconnectListener): Unsubscribe {
    return this.#listen('reconnect', listener)
  }

  onClose (listener: CloseListener): Unsubscribe {
    return this.#listen('close', listener)
  }

  [Symbol.asyncDispose] (): Promise<void> {
    return this.close()
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      clearTimeout(this.#retryTimer)
      this.#setup?.reject(new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED'))
      this.#status = 'closing'
      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The Valkey cache could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
          throw this.#closeError
        })
        .finally((): void => {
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

  connect (): Promise<void> {
    if (this.#status === 'reconnecting') {
      return Promise.reject(new MemoriaError('The Valkey cache is disconnected.', 'MEMORIA_DISCONNECTED'))
    }
    if (this.#status !== 'ready') {
      return Promise.reject(new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED'))
    }
    if (this.#connected) {
      return Promise.resolve()
    }

    return this.#startConnection()
  }

  async #discover (mode: 'list' | 'prune'): Promise<ValkeyCacheInfo[]> {
    this.#assertReady()
    const client = this.#assertConnected()
    const request = Promise.withResolvers<void>()
    this.#requests.add(request.promise)

    let caches: ValkeyCacheInfo[]
    try {
      caches = await this.#readRegistry(client, mode)
      this.#assertConnected(client)
    } catch (cause) {
      throw this.#commandError(cause)
    } finally {
      this.#requests.delete(request.promise)
      request.resolve()
    }
    return caches
  }

  async #readRegistry (client: Client, mode: 'list' | 'prune'): Promise<ValkeyCacheInfo[]> {
    const prefixes = await client.smembers(registry)
    const results = await Promise.allSettled(prefixes.map(async (prefix): Promise<ValkeyCacheInfo | undefined> => {
      const index = `${prefix}:v2:entries`
      const size = await client.hlen(index)
      if (mode === 'list') {
        return size > 0 ? { prefix, size } : undefined
      }

      if (size > 0 || !await client.srem(registry, prefix)) {
        return
      }
      // Restore the prefix if a writer registered it between HLEN and SREM.
      if (await client.hlen(index)) {
        await client.sadd(registry, prefix)
        return
      }
      return { prefix, size }
    }))

    // Keep the owning cache open until all registry commands have settled.
    const caches = results.map(result => {
      if (result.status === 'rejected') {
        throw result.reason
      }
      return result.value
    })
    return caches.filter(cache => cache !== undefined)
  }

  // Prettier removes the space after the generator star required by Standard.
  // prettier-ignore
  async * #iterate<O extends IteratorOptions> (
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

    // Track requests per page so abandoning an iterator does not hold the cache open.
    while (true) {
      const items = await page(offset, batchSize)
      yield * items
      if (items.length < batchSize) {
        return
      }
      offset += items.length
    }
  }

  #listen (event: string, listener: CloseListener | DisconnectListener | ReconnectListener): Unsubscribe {
    if (this.#status !== 'reconnecting') {
      this.#assertReady()
    }
    this.#events.on(event, listener)
    return (): void => {
      this.#events.off(event, listener)
    }
  }

  #startConnection (): Promise<void> {
    this.#connectPromise ??= this.#connect().catch((cause): never => {
      this.#connectPromise = undefined
      throw cause instanceof MemoriaError
        ? cause
        : new MemoriaError('The Valkey cache could not be initialized.', 'MEMORIA_STORAGE_ERROR', cause)
    })

    return this.#connectPromise
  }

  async #connect (): Promise<void> {
    if (this.#serializer === undefined) {
      // Load Watt's default codec only when the application has not supplied its own.
      const { default: msgpack5 } = await import('msgpack5')
      const codec = msgpack5({ mapExtension: 0x4d })
      this.#serializer = value => codec.encode(value)
      this.#deserializer = bytes => codec.decode(bytes) as T
    }

    if (this.#status === 'reconnecting') {
      await this.#invalidateCache(null)
    }
    await this.#createClient()
  }

  #onDisconnect (client: Client): void {
    if (client !== this.#client) {
      return
    }
    if (!this.#connected) {
      this.#setup?.reject(new MemoriaError('The Valkey connection ended before it was ready.', 'MEMORIA_STORAGE_ERROR'))
      return
    }
    this.#connected = false
    const error = new MemoriaError('The Valkey connection was lost.', 'MEMORIA_DISCONNECTED')
    if (this.#closePromise) {
      this.#closeError = error
      return
    }

    this.#status = 'reconnecting'
    this.#connectPromise = undefined

    // Let iovalkey finish removing nodes before disconnect resets the same pool.
    queueMicrotask(() => {
      try {
        this.#disconnect()
      } catch (cause) {
        process.emitWarning(cause)
      }
    })

    try {
      this.#events.emit('disconnect', error)
    } finally {
      this.#retry(1, error)
    }
  }

  #retry (attempt: number, error: Error): void {
    if (this.#closePromise) {
      return
    }
    const { reconnectAttempts = Infinity, reconnectInterval = 1000 } = this.#options
    if (attempt <= reconnectAttempts) {
      try {
        const delay = typeof reconnectInterval === 'function' ? reconnectInterval(attempt) : reconnectInterval
        validateInterval(delay)
        if (!this.#closePromise) {
          this.#retryTimer = setTimeout(() => this.#reconnect(attempt), delay).unref()
        }
        return
      } catch (cause) {
        error = new MemoriaError('The reconnect interval is invalid.', 'MEMORIA_INVALID_OPTIONS', cause)
      }
    }

    this.#closeError = error
    this.close().catch((cause): void => process.emitWarning(cause))
  }

  async #reconnect (attempt: number): Promise<void> {
    try {
      await this.#startConnection()
    } catch (cause) {
      this.#retry(attempt + 1, cause as Error)
      return
    }
    if (!this.#closePromise && this.#connected) {
      this.#status = 'ready'
      this.#events.emit('reconnect')
    }
  }

  async #read (id: string, withValue = false): Promise<Entry<T> | undefined> {
    const client = this.#assertConnected()
    validateName(id, 'id')

    try {
      // Bypass internal copies while writes or invalidations can change their contents.
      const cacheSequence = this.#cacheUpdateSequence
      const cached =
        this.#cacheWrites.size === 0 && this.#cacheInvalidations.size === 0
          ? await this.#cache.get(`${this.#id}:${id}`, { allowStale: true })
          : undefined
      const entry =
        cacheSequence === this.#cacheUpdateSequence &&
        this.#cacheWrites.size === 0 &&
        this.#cacheInvalidations.size === 0
          ? cached?.value
          : undefined
      if (entry && !this.#isExpired(entry, Date.now())) {
        if (withValue && this.#options.schema) {
          const value = await validateValue(this.#options.schema, entry.value)
          this.#assertConnected(client)
          return { ...entry, value }
        }
        return entry
      }
      if (entry) {
        await this.#invalidateCache(id)
      }
      this.#assertConnected(client)
      if (!withValue) {
        return await this.#readEntry(id)
      }

      // An invalidation can arrive before a read finishes and must prevent a stale fill.
      const sequence = ++this.#cacheUpdateSequence
      this.#pendingCacheUpdates.set(id, sequence)

      try {
        const entry = await this.#readEntry(id, true)
        if (entry && this.#pendingCacheUpdates.get(id) === sequence) {
          await this.#remember(entry, sequence)
          this.#assertConnected(client)
        }
        return entry
      } finally {
        if (this.#pendingCacheUpdates.get(id) === sequence) {
          this.#pendingCacheUpdates.delete(id)
        }
      }
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #get (id: string, options: GetOptions): Promise<Entry<T> | undefined> {
    const entry = await this.#read(id, true)
    if (
      !entry ||
      this.#isExpired(entry, Date.now()) ||
      (!options.allowStale && entry.staleAt !== null && entry.staleAt <= Date.now())
    ) {
      return undefined
    }
    return { ...entry, tags: entry.tags.filter(isPublicTag), parentIds: [...entry.parentIds] }
  }

  // Custom value codecs can be specific to T. Metadata always uses MessagePack.
  async #getMetadataCodec (): Promise<MessagePack> {
    if (!this.#metadataCodec) {
      const { default: msgpack5 } = await import('msgpack5')
      this.#metadataCodec = msgpack5({ mapExtension: 0x4d })
    }
    return this.#metadataCodec
  }

  async #encodeMetadata (metadata: unknown): Promise<Buffer> {
    try {
      const codec = await this.#getMetadataCodec()
      return codec.encode(metadata)
    } catch (cause) {
      throw new MemoriaError('The metadata could not be serialized.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  async #decodeMetadata (bytes: Buffer): Promise<unknown> {
    try {
      const codec = await this.#getMetadataCodec()
      return codec.decode(bytes)
    } catch (cause) {
      throw new MemoriaError('The metadata could not be deserialized.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  async #set (id: string, value: T, options: SetOptions, source: string): Promise<void> {
    validateEntryNames(id, options)
    const internalTag = tagFor(id, options, this.#options.namespace?.mapper)
    const tags = [...new Set(options.tags)]
    if (internalTag) {
      tags.push(internalTag)
    }

    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const staleTtl = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, staleTtl].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError(
        'The ttl and staleTtl options must be non-negative safe integers.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Reject invalid values before replacement can invalidate descendants or change storage.
    if (this.#options.schema) {
      const client = this.#assertConnected()
      value = await validateValue(this.#options.schema, value)
      this.#assertConnected(client)
    }

    // Serialize before invalidating descendants and keep a snapshot for the local copy.
    const metadata = options.metadata === undefined ? undefined : await this.#encodeMetadata(options.metadata)
    const snapshot = metadata ? { metadata: await this.#decodeMetadata(metadata) } : {}

    // Replacement invalidates descendants, including those absent from the internal cache.
    const previous = await this.#read(id)
    if (previous) {
      await this.#delete(id, this.#createTraversal(id, 'replace', source))
    }
    const now = Date.now()
    const parentIds = [...new Set(options.parentIds)].filter(parent => parent !== id)
    const expiresAt = await this.#bound(parentIds, ttl ? now + ttl + staleTtl : null)
    await this.#write(
      {
        id,
        value,
        parentIds,
        tags,
        ...snapshot,
        createdAt: previous?.createdAt ?? now,
        updatedAt: now,
        staleAt: ttl ? now + ttl : null,
        expiresAt
      },
      metadata
    )
    await this.#publish({ type: previous ? 'update' : 'create', id, source })

    // A formerly virtual parent can impose a new bound on existing children.
    if (!previous && expiresAt !== null) {
      const context = this.#createTraversal(id, 'limit', source)
      context.visited.add(id)
      for (const child of await this.#directChildren(id)) {
        await this.#limitValidity(child, expiresAt, context)
      }
    }

    // Register after the index is visible and peer invalidations have been sent.
    const client = this.#assertConnected()
    try {
      await client.sadd(registry, this.#options.prefix)
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #delete (id: string, context: TraversalContext): Promise<void> {
    await this.#deleteMany([id], context)
  }

  async #deleteMany (ids: string[], context: TraversalContext): Promise<void> {
    const levels: string[][] = []
    let candidates = ids

    // Finish discovering the graph before concurrent deletions remove its indexes.
    while (candidates.length) {
      const level: string[] = []
      for (const id of candidates) {
        validateName(id, 'id')
        if (!context.visited.has(id)) {
          context.visited.add(id)
          level.push(id)
        }
      }
      if (!level.length) {
        break
      }
      levels.push(level)
      const children: string[] = []
      await this.#concurrently(level, async (id): Promise<void> => {
        const descendants = await this.#directChildren(id)
        for (const child of descendants) {
          children.push(child)
        }
      })
      candidates = children
    }

    // Process deeper levels first with one concurrency budget, including cascades.
    for (const level of levels.reverse()) {
      await this.#concurrently(level, async (id): Promise<void> => {
        const entry = await this.#read(id)
        if (!entry) {
          return
        }
        await this.#forget(entry)
        if (context.reason !== 'replace' || context.target !== id) {
          /* c8 ignore next - else */
          await this.#publish({ type: 'delete', id, source: context.source ?? this.id })
        }
      })
    }
  }

  async #concurrently (ids: string[], action: (id: string) => Promise<void>): Promise<void> {
    let failure: unknown
    let failed = false

    // hwp's public types require an async iterable.
    // Prettier removes the space after the generator star required by Standard.
    // prettier-ignore
    async function * pendingIds (): AsyncGenerator<string> {
      yield * ids
    }

    // hwp can reject before its other tasks finish. Drain accepted work before returning.
    await forEach(pendingIds(), async (id): Promise<void> => {
      if (failed) {
        return
      }
      try {
        await action(id)
      } catch (cause) {
        if (!failed) {
          failed = true
          failure = cause
        }
      }
    }, 16)
    if (failed) {
      throw failure
    }
  }

  async #limitValidity (id: string, expiresAt: number, context: TraversalContext): Promise<void> {
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)
    const entry = await this.#read(id)
    if (!entry || (entry.expiresAt ?? Infinity) <= expiresAt) {
      return
    }
    /* c8 ignore next - else */
    await this.#applyValidity(entry, expiresAt, context.source ?? this.id)
    for (const child of await this.#directChildren(id)) {
      await this.#limitValidity(child, expiresAt, context)
    }
  }

  async #extendValidity (id: string, expiresAt: number | null, source: string): Promise<void> {
    const entry = await this.#read(id)
    if (!entry) {
      return
    }
    const bound = await this.#bound(entry.parentIds, expiresAt)
    /* c8 ignore next - else */
    if ((bound ?? Infinity) > (entry.expiresAt ?? Infinity)) {
      await this.#applyValidity(entry, bound, source)
    }
  }

  async #bound (parents: string[], requested: number | null): Promise<number | null> {
    let bound = requested
    for (const id of parents) {
      const parent = await this.#read(id)
      if (parent?.expiresAt !== null && parent?.expiresAt !== undefined) {
        bound = Math.min(bound ?? Infinity, parent.expiresAt)
      }
    }
    return bound
  }

  async #children (
    id: string,
    options: ChildrenIteratorOptions,
    context: TraversalContext
  ): Promise<(string | Entry<T>)[]> {
    validateName(id, 'id')
    const result: (string | Entry<T>)[] = []
    let level = [id]
    context.visited.add(id)
    /* c8 ignore next - else */
    const start = options.offset ?? 0
    /* c8 ignore next - else */
    const end = start + (options.batchSize ?? Number.MAX_SAFE_INTEGER)

    // Sort each level before paging so direct children precede grandchildren.
    while (level.length && result.length < end) {
      const ids: string[] = []
      for (const parent of level) {
        for (const child of await this.#directChildren(parent)) {
          if (!context.visited.has(child)) {
            ids.push(child)
            context.visited.add(child)
          }
        }
      }
      const entries = await this.#page(ids, { ...options, offset: 0, batchSize: undefined })
      result.push(...entries)
      level = options.recursive ? ids : []
    }
    return result.slice(start, end)
  }

  #createTraversal (target: string, reason: TraversalContext['reason'], source: string): TraversalContext {
    return { target, reason, source, visited: new Set() }
  }

  #isExpired (entry: Entry<T>, now: number): boolean {
    return entry.expiresAt !== null && entry.expiresAt <= now
  }

  async #write (entry: Entry<T>, metadata?: Buffer): Promise<void> {
    this.#assertConnected()

    try {
      const client = this.#client!
      const key = this.#entryKey(entry.id)
      let bytes: Buffer
      try {
        bytes = this.#serializer!(entry.value)
      } catch (cause) {
        throw new MemoriaError('The cache entry value could not be serialized.', 'MEMORIA_SERIALIZATION_FAILED', cause)
      }
      const updates = client.pipeline()
      // Reserve the field for FXX. Empty bytes cannot be a MessagePack value.
      updates.hset(
        key,
        'metadata',
        metadata ?? '',
        'id',
        entry.id,
        'parentIds',
        JSON.stringify(entry.parentIds),
        'tags',
        JSON.stringify(entry.tags),
        'createdAt',
        entry.createdAt,
        'updatedAt',
        entry.updatedAt,
        'value',
        bytes
      )
      for (const name of ['staleAt', 'expiresAt'] as const) {
        if (entry[name] === null) {
          updates.hdel(key, name)
        } else {
          updates.hset(key, name, entry[name])
        }
      }
      if (entry.expiresAt === null) {
        updates.persist(key)
      } else {
        updates.pexpireat(key, entry.expiresAt)
      }

      // Drop the previous copy before sending the write, never after a newer operation has filled it.
      await this.#invalidateCache(entry.id)
      this.#assertConnected(client)
      const sequence = ++this.#cacheUpdateSequence
      this.#pendingCacheUpdates.set(entry.id, sequence)

      try {
        // Index keys can belong to different cluster slots. Route each field update independently.
        await Promise.all([this.#execPipeline(updates), ...this.#writeIndexes(client, entry, entry.expiresAt)])
        if (this.#pendingCacheUpdates.get(entry.id) === sequence) {
          await this.#remember(entry, sequence)
        }
        this.#assertConnected(client)
      } finally {
        if (this.#pendingCacheUpdates.get(entry.id) === sequence) {
          this.#pendingCacheUpdates.delete(entry.id)
        }
      }
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #forget ({ id }: Entry<T>): Promise<void> {
    this.#assertConnected()

    try {
      const client = this.#client!
      const entry = await this.#readEntry(id)
      if (entry) {
        await Promise.all(this.#indexKeys(entry).map((key): Promise<number> => client.hdel(key, id)))

        const key = this.#entryKey(id)
        await Promise.all([client.del(key), client.del(childrenKey(this.#prefix, id))])
      }

      this.#receive({ type: 'invalidate', id })
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #applyValidity ({ id }: Entry<T>, expiresAt: number | null, source: string): Promise<void> {
    this.#assertConnected()

    try {
      const client = this.#client!
      const entry = await this.#readEntry(id)
      if (entry) {
        const key = this.#entryKey(id)
        const updates = client.pipeline()
        if (expiresAt === null) {
          updates.hdel(key, 'expiresAt').persist(key)
        } else {
          updates.hset(key, 'expiresAt', expiresAt).pexpireat(key, expiresAt)
        }
        await Promise.all([this.#execPipeline(updates), ...this.#writeIndexes(client, entry, expiresAt)])
      }

      this.#receive({ type: 'invalidate', id })
    } catch (cause) {
      throw this.#commandError(cause)
    }

    await this.#publish({ type: 'updateValidity', id, source })
  }

  async #list (options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    try {
      return await this.#listIndexes([[`${this.#prefix}entries`]], {
        withValues: options.withValues,
        /* c8 ignore next - else */
        offset: options.offset ?? 0,
        /* c8 ignore next - else */
        limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
      })
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #listByTags (tags: TagFilter, options: TaggedListOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    try {
      validateTagFilter(tags, options.internalTag)
      const groups = tags.map(group => (typeof group === 'string' ? [group] : group).map(tag => this.#tagKey(tag)))
      return await this.#listIndexes(groups, {
        withValues: options.withValues,
        /* c8 ignore next - else */
        offset: options.offset ?? 0,
        /* c8 ignore next - else */
        limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
      })
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #directChildren (id: string): Promise<string[]> {
    this.#assertConnected()

    try {
      validateName(id, 'id')
      const children = await this.#listIndexes([[childrenKey(this.#prefix, id)]], {
        offset: 0,
        limit: Number.MAX_SAFE_INTEGER
      })
      return children as string[]
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #page (ids: Iterable<string>, options: TaggedListOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    try {
      const entries: Entry<T>[] = []
      const now = Date.now()
      for (const id of ids) {
        const entry = await this.#readEntry(id, options.withValues)
        if (
          entry &&
          (!options.internalTag || entry.tags.includes(options.internalTag)) &&
          (options.expired || !this.#isExpired(entry, now))
        ) {
          entries.push(entry)
        }
      }

      /* c8 ignore next - else */
      const start = options.offset ?? 0
      return entries
        .sort((a, b): number => a.updatedAt - b.updatedAt)
        .slice(start, start + (options.batchSize ?? Infinity))
        .map((entry): string | Entry<T> =>
          options.withValues ? { ...entry, tags: entry.tags.filter(isPublicTag) } : entry.id)
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #publish (event: PeerEvent): Promise<void> {
    this.#assertConnected()

    try {
      validateName(event.id, 'id')
      await this.#client!.publish(`${this.#prefix}events`, encodeEvent(this.id, event))
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #createClient (): Promise<void> {
    const driver = await import('iovalkey').catch((cause): never => {
      if (cause.code === 'ERR_MODULE_NOT_FOUND') {
        throw new MemoriaError('Install iovalkey to use ValkeyCache.', 'MEMORIA_MISSING_DEPENDENCY', cause)
      }
      throw cause
    })
    this.#fieldCommand = driver.Command

    if (this.#closePromise) {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }

    // The cache owns retries. Never let the driver replay interrupted writes.
    const noRetry = (): null => null
    const commands = {
      retryStrategy: noRetry,
      reconnectOnError: null,
      enableOfflineQueue: false,
      autoResendUnfulfilledCommands: false
    }
    const { nodes, connection, cluster } = this.#options
    let client: Client
    if (nodes) {
      client = new driver.Cluster(nodes, {
        ...cluster,
        redisOptions: { ...connection, ...cluster?.redisOptions, ...commands },
        clusterRetryStrategy: noRetry,
        enableOfflineQueue: false,
        retryDelayOnFailover: 0,
        retryDelayOnClusterDown: 0,
        lazyConnect: true
      })
    } else {
      client = new driver.Redis({ ...connection, ...commands, lazyConnect: true })
    }
    this.#client = client

    const setup = Promise.withResolvers<never>()
    this.#setup = setup
    const lost = this.#onDisconnect.bind(this, client)
    client.once('close', lost)
    client.once('end', lost)
    if (client instanceof driver.Cluster) {
      // The cluster stays open when just one primary drops.
      client.on('-node', (node: Redis): void => {
        if (this.#subscriptions.has(node)) {
          lost()
        }
      })
    }

    try {
      await Promise.race([client.connect(), setup.promise])
      const primaries = client instanceof driver.Cluster ? client.nodes('master') : [client]
      const probes = Promise.all(
        primaries.map(async (node): Promise<void> => {
          const commands = await node.call('COMMAND', 'INFO', 'HSETEX')
          const [command] = commands as unknown[]
          if (!command) {
            throw new MemoriaError('HSETEX requires Valkey 9+ or Redis 8+.', 'MEMORIA_STORAGE_ERROR')
          }
        })
      )
      await Promise.race([probes, setup.promise])
      const nodes = client instanceof driver.Cluster ? client.nodes('master') : [client]
      await Promise.race([this.#syncSubscriptions(nodes), setup.promise])
      if (client instanceof driver.Cluster) {
        client.on('refresh', this.#onClusterRefresh.bind(this, client))
      }
      this.#connected = true
    } catch (cause) {
      try {
        this.#disconnect()
      } catch (error) {
        process.emitWarning(error)
      }
      throw cause
    } finally {
      this.#setup = undefined
    }
  }

  async #onClusterRefresh (client: Cluster): Promise<void> {
    if (!this.#connected || this.#client !== client) {
      return
    }

    try {
      await this.#syncSubscriptions(client.nodes('master'))
    } catch (error) {
      process.emitWarning(error)
    }
  }

  #disconnect (): void {
    const client = this.#client
    this.#client = undefined

    const connections: Client[] = [...this.#subscriptions.values()].map((subscription): Redis => subscription.client)
    this.#subscriptions.clear()
    this.#nativeTracking = undefined
    this.#invalidateCache(null).catch((error): void => process.emitWarning(error))
    if (client) {
      connections.push(client)
    }

    const failures: unknown[] = []
    for (const connection of connections) {
      try {
        connection.disconnect()
      } catch (cause) {
        failures.push(cause)
      }
    }
    if (failures.length === 1) {
      throw failures[0]
    }
    if (failures.length > 1) {
      throw new MemoriaError(
        'Multiple Valkey connections could not be closed.',
        'MEMORIA_STORAGE_ERROR',
        new AggregateError(failures)
      )
    }
  }

  async #closeResources (): Promise<void> {
    await this.#connectPromise?.catch((): void => {})
    this.#connectPromise = undefined
    await Promise.allSettled(this.#requests)
    try {
      this.#disconnect()
    } finally {
      await Promise.allSettled(this.#cacheInvalidations)
      if (this.#closeCache) {
        await this.#cache.close()
      }
      this.#connected = false
    }
  }

  async #syncSubscriptions (nodes: Redis[]): Promise<void> {
    // Classic pub/sub spans the cluster, but RESP2 tracking redirects are node-local.
    for (const [node, subscription] of this.#subscriptions) {
      if (!nodes.includes(node)) {
        this.#subscriptions.delete(node)
        subscription.client.disconnect()
        this.#receive({ type: 'invalidate', id: null })
      }
    }

    await Promise.all(
      nodes.map((node): Promise<void> => this.#subscriptions.get(node)?.ready ?? this.#attachSubscription(node))
    )
  }

  async #attachSubscription (node: Redis): Promise<void> {
    // A subscriber must reconnect independently of its primary and obtain a new redirect ID.
    const client = node.duplicate({
      lazyConnect: true,
      autoResubscribe: false,
      retryStrategy: this.#subscriptionRetryDelay.bind(this)
    })
    const first = Promise.withResolvers<void>()
    const subscription: Subscription = { client, ready: first.promise, active: false }
    this.#subscriptions.set(node, subscription)

    client.on('messageBuffer', this.#onSubscriptionMessage.bind(this, node, subscription))
    client.on('close', this.#onSubscriptionClose.bind(this, node, subscription))
    client.once('end', this.#onSubscriptionEnd.bind(this, first))
    client.on('ready', this.#onSubscriptionReady.bind(this, node, subscription, first))

    client.connect().catch(first.reject)
    await first.promise
  }

  #subscriptionRetryDelay (attempt: number): number {
    return Math.min(attempt * 50, 2000)
  }

  #onSubscriptionMessage (
    node: Redis,
    subscription: Subscription,
    channel: Buffer,
    payload: Buffer | Buffer[] | null
  ): void {
    if (this.#subscriptions.get(node) !== subscription) {
      return
    }

    if (channel.toString() === '__redis__:invalidate') {
      if (!Array.isArray(payload)) {
        this.#receive({ type: 'invalidate', id: null })
        return
      }

      for (const key of payload) {
        const id = entryId(this.#prefix, key.toString())
        if (id !== undefined) {
          this.#receive({ type: 'invalidate', id })
        }
      }
      return
    }

    // Deliver a classic publication only from the first active subscriber.
    if (
      !Buffer.isBuffer(payload) ||
      [...this.#subscriptions.values()].find((sub): boolean => sub.active) !== subscription
    ) {
      return
    }

    const event = decodeEvent(payload, this.id)
    if (event) {
      this.#receive(event)
    }
  }

  #onSubscriptionClose (node: Redis, subscription: Subscription): void {
    subscription.active = false
    if (this.#subscriptions.get(node) === subscription) {
      this.#receive({ type: 'invalidate', id: null })
    }
  }

  #onSubscriptionEnd (first: PromiseWithResolvers<void>): void {
    first.reject(new MemoriaError('The Valkey subscription ended.', 'MEMORIA_STORAGE_ERROR'))
  }

  async #onSubscriptionReady (
    node: Redis,
    subscription: Subscription,
    first: PromiseWithResolvers<void>
  ): Promise<void> {
    const { client } = subscription
    try {
      await this.#configureSubscription(client)
      if (this.#subscriptions.get(node) !== subscription) {
        return
      }

      subscription.active = true
      // A reconnect could have missed invalidations while the subscriber was down.
      this.#receive({ type: 'invalidate', id: null })
      first.resolve()
    } catch (error) {
      first.reject(error)
      if (this.#subscriptions.get(node) === subscription) {
        client.disconnect(true)
      }
    }
  }

  async #configureSubscription (client: Redis): Promise<void> {
    const { tracking = 'auto' } = this.#options
    let native = false
    if (tracking !== 'pubsub') {
      try {
        // Redirect tracking notifications to the subscriber's own RESP2 connection.
        const id = await client.call('CLIENT', 'ID')
        await client.call(
          'CLIENT',
          'TRACKING',
          'ON',
          'BCAST',
          'PREFIX',
          entryPrefix(this.#prefix),
          'REDIRECT',
          id as number
        )
        try {
          await client.subscribe('__redis__:invalidate')
        } catch (cause) {
          // Channel ACLs can reject invalidations even when CLIENT TRACKING is allowed.
          try {
            await client.call('CLIENT', 'TRACKING', 'OFF')
          } catch (cleanupCause) {
            throw new MemoriaError('Native tracking could not be disabled.', 'MEMORIA_STORAGE_ERROR', cleanupCause)
          }
          throw cause
        }
        native = true
      } catch (cause) {
        // Only known compatibility and ACL replies permit automatic fallback.
        if (
          tracking === 'native' ||
          !(cause instanceof Error) ||
          cause.name !== 'ReplyError' ||
          !/^(?:NOPERM(?:\s|$)|ERR unknown command ['"]CLIENT['"](?:[ ,.]|$)|ERR unknown subcommand (?:['"](?:ID|TRACKING)['"]|or wrong number of arguments for ['"](?:ID|TRACKING)['"])(?:[ ,.]|$))/i.test(
            cause.message
          )
        ) {
          throw cause
        }
      }
    }

    if (this.#nativeTracking !== undefined && this.#nativeTracking !== native) {
      throw new MemoriaError('Tracking support differs between nodes.', 'MEMORIA_STORAGE_ERROR')
    }
    this.#nativeTracking = native
    await client.subscribe(`${this.#prefix}events`)
  }

  #receive (event: ValkeyEvent): void {
    if (this.#status !== 'ready') {
      return
    }

    this.#invalidateCache(event.id).catch((error): void => process.emitWarning(error))
  }

  async #invalidateCache (id: string | null): Promise<void> {
    ++this.#cacheUpdateSequence
    if (id === null) {
      this.#pendingCacheUpdates.clear()
    } else {
      this.#pendingCacheUpdates.delete(id)
    }
    const invalidation = Promise.withResolvers<void>()
    this.#cacheInvalidations.add(invalidation.promise)
    try {
      // Finish existing fills before deleting; new fills skip the cache during invalidation.
      await Promise.allSettled(this.#cacheWrites)
      if (id === null) {
        // Discard only this instance's copies without replacing or closing a borrowed cache.
        const ids = await this.#cache.list()
        for (const cacheId of ids) {
          if (cacheId.startsWith(`${this.#id}:`)) {
            await this.#cache.delete(cacheId)
          }
        }
      } else {
        await this.#cache.delete(`${this.#id}:${id}`)
      }
    } finally {
      this.#cacheInvalidations.delete(invalidation.promise)
      invalidation.resolve()
    }
  }

  async #remember (entry: Entry<T>, sequence: number): Promise<void> {
    if (this.#pendingCacheUpdates.get(entry.id) !== sequence || this.#cacheInvalidations.size > 0) {
      return
    }
    const ttl = entry.expiresAt === null ? 0 : entry.expiresAt - Date.now()
    if (entry.expiresAt !== null && ttl <= 0) {
      return
    }

    const write = Promise.withResolvers<void>()
    this.#cacheWrites.add(write.promise)
    try {
      // Store complete remote entries without recreating their dependency graph internally.
      await this.#cache.set(`${this.#id}:${entry.id}`, entry, { ttl, staleTtl: 0 })
      if (this.#pendingCacheUpdates.get(entry.id) !== sequence) {
        await this.#cache.delete(`${this.#id}:${entry.id}`)
      }
    } catch (cause) {
      if (!(cause instanceof MemoriaError) || cause.code !== 'MEMORIA_FULL') {
        throw cause
      }
    } finally {
      this.#cacheWrites.delete(write.promise)
      write.resolve()
    }
  }

  #assertReady (): void {
    if (this.#status === 'closing' || this.#status === 'closed') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }
    this.#assertConnected()
  }

  #entryKey (id: string): string {
    validateName(id, 'id')
    return entryKey(this.#prefix, id)
  }

  #tagKey (tag: string): string {
    return tagKey(this.#prefix, tag)
  }

  #indexKeys (entry: Entry<T>): string[] {
    return [
      `${this.#prefix}entries`,
      ...entry.tags.map((tag): string => this.#tagKey(tag)),
      ...entry.parentIds.map((id): string => childrenKey(this.#prefix, id))
    ]
  }

  #writeIndexes (client: Client, entry: Entry<T>, at: number | null): unknown[] {
    this.#assertConnected()

    const field = entry.id
    const indexes = this.#indexKeys(entry)
    if (at !== null && at <= 0) {
      return indexes.map((key): Promise<number> => client.hdel(key, field))
    }
    const args = ['FIELDS', 1, field, entry.updatedAt]
    return indexes.map((key): unknown => {
      const command = new this.#fieldCommand!('hsetex', [key, ...(at === null ? [] : ['PXAT', at]), ...args])
      // The driver predates HSETEX and needs the key to route it to the correct cluster slot.
      command.getKeys = this.#commandKeys.bind(this, key)
      return client.sendCommand(command)
    })
  }

  #commandKeys (key: string): string[] {
    return [key]
  }

  async #execPipeline (pipeline: ReturnType<Client['pipeline']>): Promise<void> {
    this.#assertConnected()

    const results = await pipeline.exec()
    /* c8 ignore next - else */
    for (const [error] of results ?? []) {
      if (error) {
        throw error
      }
    }
  }

  #commandError (cause: unknown): MemoriaError {
    if (!this.#connected) {
      return new MemoriaError('The Valkey connection was lost.', 'MEMORIA_DISCONNECTED', cause)
    }
    return cause instanceof MemoriaError
      ? cause
      : new MemoriaError('The Valkey command failed.', 'MEMORIA_STORAGE_ERROR', cause)
  }

  #assertConnected (client = this.#client): Client {
    // A local cache or schema may finish after a replacement connection is ready.
    if (client !== this.#client || this.#status === 'reconnecting') {
      throw new MemoriaError('The Valkey connection was lost.', 'MEMORIA_DISCONNECTED')
    }
    if (!client || !this.#connected) {
      throw new MemoriaError('The Valkey cache is not connected.', 'MEMORIA_NOT_CONNECTED')
    }
    return client
  }

  async #readEntry (id: string, withValue = false): Promise<Entry<T> | undefined> {
    const client = this.#assertConnected()
    const [storedId, parents, tags, created, updated, stale, expires, bytes, metadata] = await client.hmgetBuffer(
      this.#entryKey(id),
      ...(withValue ? [...fields, 'value', 'metadata'] : fields)
    )
    if (storedId === null) {
      return undefined
    }

    let value: T | undefined
    if (withValue) {
      try {
        value = this.#deserializer!(bytes!)
      } catch (cause) {
        throw new MemoriaError(
          'The cache entry value could not be deserialized.',
          'MEMORIA_SERIALIZATION_FAILED',
          cause
        )
      }
    }
    if (withValue && this.#options.schema) {
      value = await validateValue(this.#options.schema, value as T)
      this.#assertConnected(client)
    }
    return {
      id,
      parentIds: JSON.parse(parents!.toString()),
      ...(metadata?.length ? { metadata: await this.#decodeMetadata(metadata) } : {}),
      tags: JSON.parse(tags!.toString()),
      createdAt: Number(created),
      updatedAt: Number(updated),
      staleAt: stale === null ? null : Number(stale),
      expiresAt: expires === null ? null : Number(expires),
      value: value as T
    }
  }

  async #listIndexes (groups: string[][], options: IndexListOptions): Promise<(string | Entry<T>)[]> {
    const client = this.#assertConnected()

    /* c8 ignore next 3 - hard to test */
    if (![options.offset, options.limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError('The offset and limit must be non-negative integers.', 'MEMORIA_INVALID_OPTIONS')
    }
    const indexes = await this.#readIndexes([...new Set(groups.flat())])
    this.#assertConnected(client)

    // Intersect each tag group, then combine the groups before ordering the candidates.
    const matches = new Map<string, number>()
    for (const group of groups) {
      if (!group.length) {
        continue
      }
      for (const [field, updatedAt] of indexes.get(group[0])!) {
        if (group.every((key): boolean => indexes.get(key)!.has(field))) {
          matches.set(field, updatedAt)
        }
      }
    }

    // Validate index references before pagination so orphans never consume a result slot.
    /* c8 ignore next - else */
    const ordered = [...matches].sort(([a, timeA], [b, timeB]): number => timeA - timeB || (a < b ? -1 : a > b ? 1 : 0))
    const page: (string | Entry<T>)[] = []
    let skip = options.offset
    for (let i = 0; i < ordered.length && page.length < options.limit;) {
      const batch = ordered.slice(i, i + Math.min(64, skip || options.limit - page.length)).map(([id]): string => id)
      i += batch.length
      const values = await this.#readIndexBatch(batch, !skip && options.withValues === true)
      const orphans = batch.filter((_, index): boolean => values[index] === undefined)

      // Complete reads before cleanup; cleanup failures still reject the listing.
      if (orphans.length) {
        await this.#removeOrphans(orphans, indexes)
      }

      for (const item of values) {
        if (item === undefined) {
          continue
        }
        if (skip) {
          skip--
        } else {
          page.push(typeof item === 'string' ? item : { ...item, tags: item.tags.filter(isPublicTag) })
        }
      }
    }
    return page
  }

  async #readIndexes (keys: string[]): Promise<Indexes> {
    const fields = await Promise.all(keys.map((key): Promise<Record<string, string>> => this.#client!.hgetall(key)))
    return new Map(
      keys.map((key, index): [string, Map<string, number>] => [
        key,
        new Map(Object.entries(fields[index]).map(([id, time]): [string, number] => [id, Number(time)]))
      ])
    )
  }

  async #readIndexBatch (ids: string[], withValues: boolean): Promise<(string | Entry<T> | undefined)[]> {
    if (withValues) {
      return Promise.all(ids.map((id): Promise<Entry<T> | undefined> => this.#readEntry(id, true)))
    }

    const exists = await Promise.all(ids.map((id): Promise<number> => this.#client!.exists(this.#entryKey(id))))
    return ids.map((id, index): string | undefined => (exists[index] ? id : undefined))
  }

  async #removeOrphans (orphans: string[], indexes: Indexes): Promise<void> {
    const removals: Promise<number>[] = []
    for (const [key, index] of indexes) {
      const ids = orphans.filter((id): boolean => index.has(id))
      if (ids.length) {
        removals.push(this.#client!.hdel(key, ...ids))
      }
    }
    await Promise.all(removals)
  }
}

export async function createValkeyCache<T = unknown> (options: ValkeyCacheOptions<T>): Promise<ValkeyCache<T>> {
  const cache = new ValkeyCache<T>(options)
  try {
    await cache.connect()
    return cache
  } catch (cause) {
    await cache.close().catch((error): void => process.emitWarning(error))
    throw cause
  }
}
