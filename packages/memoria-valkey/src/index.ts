import {
  MemoriaError,
  createMemoryCache,
  createWorkerServer,
  type BaseListOptions,
  type Cache,
  type ChildrenIteratorOptions,
  type ChildrenOptions,
  type CloseListener,
  type Entry,
  type GetOptions,
  type IteratorOptions,
  type LifecycleStatus,
  type ListItem,
  type Server,
  type SetOptions,
  type TagFilter,
  type TraversalContext,
  type Unsubscribe
} from '@platformatic/memoria'
import { validateEntryNames, validateName, validateTagFilter } from '@platformatic/memoria/validators'
import type { Cluster, Command, Redis } from 'iovalkey'
import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import { deserialize, serialize } from 'node:v8'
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
  IndexListOptions,
  Indexes,
  Serializer,
  Subscription,
  ValkeyCacheOptions,
  ValkeyServerOptions
} from './types.ts'

export type {
  NewValkeyServerOptions,
  Serializer,
  SharedValkeyServerOptions,
  Tracking,
  ValkeyCacheOptions,
  ValkeyServerOptions
} from './types.ts'

const fields = ['id', 'parentIds', 'tags', 'createdAt', 'updatedAt', 'staleAt', 'expiresAt']

export class ValkeyCache<T = unknown> implements Cache<T> {
  #id: string
  #status: LifecycleStatus
  #connected: boolean
  #local: Cache<Entry<T>>
  #localQueue: Promise<void>
  #events: EventEmitter
  #closePromise?: Promise<void>
  #closeError?: Error
  #requests: Set<Promise<void>>
  #options: ValkeyCacheOptions<T>
  #prefix: string
  #serializer: Serializer<T>
  #pendingLocalUpdates: Map<string, number>
  #localUpdateSequence: number
  #client?: Client
  #connectPromise?: Promise<void>
  #subscriptions: Map<Redis, Subscription>
  #nativeTracking?: boolean
  #fieldCommand?: typeof Command

  constructor (options: ValkeyCacheOptions<T>) {
    for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution'] as const) {
      const value = options[key]
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }
    validateName(options?.prefix, 'prefix')
    if (options.tracking !== undefined && !['auto', 'native', 'pubsub'].includes(options.tracking)) {
      throw new MemoriaError('The tracking option must be auto, native, or pubsub.', 'MEMORIA_INVALID_OPTIONS')
    }
    if (
      (options.cluster && !options.nodes) ||
      options.nodes?.length === 0 ||
      options.connection?.keyPrefix ||
      options.cluster?.redisOptions?.keyPrefix
    ) {
      throw new MemoriaError('Use prefix for key names and supply nodes for cluster mode.', 'MEMORIA_INVALID_OPTIONS')
    }
    this.#options = { ...options }
    this.#id = randomUUID()
    this.#status = 'ready'
    this.#connected = false
    this.#local = createMemoryCache<Entry<T>>({
      maxEntries: options.maxEntries,
      expirationResolution: options.expirationResolution
    })
    this.#localQueue = Promise.resolve()
    this.#events = new EventEmitter({ captureRejections: true })
    this.#requests = new Set()
    this.#prefix = `${options.prefix}:v2:`
    this.#serializer = options.serializer ?? { serialize, deserialize }
    this.#pendingLocalUpdates = new Map()
    this.#localUpdateSequence = 0
    this.#subscriptions = new Map()
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#status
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

  async list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    this.#assertReady()
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#requests.add(promise)

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      return (await this.#list({ ...options, offset, batchSize: limit })) as ListItem<T, O>[]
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

      return (await this.#listByTags(tags, { ...options, offset, batchSize: limit })) as ListItem<T, O>[]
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

      return (await this.#children(
        key,
        { ...options, offset, batchSize: limit },
        this.#createTraversal(key, 'children', this.id)
      )) as ListItem<T, O>[]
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

    // Track requests per page so abandoning an iterator does not hold the cache open.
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

  onClose (listener: CloseListener): Unsubscribe {
    this.#assertReady()

    this.#events.on('close', listener)
    return (): void => {
      this.#events.off('close', listener)
    }
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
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
    if (this.#status !== 'ready') {
      return Promise.reject(new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED'))
    }
    if (this.#connected) {
      return Promise.resolve()
    }

    this.#connectPromise ??= this.#createClient()
      .then((): void => {
        if (this.#status !== 'ready') {
          throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
        }

        this.#connected = true
      })
      .catch((cause): never => {
        this.#connectPromise = undefined
        throw cause instanceof MemoriaError
          ? cause
          : new MemoriaError('The Valkey cache could not be initialized.', 'MEMORIA_STORAGE_ERROR', cause)
      })

    return this.#connectPromise
  }

  async #read (id: string, withValue = false): Promise<Entry<T> | undefined> {
    this.#assertConnected()
    validateName(id, 'id')

    try {
      const local = await this.#localOperation(
        async (): Promise<Entry<T> | undefined> => (await this.#local.get(id, { allowStale: true }))?.value
      )
      if (local && !this.#isExpired(local, Date.now())) {
        return local
      }
      if (local) {
        await this.#invalidateLocal(id)
      }
      if (!withValue) {
        return await this.#readEntry(id)
      }

      // An invalidation can arrive before a read finishes and must prevent a stale fill.
      const sequence = ++this.#localUpdateSequence
      this.#pendingLocalUpdates.set(id, sequence)

      try {
        const entry = await this.#readEntry(id, true)
        if (entry && this.#pendingLocalUpdates.get(id) === sequence) {
          await this.#remember(entry, sequence)
        }
        return entry
      } finally {
        if (this.#pendingLocalUpdates.get(id) === sequence) {
          this.#pendingLocalUpdates.delete(id)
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
    return { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] }
  }

  async #set (id: string, value: T, options: SetOptions, source: string): Promise<void> {
    validateEntryNames(id, options)
    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const staleTtl = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, staleTtl].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError(
        'The ttl and staleTtl options must be non-negative safe integers.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Replacement invalidates descendants, including those absent from the local cache.
    const previous = await this.#read(id)
    if (previous) {
      await this.#delete(id, this.#createTraversal(id, 'replace', source))
    }
    const now = Date.now()
    const parentIds = [...new Set(options.parentIds)].filter(parent => parent !== id)
    const expiresAt = await this.#bound(parentIds, ttl ? now + ttl + staleTtl : null)
    await this.#write({
      id,
      value,
      parentIds,
      tags: [...new Set(options.tags)],
      createdAt: previous?.createdAt ?? now,
      updatedAt: now,
      staleAt: ttl ? now + ttl : null,
      expiresAt
    })
    await this.#publish({ type: previous ? 'update' : 'create', id, source })

    // A formerly virtual parent can impose a new bound on existing children.
    if (!previous && expiresAt !== null) {
      const context = this.#createTraversal(id, 'limit', source)
      context.visited.add(id)
      for (const child of await this.#directChildren(id)) {
        await this.#limitValidity(child, expiresAt, context)
      }
    }
  }

  async #delete (id: string, context: TraversalContext): Promise<void> {
    validateName(id, 'id')
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)
    for (const child of await this.#directChildren(id)) {
      await this.#delete(child, context)
    }
    const entry = await this.#read(id)
    if (!entry) {
      return
    }
    await this.#forget(entry)
    if (context.reason !== 'replace' || context.target !== id) {
      /* c8 ignore next - else */
      await this.#publish({ type: 'delete', id, source: context.source ?? this.id })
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
      result.push(...(await this.#page(ids, { ...options, offset: 0, batchSize: undefined })))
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

  async #write (entry: Entry<T>): Promise<void> {
    this.#assertConnected()

    try {
      const client = this.#client!
      validateEntryNames(entry.id, entry)
      const key = this.#entryKey(entry.id)
      let bytes: Buffer
      try {
        bytes = this.#serializer.serialize(entry.value)
      } catch (cause) {
        throw new MemoriaError('The cache entry value could not be serialized.', 'MEMORIA_SERIALIZATION_FAILED', cause)
      }
      const updates = client.pipeline()
      updates.hset(
        key,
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
      await this.#invalidateLocal(entry.id)
      const sequence = ++this.#localUpdateSequence
      this.#pendingLocalUpdates.set(entry.id, sequence)

      try {
        // Index keys can belong to different cluster slots. Route each field update independently.
        await Promise.all([this.#execPipeline(updates), ...this.#writeIndexes(client, entry, entry.expiresAt)])
        if (this.#pendingLocalUpdates.get(entry.id) === sequence) {
          await this.#remember(entry, sequence)
        }
      } finally {
        if (this.#pendingLocalUpdates.get(entry.id) === sequence) {
          this.#pendingLocalUpdates.delete(entry.id)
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

  async #listByTags (tags: TagFilter, options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    try {
      validateTagFilter(tags)
      const groups = tags.map((group): string[] =>
        (typeof group === 'string' ? [group] : group).map((tag): string => this.#tagKey(tag)))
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
      return (await this.#listIndexes([[childrenKey(this.#prefix, id)]], {
        offset: 0,
        limit: Number.MAX_SAFE_INTEGER
      })) as string[]
    } catch (cause) {
      throw this.#commandError(cause)
    }
  }

  async #page (ids: Iterable<string>, options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    try {
      const entries: Entry<T>[] = []
      const now = Date.now()
      for (const id of ids) {
        const entry = await this.#readEntry(id, options.withValues)
        if (entry && (options.expired || !this.#isExpired(entry, now))) {
          entries.push(entry)
        }
      }

      /* c8 ignore next - else */
      const start = options.offset ?? 0
      return entries
        .sort((a, b): number => a.updatedAt - b.updatedAt)
        .slice(start, start + (options.batchSize ?? Infinity))
        .map((entry): string | Entry<T> => (options.withValues ? entry : entry.id))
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

  async #createClient (): Promise<Client> {
    const driver = await import('iovalkey').catch((cause): never => {
      if (cause.code === 'ERR_MODULE_NOT_FOUND') {
        throw new MemoriaError('Install iovalkey to use ValkeyCache.', 'MEMORIA_MISSING_DEPENDENCY', cause)
      }
      throw cause
    })
    this.#fieldCommand = driver.Command

    const { nodes, connection, cluster } = this.#options
    const client = nodes
      ? new driver.Cluster(nodes, {
          ...cluster, // eslint-disable-line @stylistic/indent
          redisOptions: { ...connection, ...cluster?.redisOptions }, // eslint-disable-line @stylistic/indent
          lazyConnect: true // eslint-disable-line @stylistic/indent
        }) // eslint-disable-line @stylistic/indent
      : new driver.Redis({ ...connection, lazyConnect: true })
    this.#client = client

    try {
      // A cluster can reconnect during its first ready check. In iovalkey that
      // reconnect emits ready without settling the original connect() promise.
      const ready = Promise.withResolvers<void>()
      const onEnd = this.#onConnectionEnd.bind(this, ready)
      client.once('ready', ready.resolve)
      client.once('end', onEnd)
      try {
        client.connect().catch(ready.reject)
        await ready.promise
      } finally {
        client.off('ready', ready.resolve)
        client.off('end', onEnd)
      }
      const primaries = client instanceof driver.Cluster ? client.nodes('master') : [client]
      await Promise.all(
        primaries.map(async (node): Promise<void> => {
          const [command] = (await node.call('COMMAND', 'INFO', 'HSETEX')) as unknown[]
          if (!command) {
            throw new MemoriaError('HSETEX requires Valkey 9+ or Redis 8+.', 'MEMORIA_STORAGE_ERROR')
          }
        })
      )
      await this.#syncSubscriptions(client instanceof driver.Cluster ? client.nodes('master') : [client])
      if (client instanceof driver.Cluster) {
        client.on('refresh', this.#onClusterRefresh.bind(this, client))
      }
      return client
    } catch (cause) {
      try {
        this.#disconnect()
      } catch (error) {
        process.emitWarning(error)
      }
      throw cause
    }
  }

  #onConnectionEnd (ready: PromiseWithResolvers<void>): void {
    ready.reject(new MemoriaError('The Valkey connection ended before it was ready.', 'MEMORIA_STORAGE_ERROR'))
  }

  async #onClusterRefresh (client: Cluster): Promise<void> {
    if (this.#client !== client) {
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
    this.#receive({ type: 'invalidate', id: null })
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
      await this.#localQueue
      await this.#local.close()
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
      retryStrategy: node.options.retryStrategy ?? this.#subscriptionRetryDelay.bind(this)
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
        const id = (await client.call('CLIENT', 'ID')) as number
        await client.call('CLIENT', 'TRACKING', 'ON', 'BCAST', 'PREFIX', entryPrefix(this.#prefix), 'REDIRECT', id)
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
    this.#invalidateLocal(event.id).catch((error): void => process.emitWarning(error))
  }

  #invalidateLocal (id: string | null): Promise<void> {
    if (id === null) {
      this.#pendingLocalUpdates.clear()
    } else {
      this.#pendingLocalUpdates.delete(id)
    }
    return this.#localOperation(async (): Promise<void> => {
      if (id === null) {
        await this.#local.close()
        this.#local = createMemoryCache<Entry<T>>({
          maxEntries: this.#options.maxEntries,
          expirationResolution: this.#options.expirationResolution
        })
      } else {
        await this.#local.delete(id)
      }
    })
  }

  #remember (entry: Entry<T>, sequence: number): Promise<void> {
    return this.#localOperation(async (): Promise<void> => {
      if (this.#pendingLocalUpdates.get(entry.id) !== sequence) {
        return
      }
      const ttl = entry.expiresAt === null ? 0 : entry.expiresAt - Date.now()
      if (entry.expiresAt !== null && ttl <= 0) {
        return
      }

      // Cache the complete remote entry as a value, without recreating its dependency graph locally.
      try {
        await this.#local.set(entry.id, entry, { ttl, staleTtl: 0 })
      } catch (cause) {
        if (!(cause instanceof MemoriaError) || cause.code !== 'MEMORIA_FULL') {
          throw cause
        }
      }
    })
  }

  #localOperation<R> (operation: () => Promise<R>): Promise<R> {
    const result = this.#localQueue.then(operation)
    // Keep ordering after a failed operation; its caller still receives the original rejection.
    this.#localQueue = result.then(
      (): void => {},
      (): void => {}
    )
    return result
  }

  #assertReady (): void {
    if (this.#status !== 'ready') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }
    if (!this.#connected) {
      throw new MemoriaError('The Valkey cache is not connected.', 'MEMORIA_NOT_CONNECTED')
    }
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
    return cause instanceof MemoriaError
      ? cause
      : new MemoriaError('The Valkey command failed.', 'MEMORIA_STORAGE_ERROR', cause)
  }

  #assertConnected (): void {
    // Public methods reject new requests while closing, but accepted requests retain their connection.
    /* c8 ignore next 3 - hard to test */
    if (!this.#client) {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }
  }

  async #readEntry (id: string, withValue = false): Promise<Entry<T> | undefined> {
    this.#assertConnected()

    const [storedId, parents, tags, created, updated, stale, expires, bytes] = await this.#client!.hmgetBuffer(
      this.#entryKey(id),
      ...(withValue ? [...fields, 'value'] : fields)
    )
    if (storedId === null) {
      return undefined
    }

    let value: T | undefined
    if (withValue) {
      try {
        value = this.#serializer.deserialize(bytes!)
      } catch (cause) {
        throw new MemoriaError(
          'The cache entry value could not be deserialized.',
          'MEMORIA_SERIALIZATION_FAILED',
          cause
        )
      }
    }
    return {
      id,
      parentIds: JSON.parse(parents!.toString()),
      tags: JSON.parse(tags!.toString()),
      createdAt: Number(created),
      updatedAt: Number(updated),
      staleAt: stale === null ? null : Number(stale),
      expiresAt: expires === null ? null : Number(expires),
      value: value as T
    }
  }

  async #listIndexes (groups: string[][], options: IndexListOptions): Promise<(string | Entry<T>)[]> {
    this.#assertConnected()

    /* c8 ignore next 3 - hard to test */
    if (![options.offset, options.limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError('The offset and limit must be non-negative integers.', 'MEMORIA_INVALID_OPTIONS')
    }
    const indexes = await this.#readIndexes([...new Set(groups.flat())])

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
          page.push(item)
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

export async function createValkeyCache<T = unknown> (options: ValkeyCacheOptions<T>): Promise<Cache<T>> {
  const cache = new ValkeyCache<T>(options)
  try {
    await cache.connect()
    return cache
  } catch (cause) {
    await cache.close().catch((error): void => process.emitWarning(error))
    throw cause
  }
}

export async function createValkeyServer<T = unknown> (options: ValkeyServerOptions<T>): Promise<Server> {
  if (options.cache !== undefined) {
    return createWorkerServer(options)
  }

  const cache = await createValkeyCache<T>(options)
  try {
    return await createWorkerServer({ cache, name: options.name, closeCache: true })
  } catch (cause) {
    try {
      await cache.close()
    } catch (error) {
      throw new MemoriaError(
        'The Valkey server could not be created and its cache could not be closed.',
        'MEMORIA_INITIALIZATION_FAILED',
        new AggregateError([cause, error])
      )
    }
    throw cause
  }
}
