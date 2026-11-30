import type { Cluster, ClusterNode, ClusterOptions, Command, Redis, RedisOptions } from 'iovalkey'
import { deserialize, serialize } from 'node:v8'
import {
  MemoriaError,
  Provider,
  type CacheEvent,
  type ChildrenIteratorOptions,
  type Entry,
  type ProviderOptions,
  type TagFilter
} from '@platformatic/memoria'
import { validateEntryNames, validateName, validateTagFilter } from '@platformatic/memoria/validators'
import {
  childrenKey,
  decodeEvent,
  encodeEvent,
  entryId,
  entryKey,
  entryPrefix,
  tagKey,
  type ValkeyEvent
} from './protocol.ts'

export interface ValkeySerializer<T> {
  serialize (value: T): Buffer
  deserialize (bytes: Buffer): T
}

export type Tracking = 'auto' | 'native' | 'pubsub'

export interface ValkeyProviderOptions<T = unknown> extends ProviderOptions {
  prefix: string
  connection?: RedisOptions
  cluster?: ClusterOptions
  nodes?: ClusterNode[]
  tracking?: Tracking
  serializer?: ValkeySerializer<T>
}

const fields = ['id', 'parentIds', 'tags', 'createdAt', 'updatedAt', 'staleAt', 'expiresAt']
type Client = Redis | Cluster

interface IndexListOptions {
  offset: number
  limit: number
  withValues?: boolean
}

interface Subscription {
  client: Redis
  ready: Promise<void>
  active: boolean
}

export class ValkeyProvider<T = unknown> extends Provider<T> {
  #options: ValkeyProviderOptions<T>
  #prefix: string
  #serializer: ValkeySerializer<T>
  #pendingLocalUpdates: Map<string, number>
  #localUpdateSequence: number
  #client?: Client
  #connectPromise?: Promise<void>
  #subscriptions: Map<Redis, Subscription>
  #nativeTracking?: boolean
  #fieldCommand?: typeof Command

  constructor (options: ValkeyProviderOptions<T>) {
    super(options)
    this.lifecycleStatus = 'initializing'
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
    this.#prefix = `${options.prefix}:v2:`
    this.#serializer = options.serializer ?? { serialize, deserialize }
    this.#pendingLocalUpdates = new Map()
    this.#localUpdateSequence = 0
    this.#subscriptions = new Map()
  }

  connect (): Promise<void> {
    if (this.status === 'ready') {
      return Promise.resolve()
    } else if (this.status !== 'initializing') {
      return Promise.reject(new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED'))
    }

    this.#connectPromise ??= this.createClient()
      .then((): void => {
        if (this.lifecycleStatus !== 'initializing') {
          throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
        }

        this.lifecycleStatus = 'ready'
      })
      .catch((cause): never => {
        this.#connectPromise = undefined
        throw cause instanceof MemoriaError
          ? cause
          : new MemoriaError('The Valkey provider could not be initialized.', 'MEMORIA_STORAGE_ERROR', cause)
      })

    return this.#connectPromise
  }

  protected override async read (id: string, withValue = false): Promise<Entry<T> | undefined> {
    this.assertConnected()

    try {
      const local = this.readLocalEntry(id)
      if (local) {
        return local
      }
      if (!withValue) {
        return await this.readEntry(id)
      }

      // An invalidation can arrive before a read finishes and must prevent a stale fill.
      const sequence = ++this.#localUpdateSequence
      this.#pendingLocalUpdates.set(id, sequence)

      try {
        const entry = await this.readEntry(id, true)
        if (entry && this.#pendingLocalUpdates.get(id) === sequence) {
          this.remember(entry)
        }
        return entry
      } finally {
        if (this.#pendingLocalUpdates.get(id) === sequence) {
          this.#pendingLocalUpdates.delete(id)
        }
      }
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async write (entry: Entry<T>): Promise<void> {
    this.assertConnected()

    try {
      const client = this.#client!
      validateEntryNames(entry.id, entry)
      const key = this.entryKey(entry.id)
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

      const sequence = ++this.#localUpdateSequence
      // Drop the previous copy before sending the write, never after a newer operation has filled it.
      this.deleteLocalEntry(entry.id)
      this.#pendingLocalUpdates.set(entry.id, sequence)

      try {
        // Index keys can belong to different cluster slots. Route each field update independently.
        await Promise.all([this.execPipeline(updates), ...this.writeIndexes(client, entry, entry.expiresAt)])
        if (this.#pendingLocalUpdates.get(entry.id) === sequence) {
          this.remember(entry)
        }
      } finally {
        if (this.#pendingLocalUpdates.get(entry.id) === sequence) {
          this.#pendingLocalUpdates.delete(entry.id)
        }
      }
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async forget ({ id }: Entry<T>): Promise<void> {
    this.assertConnected()

    try {
      const client = this.#client!
      const entry = await this.readEntry(id)
      if (entry) {
        await Promise.all(this.indexKeys(entry).map((key): Promise<number> => client.hdel(key, id)))

        const key = this.entryKey(id)
        await Promise.all([client.del(key), client.del(childrenKey(this.#prefix, id))])
      }

      this.receive({ type: 'invalidate', id })
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async applyValidity ({ id }: Entry<T>, expiresAt: number | null, source: string): Promise<void> {
    this.assertConnected()

    try {
      const client = this.#client!
      const entry = await this.readEntry(id)
      if (entry) {
        const key = this.entryKey(id)
        const updates = client.pipeline()
        if (expiresAt === null) {
          updates.hdel(key, 'expiresAt').persist(key)
        } else {
          updates.hset(key, 'expiresAt', expiresAt).pexpireat(key, expiresAt)
        }
        await Promise.all([this.execPipeline(updates), ...this.writeIndexes(client, entry, expiresAt)])
      }

      this.receive({ type: 'invalidate', id })
    } catch (cause) {
      throw this.commandError(cause)
    }

    await this.publish({ type: 'updateValidity', id, source })
  }

  protected override async list (options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    this.assertConnected()

    try {
      return await this.listIndexes([[`${this.#prefix}entries`]], {
        withValues: options.withValues,
        offset: options.offset ?? 0,
        limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
      })
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async listByTags (
    tags: TagFilter,
    options: ChildrenIteratorOptions
  ): Promise<(string | Entry<T>)[]> {
    this.assertConnected()

    try {
      validateTagFilter(tags)
      const groups = tags.map((group): string[] =>
        (typeof group === 'string' ? [group] : group).map((tag): string => this.tagKey(tag)))
      return await this.listIndexes(groups, {
        withValues: options.withValues,
        offset: options.offset ?? 0,
        limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
      })
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async directChildren (id: string): Promise<string[]> {
    this.assertConnected()

    try {
      validateName(id, 'id')
      return (await this.listIndexes([[childrenKey(this.#prefix, id)]], {
        offset: 0,
        limit: Number.MAX_SAFE_INTEGER
      })) as string[]
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async page (
    ids: Iterable<string>,
    options: ChildrenIteratorOptions
  ): Promise<(string | Entry<T>)[]> {
    this.assertConnected()

    try {
      const entries: Entry<T>[] = []
      const now = Date.now()
      for (const id of ids) {
        const entry = await this.readEntry(id, options.withValues)
        if (entry && (options.expired || !this.isExpired(entry, now))) {
          entries.push(entry)
        }
      }

      const start = options.offset ?? 0
      return entries
        .sort((a, b): number => a.updatedAt - b.updatedAt)
        .slice(start, start + (options.batchSize ?? Infinity))
        .map((entry): string | Entry<T> => (options.withValues ? entry : entry.id))
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected override async publish (event: CacheEvent): Promise<void> {
    this.assertConnected()

    await super.publish(event)
    if (event.type === 'expire') {
      return
    }

    try {
      validateName(event.id, 'id')
      await this.#client!.publish(`${this.#prefix}events`, encodeEvent(this.id, event))
    } catch (cause) {
      throw this.commandError(cause)
    }
  }

  protected async createClient (): Promise<Client> {
    const driver = await import('iovalkey').catch((cause): never => {
      if (cause.code === 'ERR_MODULE_NOT_FOUND') {
        throw new MemoriaError('Install iovalkey to use ValkeyProvider.', 'MEMORIA_MISSING_DEPENDENCY', cause)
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
      const onEnd = this.onConnectionEnd.bind(this, ready)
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
          // Managed servers may deny COMMAND INFO while permitting HSETEX itself.
          try {
            const [command] = (await node.call('COMMAND', 'INFO', 'HSETEX')) as unknown[]
            if (!command) {
              throw new MemoriaError('HSETEX requires Valkey 9+ or Redis 8+.', 'MEMORIA_STORAGE_ERROR')
            }
          } catch (cause) {
            if (!(cause instanceof Error) || !cause.message.startsWith('NOPERM')) {
              throw cause
            }
          }
        })
      )
      await this.syncSubscriptions(client instanceof driver.Cluster ? client.nodes('master') : [client])
      if (client instanceof driver.Cluster) {
        client.on('refresh', this.onClusterRefresh.bind(this, client))
      }
      return client
    } catch (cause) {
      try {
        this.disconnect()
      } catch (error) {
        process.emitWarning(error)
      }
      throw cause
    }
  }

  protected onConnectionEnd (ready: PromiseWithResolvers<void>): void {
    ready.reject(new MemoriaError('The Valkey connection ended before it was ready.', 'MEMORIA_STORAGE_ERROR'))
  }

  protected async onClusterRefresh (client: Cluster): Promise<void> {
    if (this.#client !== client) {
      return
    }

    try {
      await this.syncSubscriptions(client.nodes('master'))
    } catch (error) {
      process.emitWarning(error)
    }
  }

  protected disconnect (): void {
    const client = this.#client
    this.#client = undefined

    const connections: Client[] = [...this.#subscriptions.values()].map((subscription): Redis => subscription.client)
    this.#subscriptions.clear()
    this.#nativeTracking = undefined
    this.receive({ type: 'invalidate', id: null })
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
      throw new AggregateError(failures, 'Multiple Valkey connections could not be closed.')
    }
  }

  protected override async closeResources (): Promise<void> {
    await super.closeResources()
    await this.#connectPromise?.catch((): void => {})
    this.#connectPromise = undefined
    this.disconnect()
  }

  protected async syncSubscriptions (nodes: Redis[]): Promise<void> {
    // Classic pub/sub spans the cluster, but RESP2 tracking redirects are node-local.
    for (const [node, subscription] of this.#subscriptions) {
      if (!nodes.includes(node)) {
        this.#subscriptions.delete(node)
        subscription.client.disconnect()
        this.receive({ type: 'invalidate', id: null })
      }
    }

    await Promise.all(
      nodes.map((node): Promise<void> => this.#subscriptions.get(node)?.ready ?? this.attachSubscription(node))
    )
  }

  protected async attachSubscription (node: Redis): Promise<void> {
    // A subscriber must reconnect independently of its primary and obtain a new redirect ID.
    const client = node.duplicate({
      lazyConnect: true,
      autoResubscribe: false,
      retryStrategy: node.options.retryStrategy ?? this.subscriptionRetryDelay.bind(this)
    })
    const first = Promise.withResolvers<void>()
    const subscription: Subscription = { client, ready: first.promise, active: false }
    this.#subscriptions.set(node, subscription)

    client.on('messageBuffer', this.onSubscriptionMessage.bind(this, node, subscription))
    client.on('close', this.onSubscriptionClose.bind(this, node, subscription))
    client.once('end', this.onSubscriptionEnd.bind(this, first))
    client.on('ready', this.onSubscriptionReady.bind(this, node, subscription, first))

    client.connect().catch(first.reject)
    await first.promise
  }

  protected subscriptionRetryDelay (attempt: number): number {
    return Math.min(attempt * 50, 2000)
  }

  protected onSubscriptionMessage (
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
        this.receive({ type: 'invalidate', id: null })
        return
      }

      for (const key of payload) {
        const id = entryId(this.#prefix, key.toString())
        if (id !== undefined) {
          this.receive({ type: 'invalidate', id })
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
      this.receive(event)
    }
  }

  protected onSubscriptionClose (node: Redis, subscription: Subscription): void {
    subscription.active = false
    if (this.#subscriptions.get(node) === subscription) {
      this.receive({ type: 'invalidate', id: null })
    }
  }

  protected onSubscriptionEnd (first: PromiseWithResolvers<void>): void {
    first.reject(new MemoriaError('The Valkey subscription ended.', 'MEMORIA_STORAGE_ERROR'))
  }

  protected async onSubscriptionReady (
    node: Redis,
    subscription: Subscription,
    first: PromiseWithResolvers<void>
  ): Promise<void> {
    const { client } = subscription
    try {
      await this.configureSubscription(client)
      if (this.#subscriptions.get(node) !== subscription) {
        return
      }

      subscription.active = true
      // A reconnect could have missed invalidations while the subscriber was down.
      this.receive({ type: 'invalidate', id: null })
      first.resolve()
    } catch (error) {
      first.reject(error)
      if (this.#subscriptions.get(node) === subscription) {
        client.disconnect(true)
      }
    }
  }

  protected async configureSubscription (client: Redis): Promise<void> {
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
          await client.call('CLIENT', 'TRACKING', 'OFF')
          throw cause
        }
        native = true
      } catch (cause) {
        if (tracking === 'native' || !(cause instanceof Error) || cause.name !== 'ReplyError') {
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

  protected receive (event: ValkeyEvent): void {
    if (event.id === null) {
      this.#pendingLocalUpdates.clear()
      this.clearLocalEntries()
    } else {
      this.#pendingLocalUpdates.delete(event.id)
      this.deleteLocalEntry(event.id)
    }

    // Peer changes are observed locally without republishing them to Valkey.
    if (event.type !== 'invalidate') {
      super.publish(event).catch((error): void => process.emitWarning(error))
    }
  }

  protected remember (entry: Entry<T>): void {
    if (this.canStoreLocalEntry(entry.id)) {
      this.writeLocalEntry(entry)
    }
  }

  protected entryKey (id: string): string {
    validateName(id, 'id')
    return entryKey(this.#prefix, id)
  }

  protected tagKey (tag: string): string {
    return tagKey(this.#prefix, tag)
  }

  protected indexKeys (entry: Entry<T>): string[] {
    return [
      `${this.#prefix}entries`,
      ...entry.tags.map((tag): string => this.tagKey(tag)),
      ...entry.parentIds.map((id): string => childrenKey(this.#prefix, id))
    ]
  }

  protected writeIndexes (client: Client, entry: Entry<T>, at: number | null): unknown[] {
    this.assertConnected()

    const field = entry.id
    const indexes = this.indexKeys(entry)
    if (at !== null && at <= 0) {
      return indexes.map((key): Promise<number> => client.hdel(key, field))
    }
    const args = ['FIELDS', 1, field, entry.updatedAt]
    return indexes.map((key): unknown => {
      const command = new this.#fieldCommand!('hsetex', [key, ...(at === null ? [] : ['PXAT', at]), ...args])
      // The driver predates HSETEX and needs the key to route it to the correct cluster slot.
      command.getKeys = this.commandKeys.bind(this, key)
      return client.sendCommand(command)
    })
  }

  protected commandKeys (key: string): string[] {
    return [key]
  }

  protected async execPipeline (pipeline: ReturnType<Client['pipeline']>): Promise<void> {
    this.assertConnected()

    const results = await pipeline.exec()
    /* c8 ignore next - else */
    for (const [error] of results ?? []) {
      if (error) {
        throw error
      }
    }
  }

  protected commandError (cause: unknown): MemoriaError {
    return cause instanceof MemoriaError
      ? cause
      : new MemoriaError('The Valkey command failed.', 'MEMORIA_STORAGE_ERROR', cause)
  }

  protected assertConnected (): void {
    if (this.status === 'initializing') {
      throw new MemoriaError('The provider is not initialized.', 'MEMORIA_NOT_INITIALIZED')
    }

    // Provider rejects new requests while closing, but keeps the client for requests already accepted.
    if (!this.#client) {
      throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
    }
  }

  protected async readEntry (id: string, withValue = false): Promise<Entry<T> | undefined> {
    this.assertConnected()

    const [storedId, parents, tags, created, updated, stale, expires, bytes] = await this.#client!.hmgetBuffer(
      this.entryKey(id),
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

  protected async listIndexes (groups: string[][], options: IndexListOptions): Promise<(string | Entry<T>)[]> {
    this.assertConnected()

    if (![options.offset, options.limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError('The offset and limit must be non-negative integers.', 'MEMORIA_INVALID_OPTIONS')
    }
    const indexes = new Map<string, Map<string, number>>()
    await Promise.all(
      [...new Set(groups.flat())].map(async (key): Promise<void> => {
        const fields = await this.#client!.hgetall(key)
        indexes.set(
          key,
          new Map(Object.entries(fields).map(([field, time]): [string, number] => [field, Number(time)]))
        )
      })
    )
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
      const batch = ordered.slice(i, i + Math.min(64, skip || options.limit - page.length))
      i += batch.length
      const values = await Promise.all(
        batch.map(async ([id]): Promise<string | Entry<T> | undefined> => {
          const item =
            !skip && options.withValues
              ? await this.readEntry(id, true)
              : (await this.#client!.exists(this.entryKey(id)))
                ? id // eslint-disable-line @stylistic/indent
                : undefined // eslint-disable-line @stylistic/indent
          if (item === undefined) {
            await Promise.all(
              [...indexes]
                .filter(([, ids]): boolean => ids.has(id))
                .map(([key]): Promise<number> => this.#client!.hdel(key, id))
            )
          }
          return item
        })
      )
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
}

export async function createValkeyProvider<T = unknown> (
  options: ValkeyProviderOptions<T>
): Promise<ValkeyProvider<T>> {
  const provider = new ValkeyProvider<T>(options)
  await provider.connect()
  return provider
}
