import type { Cluster, ClusterNode, ClusterOptions, Command, Redis, RedisOptions } from 'iovalkey'
import { deserialize, serialize } from 'node:v8'
import { Lifecycle, MemoriaError, closeAll, kClose, kInitialize } from '../lifecycle.ts'
import { validateEntryNames, validateName, validateTagFilter } from '../names.ts'
import type {
  CacheEvent,
  Entry,
  Storage,
  StorageGetOptions,
  StorageListOptions,
  StorageListener,
  TagFilter
} from '../types.ts'
import { childrenKey, encodeEvent, entryKey, tagKey } from './protocol.ts'
import { ValkeySubscriptions, type Tracking } from './subscriptions.ts'

export interface ValkeySerializer<T> {
  serialize (value: T): Buffer
  deserialize (bytes: Buffer): T
}

export interface ValkeyStorageOptions<T = unknown> {
  prefix: string
  connection?: RedisOptions
  cluster?: ClusterOptions
  nodes?: ClusterNode[]
  tracking?: Tracking
  serializer?: ValkeySerializer<T>
}

const fields = ['id', 'parentIds', 'tags', 'createdAt', 'updatedAt', 'staleAt', 'expiresAt']
type Client = Redis | Cluster

export const kEntryKey = Symbol('plt.memoria.valkey.entryKey')
export const kTagKey = Symbol('plt.memoria.valkey.tagKey')
export const kIndexKeys = Symbol('plt.memoria.valkey.indexKeys')
export const kWriteIndexes = Symbol('plt.memoria.valkey.writeIndexes')
export const kExecPipeline = Symbol('plt.memoria.valkey.execPipeline')
export const kRunCommand = Symbol('plt.memoria.valkey.runCommand')
export const kReadEntry = Symbol('plt.memoria.valkey.readEntry')
export const kListIndexes = Symbol('plt.memoria.valkey.listIndexes')

export class ValkeyStorage<T = unknown> extends Lifecycle implements Storage<T> {
  #options: ValkeyStorageOptions<T>
  #prefix: string
  #serializer: ValkeySerializer<T>
  #listener?: StorageListener
  #client?: Client
  #subscriptions?: ValkeySubscriptions
  #fieldCommand?: typeof Command

  constructor (options: ValkeyStorageOptions<T>) {
    super()
    validateName(options?.prefix, 'prefix')
    if (options.tracking !== undefined && !['auto', 'native', 'pubsub'].includes(options.tracking)) {
      throw new MemoriaError('MEMORIA_INVALID_OPTIONS', undefined, 'tracking must be auto, native or pubsub')
    }
    if (
      (options.cluster && !options.nodes) ||
      options.nodes?.length === 0 ||
      options.connection?.keyPrefix ||
      options.cluster?.redisOptions?.keyPrefix
    ) {
      throw new MemoriaError(
        'MEMORIA_INVALID_OPTIONS',
        undefined,
        'use prefix for key names and supply nodes for cluster mode'
      )
    }
    this.#options = { ...options }
    this.#prefix = `${options.prefix}:v2:`
    this.#serializer = options.serializer ?? { serialize, deserialize }
  }

  subscribe (listener: StorageListener) {
    this.#listener = listener
  }

  get (id: string, options: StorageGetOptions = {}) {
    return this[kRunCommand](() => this[kReadEntry](id, options.withValue))
  }

  set (entry: Entry<T>) {
    return this[kRunCommand](async client => {
      validateEntryNames(entry.id, entry)
      const key = this[kEntryKey](entry.id)
      let bytes: Buffer
      try {
        bytes = this.#serializer.serialize(entry.value)
      } catch (cause) {
        throw new MemoriaError('MEMORIA_SERIALIZATION_FAILED', cause)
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

      // Index keys can belong to different cluster slots. Route each field update independently.
      await Promise.all([this[kExecPipeline](updates), ...this[kWriteIndexes](client, entry, entry.expiresAt)])
    })
  }

  delete (id: string) {
    return this[kRunCommand](async client => {
      const entry = await this[kReadEntry](id)
      if (!entry) {
        return
      }
      await Promise.all(this[kIndexKeys](entry).map(key => client.hdel(key, id)))

      const key = this[kEntryKey](id)
      await Promise.all([client.del(key), client.del(childrenKey(this.#prefix, id))])
    })
  }

  updateValidity (id: string, expiresAt: number | null) {
    return this[kRunCommand](async client => {
      const entry = await this[kReadEntry](id)
      if (!entry) {
        return
      }
      const key = this[kEntryKey](id)
      const updates = client.pipeline()
      if (expiresAt === null) {
        updates.hdel(key, 'expiresAt').persist(key)
      } else {
        updates.hset(key, 'expiresAt', expiresAt).pexpireat(key, expiresAt)
      }
      await Promise.all([this[kExecPipeline](updates), ...this[kWriteIndexes](client, entry, expiresAt)])
    })
  }

  list (options: StorageListOptions) {
    return this[kRunCommand](() => this[kListIndexes]([[`${this.#prefix}entries`]], options))
  }

  listByTags (tags: TagFilter, options: StorageListOptions) {
    return this[kRunCommand](() => {
      validateTagFilter(tags)
      const groups = tags.map(group => (typeof group === 'string' ? [group] : group).map(tag => this[kTagKey](tag)))
      return this[kListIndexes](groups, options)
    })
  }

  children (id: string, options: StorageListOptions) {
    return this[kRunCommand](() => {
      validateName(id, 'id')
      return this[kListIndexes]([[childrenKey(this.#prefix, id)]], options)
    })
  }

  publish (event: CacheEvent) {
    return this[kRunCommand](async client => {
      validateName(event.id, 'id')
      await client.publish(`${this.#prefix}events`, encodeEvent(this.id, event))
    })
  }

  async [kInitialize] () {
    const driver = await import('iovalkey').catch(cause => {
      if (cause.code === 'ERR_MODULE_NOT_FOUND') {
        throw new MemoriaError('MEMORIA_MISSING_DEPENDENCY', cause, 'install iovalkey to use ValkeyStorage')
      }
      throw cause
    })
    // The driver's command table predates HSETEX. Supply its key for cluster routing.
    this.#fieldCommand = class extends driver.Command {
      override getKeys () {
        return [this.args[0] as string]
      }
    }

    const { nodes, connection, cluster, tracking = 'auto' } = this.#options
    const client = nodes
      ? new driver.Cluster(nodes, {
          ...cluster, // eslint-disable-line @stylistic/indent
          redisOptions: { ...connection, ...cluster?.redisOptions }, // eslint-disable-line @stylistic/indent
          lazyConnect: true // eslint-disable-line @stylistic/indent
        }) // eslint-disable-line @stylistic/indent
      : new driver.Redis({ ...connection, lazyConnect: true })
    this.#client = client
    const subscriptions = new ValkeySubscriptions(this.#prefix, this.id, tracking, event => this.#listener?.(event))
    this.#subscriptions = subscriptions

    try {
      // A cluster can reconnect during its first ready check. In iovalkey that
      // reconnect emits ready without settling the original connect() promise.
      const ready = Promise.withResolvers<void>()
      const onEnd = () =>
        ready.reject(new MemoriaError('MEMORIA_STORAGE_ERROR', undefined, 'connection ended before ready'))
      client.once('ready', ready.resolve)
      client.once('end', onEnd)
      try {
        client.connect().catch(ready.reject)
        await ready.promise
      } finally {
        client.off('ready', ready.resolve)
        client.off('end', onEnd)
      }
      const primaries = () => (client instanceof driver.Cluster ? client.nodes('master') : [client])
      await Promise.all(
        primaries().map(async node => {
          // Managed servers may deny COMMAND INFO while permitting HSETEX itself.
          try {
            const [command] = (await node.call('COMMAND', 'INFO', 'HSETEX')) as unknown[]
            if (!command) {
              throw new MemoriaError('MEMORIA_STORAGE_ERROR', undefined, 'HSETEX requires Valkey 9+ or Redis 8+')
            }
          } catch (cause) {
            if (!(cause instanceof Error) || !cause.message.startsWith('NOPERM')) {
              throw cause
            }
          }
        })
      )
      await subscriptions.sync(primaries())
      if (client instanceof driver.Cluster) {
        client.on('refresh', () => {
          if (this.#client === client) {
            subscriptions.sync(primaries()).catch(error => process.emitWarning(error))
          }
        })
      }
    } catch (cause) {
      await this[kClose]()
      if (cause instanceof MemoriaError) {
        throw cause
      }
      throw new MemoriaError('MEMORIA_STORAGE_ERROR', cause)
    }
  }

  async [kClose] () {
    const client = this.#client
    this.#client = undefined
    await closeAll(
      () => this.#subscriptions?.close(),
      () => client?.disconnect()
    )
  }

  [kEntryKey] (id: string) {
    validateName(id, 'id')
    return entryKey(this.#prefix, id)
  }

  [kTagKey] (tag: string) {
    return tagKey(this.#prefix, tag)
  }

  [kIndexKeys] (entry: Entry<T>) {
    return [
      `${this.#prefix}entries`,
      ...entry.tags.map(tag => this[kTagKey](tag)),
      ...entry.parentIds.map(id => childrenKey(this.#prefix, id))
    ]
  }

  [kWriteIndexes] (client: Client, entry: Entry<T>, at: number | null) {
    const field = entry.id
    const indexes = this[kIndexKeys](entry)
    if (at !== null && at <= 0) {
      return indexes.map(key => client.hdel(key, field))
    }
    const args = ['FIELDS', 1, field, entry.updatedAt]
    return indexes.map(key =>
      client.sendCommand(new this.#fieldCommand!('hsetex', [key, ...(at === null ? [] : ['PXAT', at]), ...args])))
  }

  async [kExecPipeline] (pipeline: ReturnType<Client['pipeline']>) {
    const results = await pipeline.exec()
    /* c8 ignore next - else */
    for (const [error] of results ?? []) {
      if (error) {
        throw error
      }
    }
  }

  [kRunCommand]<R> (operation: (client: Client) => Promise<R>) {
    return this.run(async () => {
      try {
        return await operation(this.#client!)
      } catch (cause) {
        if (cause instanceof MemoriaError) {
          throw cause
        }
        throw new MemoriaError('MEMORIA_STORAGE_ERROR', cause)
      }
    })
  }

  async [kReadEntry] (id: string, withValue = false): Promise<Entry<T> | undefined> {
    const [storedId, parents, tags, created, updated, stale, expires, bytes] = await this.#client!.hmgetBuffer(
      this[kEntryKey](id),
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
        throw new MemoriaError('MEMORIA_SERIALIZATION_FAILED', cause)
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

  async [kListIndexes] (groups: string[][], options: StorageListOptions): Promise<(string | Entry<T>)[]> {
    if (![options.offset, options.limit].every(value => Number.isSafeInteger(value) && value >= 0)) {
      throw new MemoriaError('MEMORIA_INVALID_OPTIONS', undefined, 'offset and limit must be non-negative integers')
    }
    const indexes = new Map<string, Map<string, number>>()
    await Promise.all(
      [...new Set(groups.flat())].map(async key => {
        const fields = await this.#client!.hgetall(key)
        indexes.set(key, new Map(Object.entries(fields).map(([field, time]) => [field, Number(time)])))
      })
    )
    const matches = new Map<string, number>()
    for (const group of groups) {
      if (!group.length) {
        continue
      }
      for (const [field, updatedAt] of indexes.get(group[0])!) {
        if (group.every(key => indexes.get(key)!.has(field))) {
          matches.set(field, updatedAt)
        }
      }
    }

    // Validate index references before pagination so orphans never consume a result slot.
    /* c8 ignore next - else */
    const ordered = [...matches].sort(([a, timeA], [b, timeB]) => timeA - timeB || (a < b ? -1 : a > b ? 1 : 0))
    const page: (string | Entry<T>)[] = []
    let skip = options.offset
    for (let i = 0; i < ordered.length && page.length < options.limit;) {
      const batch = ordered.slice(i, i + Math.min(64, skip || options.limit - page.length))
      i += batch.length
      const values = await Promise.all(
        batch.map(async ([id]) => {
          const item =
            !skip && options.withValues
              ? await this[kReadEntry](id, true)
              : (await this.#client!.exists(this[kEntryKey](id)))
                ? id // eslint-disable-line @stylistic/indent
                : undefined // eslint-disable-line @stylistic/indent
          if (item === undefined) {
            await Promise.all([...indexes].filter(([, ids]) => ids.has(id)).map(([key]) => this.#client!.hdel(key, id)))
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
