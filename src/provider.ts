import { Deadlines } from './deadlines.ts'
import { Lifecycle, MemoriaError, closeAll, kClose, kInitialize } from './lifecycle.ts'
import { validateEntryNames, validateName, validateTagFilter } from './names.ts'
import { Protocol } from './protocol.ts'
import type {
  CacheEvent,
  CacheListener,
  ChildrenIteratorOptions,
  Entry,
  GetOptions,
  ProviderOptions,
  SetOptions,
  Storage,
  StorageEvent,
  TagFilter,
  TraversalContext
} from './types.ts'

export const kGet = Symbol('plt.memoria.provider.get')
export const kSet = Symbol('plt.memoria.provider.set')
export const kDelete = Symbol('plt.memoria.provider.delete')
export const kList = Symbol('plt.memoria.provider.list')
export const kListByTags = Symbol('plt.memoria.provider.listByTags')
export const kChildren = Symbol('plt.memoria.provider.children')
export const kLimitValidity = Symbol('plt.memoria.provider.limitValidity')
export const kExtendValidity = Symbol('plt.memoria.provider.extendValidity')
export const kPublish = Symbol('plt.memoria.provider.publish')
export const kHandle = Symbol('plt.memoria.provider.handle')
export const kDispatch = Symbol('plt.memoria.provider.dispatch')
export const kRead = Symbol('plt.memoria.provider.read')
export const kWrite = Symbol('plt.memoria.provider.write')
export const kCreateTraversal = Symbol('plt.memoria.provider.createTraversal')
export const kIsExpired = Symbol('plt.memoria.provider.isExpired')
export const kIndexEntry = Symbol('plt.memoria.provider.indexEntry')
export const kRunStorageOperation = Symbol('plt.memoria.provider.runStorageOperation')
export const kReceive = Symbol('plt.memoria.provider.receive')
export const kRemember = Symbol('plt.memoria.provider.remember')
export const kBound = Symbol('plt.memoria.provider.bound')
export const kForget = Symbol('plt.memoria.provider.forget')
export const kDirectChildren = Symbol('plt.memoria.provider.directChildren')
export const kApplyValidity = Symbol('plt.memoria.provider.applyValidity')
export const kSchedule = Symbol('plt.memoria.provider.schedule')
export const kSweep = Symbol('plt.memoria.provider.sweep')
export const kPage = Symbol('plt.memoria.provider.page')

export interface Request<T = unknown> {
  type: string
  key?: string
  value?: T
  options?: GetOptions & SetOptions & ChildrenIteratorOptions
  tags?: TagFilter
  expiresAt?: number | null
}

type Index = Map<string, Set<string>>

export class Provider<T = unknown> extends Lifecycle {
  #options: ProviderOptions<T>
  #storage?: Storage<T>
  #entries: Map<string, Entry<T>>
  #fills: Map<string, symbol>
  #parents: Index
  #tags: Index
  #listeners: Set<CacheListener>
  #subscribed: boolean
  #timer?: NodeJS.Timeout
  #due: number
  #deadlines: Deadlines

  constructor (options: ProviderOptions<T> = {}) {
    super()

    for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution'] as const) {
      const n = options[key]
      if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) {
        throw new MemoriaError('MEMORIA_INVALID_OPTIONS', undefined, `${key} must be a non-negative safe integer`)
      }
    }

    this.#options = { ...options }
    this.#storage = options.storage
    this.#entries = new Map()
    this.#fills = new Map()
    this.#parents = new Map()
    this.#tags = new Map()
    this.#listeners = new Set()
    this.#subscribed = false
    this.#due = Infinity
    this.#deadlines = new Deadlines()
  }

  subscribe (listener: CacheListener) {
    this.check()
    this.#listeners.add(listener)
    return () => {
      this.#listeners.delete(listener)
    }
  }

  async [kInitialize] () {
    const storage = this.#storage
    if (storage) {
      // Subscribe before initialization so the local copy cannot miss an invalidation.
      if (!this.#subscribed) {
        await this[kRunStorageOperation](() => storage.subscribe(event => this[kReceive](event)))
        this.#subscribed = true
      }

      if (!storage.initialized) {
        await this[kRunStorageOperation](() => storage.initialize())
      }
    }
  }

  async [kClose] () {
    clearTimeout(this.#timer)
    this.#deadlines = new Deadlines()
    this.#listeners.clear()
    this.#entries.clear()
    this.#tags.clear()
    this.#parents.clear()

    await closeAll(() => this.#storage?.close())
  }

  async [kPublish] (event: CacheEvent) {
    for (const listener of this.#listeners) {
      listener(event)
    }
    if (this.#storage) {
      await this[kRunStorageOperation](() => this.#storage!.publish(event))
    }
  }

  async [kRead] (id: string, withValue = false) {
    validateName(id, 'id')
    let entry = this.#entries.get(id)
    if (this.#storage && !entry) {
      if (!withValue) {
        return this[kRunStorageOperation](() => this.#storage!.get(id, { withValue }))
      }

      // Only an outstanding fill needs a token. A notification revokes it even
      // when the entry is not cached yet; the in-flight caller still gets its snapshot.
      const token = Symbol(id)
      this.#fills.set(id, token)
      try {
        entry = await this[kRunStorageOperation](() => this.#storage!.get(id, { withValue }))
        if (entry && this.#fills.get(id) === token) {
          this[kRemember](entry)
        }
      } finally {
        if (this.#fills.get(id) === token) {
          this.#fills.delete(id)
        }
      }
    }

    return entry
  }

  async [kGet] (id: string, options: GetOptions) {
    const entry = await this[kRead](id, true)
    const now = Date.now()
    if (
      !entry ||
      this[kIsExpired](entry, now) ||
      (!options.allowStale && entry.staleAt !== null && entry.staleAt <= now)
    ) {
      return undefined
    }

    // Share the value, but keep callers from changing the metadata used by the indexes.
    return { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] }
  }

  async [kWrite] (entry: Entry<T>) {
    if (this.#storage) {
      const token = Symbol(entry.id)
      this.#fills.set(entry.id, token)
      try {
        await this[kRunStorageOperation](() => this.#storage!.set(entry))
        if (this.#fills.get(entry.id) === token) {
          this[kRemember](entry)
        } else {
          // A competing fill or invalidation won the race. Reload on the next read.
          this.#entries.delete(entry.id)
        }
      } finally {
        this.#fills.delete(entry.id)
      }
    } else {
      // Expired entries can still occupy slots until the cleanup timer fires.
      if (!this.#entries.has(entry.id) && this.#entries.size >= (this.#options.maxEntries ?? Infinity)) {
        await this[kSweep](Infinity)
        /* c8 ignore next - else */
        if (this.#entries.size >= (this.#options.maxEntries ?? Infinity)) {
          throw new MemoriaError('MEMORIA_FULL')
        }
      }

      const previous = this.#entries.get(entry.id)
      if (previous) {
        this[kForget](previous)
      }

      this.#entries.set(entry.id, entry)
      this[kIndexEntry](this.#parents, entry.parentIds, entry.id, true)
      this[kIndexEntry](this.#tags, entry.tags, entry.id, true)
      this.#deadlines.set(entry.id, entry.expiresAt)
      this[kSchedule]()
    }
  }

  async [kSet] (id: string, value: T, options: SetOptions, source = this.id) {
    // Reject invalid names before a rewrite can delete the old entry or its descendants.
    validateEntryNames(id, options)
    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const stale = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, stale].every(n => Number.isSafeInteger(n) && n >= 0)) {
      throw new MemoriaError('MEMORIA_INVALID_OPTIONS')
    }

    // Keep the original creation time, but invalidate everything derived from the old value.
    const old = await this[kRead](id)
    if (old) {
      await this[kDelete](id, this[kCreateTraversal](id, 'replace', source))
    }

    const now = Date.now()
    const parentIds = [...new Set(options.parentIds)].filter(parent => parent !== id)
    const expiresAt = await this[kBound](parentIds, ttl ? now + ttl + stale : null)
    await this[kWrite]({
      id,
      value,
      parentIds,
      tags: [...new Set(options.tags)],
      createdAt: old?.createdAt ?? now,
      updatedAt: now,
      staleAt: ttl ? now + ttl : null,
      expiresAt
    })
    await this[kPublish]({ type: old ? 'update' : 'create', id, source })

    // A virtual parent can acquire a finite expiration after its children were written.
    if (!old && expiresAt !== null) {
      const context = this[kCreateTraversal](id, 'limit', source)
      context.visited.add(id)
      for (const child of await this[kDirectChildren](id)) {
        await this[kLimitValidity](child, expiresAt, context)
      }
    }
  }

  async [kDelete] (id: string, context: TraversalContext): Promise<void> {
    validateName(id, 'id')
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)

    // Walk even when the parent has no entry. Expiration is per entry and never cascades.
    if (context.reason !== 'expire') {
      for (const child of await this[kDirectChildren](id)) {
        await this[kDelete](child, context)
      }
    }

    const entry = await this[kRead](id)
    if (!entry || (context.reason === 'expire' && !this[kIsExpired](entry, Date.now()))) {
      return
    }
    if (this.#storage) {
      await this[kRunStorageOperation](() => this.#storage!.delete(id))
    }
    this[kForget](entry)

    // The replacement target gets an update event; only its descendants get delete events.
    if (context.reason !== 'replace' || context.target !== id) {
      await this[kPublish]({
        type: context.reason === 'expire' ? 'expire' : 'delete',
        id,
        source: context.source ?? this.id
      })
    }
  }

  async [kLimitValidity] (id: string, expiresAt: number, context: TraversalContext): Promise<void> {
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)

    // If the entry already meets the bound, so do its descendants.
    const entry = await this[kRead](id)
    if (!entry || (entry.expiresAt ?? Infinity) <= expiresAt) {
      return
    }

    await this[kApplyValidity](entry, expiresAt, context.source ?? this.id)
    for (const child of await this[kDirectChildren](id)) {
      await this[kLimitValidity](child, expiresAt, context)
    }
  }

  async [kExtendValidity] (id: string, requested: number | null, source = this.id) {
    const entry = await this[kRead](id)
    if (!entry) {
      return
    }
    const bound = await this[kBound](entry.parentIds, requested)
    if ((bound ?? Infinity) > (entry.expiresAt ?? Infinity)) {
      await this[kApplyValidity](entry, bound, source)
    }
  }

  async [kList] (options: ChildrenIteratorOptions) {
    if (this.#storage) {
      return this[kRunStorageOperation](() =>
        this.#storage!.list({
          ...options,
          offset: options.offset ?? 0,
          limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
        }))
    }

    return this[kPage](this.#entries.keys(), options)
  }

  async [kListByTags] (tags: TagFilter, options: ChildrenIteratorOptions) {
    validateTagFilter(tags)
    if (this.#storage) {
      return this[kRunStorageOperation](() =>
        this.#storage!.listByTags(tags, {
          ...options,
          offset: options.offset ?? 0,
          limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
        }))
    }

    // Intersect tags within each group, then take the union of the groups.
    const ids = new Set<string>()
    for (const group of tags) {
      const keys = typeof group === 'string' ? [group] : group
      if (keys.length) {
        for (const id of this.#tags.get(keys[0]) ?? []) {
          if (keys.every(key => this.#tags.get(key)?.has(id))) {
            ids.add(id)
          }
        }
      }
    }
    return this[kPage](ids, options)
  }

  async [kChildren] (id: string, options: ChildrenIteratorOptions, context: TraversalContext) {
    validateName(id, 'id')
    if (this.#storage && !options.recursive) {
      return this[kRunStorageOperation](() =>
        this.#storage!.children(id, {
          ...options,
          offset: options.offset ?? 0,
          limit: options.batchSize ?? Number.MAX_SAFE_INTEGER
        }))
    }

    const result: (string | Entry<T>)[] = []
    let level = [id]
    context.visited.add(id)
    const start = options.offset ?? 0
    const end = start + (options.batchSize ?? Infinity)

    // Sort each level separately so direct children precede grandchildren on every page.
    while (level.length && result.length < end) {
      const ids: string[] = []
      for (const parent of level) {
        for (const child of await this[kDirectChildren](parent)) {
          if (!context.visited.has(child)) {
            ids.push(child)
            context.visited.add(child)
          }
        }
      }

      if (this.#storage) {
        const entries: Entry<T>[] = []
        for (const child of ids) {
          const entry = await this[kRead](child, options.withValues)
          if (entry && (options.expired || !this[kIsExpired](entry, Date.now()))) {
            entries.push(entry)
          }
        }
        for (const entry of entries.sort((a, b) => a.updatedAt - b.updatedAt)) {
          result.push(options.withValues ? entry : entry.id)
        }
      } else {
        for (const item of this[kPage](ids, { ...options, offset: 0, batchSize: undefined })) {
          result.push(item)
        }
      }

      level = options.recursive ? ids : []
    }

    return result.slice(start, end)
  }

  [kDispatch] (message: Request<T>, peer: string) {
    return this.run(() => this[kHandle](message, peer))
  }

  async [kHandle] (message: Request<T>, peer: string): Promise<unknown> {
    const key = message.key!
    const options = message.options ?? {}
    switch (message.type) {
      case Protocol.GET:
        return this[kGet](key, options)
      case Protocol.SET:
        return this[kSet](key, message.value as T, options, peer)
      case Protocol.DELETE:
        return this[kDelete](key, this[kCreateTraversal](key, 'delete', peer))
      case Protocol.UPDATE_VALIDITY: {
        const requested = message.expiresAt ?? null
        if (requested !== null && !Number.isSafeInteger(requested)) {
          throw new MemoriaError('MEMORIA_INVALID_OPTIONS')
        }
        const entry = await this[kRead](key)
        if (requested !== null && requested < (entry?.expiresAt ?? Infinity)) {
          return this[kLimitValidity](key, requested, this[kCreateTraversal](key, 'limit', peer))
        }
        return this[kExtendValidity](key, requested, peer)
      }
      case Protocol.LIST:
        return this[kList](options)
      case Protocol.LIST_BY_TAGS:
        return this[kListByTags](message.tags!, options)
      case Protocol.CHILDREN:
        return this[kChildren](key, options, this[kCreateTraversal](key, 'children', peer))
      default:
        throw new MemoriaError('MEMORIA_UNKNOWN_MESSAGE')
    }
  }

  [kCreateTraversal] (target: string, reason: TraversalContext['reason'], source: string): TraversalContext {
    return { visited: new Set(), target, reason, source }
  }

  [kIsExpired] (entry: Entry<T>, now: number) {
    return entry.expiresAt !== null && entry.expiresAt <= now
  }

  [kIndexEntry] (index: Index, keys: string[], id: string, add: boolean) {
    for (const key of keys) {
      const ids = index.get(key)
      if (add) {
        if (ids) {
          ids.add(id)
        } else {
          index.set(key, new Set([id]))
        }
      } else if (ids) {
        ids.delete(id)
        if (!ids.size) {
          index.delete(key)
        }
      }
    }
  }

  async [kRunStorageOperation]<R> (operation: () => R | Promise<R>): Promise<R> {
    try {
      return await operation()
    } catch (cause) {
      if (
        cause instanceof MemoriaError &&
        ['MEMORIA_STORAGE_ERROR', 'MEMORIA_MISSING_DEPENDENCY', 'MEMORIA_SERIALIZATION_FAILED'].includes(cause.code)
      ) {
        throw cause
      }
      throw new MemoriaError('MEMORIA_STORAGE_ERROR', cause)
    }
  }

  [kReceive] (event: StorageEvent) {
    if (event.id === null) {
      this.#fills.clear()
      this.#entries.clear()
    } else {
      this.#fills.delete(event.id)
      this.#entries.delete(event.id)
    }

    // Only the originating provider walks descendants. Peers just discard their copies.
    if (event.type !== 'invalidate') {
      for (const listener of this.#listeners) {
        listener(event)
      }
    }
  }

  [kRemember] (entry: Entry<T>) {
    if (!this.#entries.has(entry.id) && this.#entries.size >= (this.#options.maxEntries ?? Infinity)) {
      return
    }
    this.#entries.set(entry.id, entry)
  }

  async [kBound] (parents: string[], requested: number | null) {
    let bound = requested
    for (const id of parents) {
      const parent = await this[kRead](id)
      if (parent?.expiresAt != null) {
        bound = Math.min(bound ?? Infinity, parent.expiresAt)
      }
    }
    return bound
  }

  [kForget] (entry: Entry<T>) {
    this.#fills.delete(entry.id)
    this.#entries.delete(entry.id)
    this[kIndexEntry](this.#parents, entry.parentIds, entry.id, false)
    this[kIndexEntry](this.#tags, entry.tags, entry.id, false)
    this.#deadlines.set(entry.id, null)
    this[kSchedule]()
  }

  async [kDirectChildren] (id: string): Promise<string[]> {
    if (this.#storage) {
      return (await this[kRunStorageOperation](() =>
        this.#storage!.children(id, { offset: 0, limit: Number.MAX_SAFE_INTEGER }))) as string[]
    }

    return [...(this.#parents.get(id) ?? [])]
  }

  async [kApplyValidity] (entry: Entry<T>, expiresAt: number | null, source: string) {
    if (this.#storage) {
      await this[kRunStorageOperation](() => this.#storage!.updateValidity(entry.id, expiresAt))
      // A concurrent fill may have read the previous deadline.
      this.#fills.delete(entry.id)
      this.#entries.delete(entry.id)
    } else if (this.#entries.has(entry.id)) {
      this.#deadlines.set(entry.id, expiresAt)
      this[kSchedule]()
    }

    const local = this.#entries.get(entry.id)
    if (local) {
      local.expiresAt = expiresAt
    }
    await this[kPublish]({ type: 'updateValidity', id: entry.id, source })
  }

  [kSchedule] () {
    const expiration = this.#deadlines.first?.at ?? Infinity
    if (expiration === this.#due) {
      return
    }

    clearTimeout(this.#timer)
    this.#due = expiration
    if (expiration === Infinity) {
      return
    }

    // Round up so entries in the same interval share a timer without expiring early.
    const resolution = this.#options.expirationResolution || 1
    const delay = Math.ceil(expiration / resolution) * resolution - Date.now()
    this.#timer = setTimeout(
      () => {
        this.#due = Infinity
        this.run(() => this[kSweep](128)).catch(error => {
          if (this.initialized) {
            process.emitWarning(error)
          }
        })
      },
      Math.min(Math.max(1, delay), 2 ** 31 - 1)
    ).unref()
  }

  async [kSweep] (limit: number) {
    while (limit-- > 0) {
      const next = this.#deadlines.first
      if (!next || next.at > Date.now()) {
        break
      }
      await this[kDelete](next.id, this[kCreateTraversal](next.id, 'expire', this.id))
    }
    this[kSchedule]()
  }

  [kPage] (ids: Iterable<string>, options: ChildrenIteratorOptions): (string | Entry<T>)[] {
    const now = Date.now()
    const entries = Array.from(ids, id => this.#entries.get(id)!).filter(
      entry => entry && (options.expired || !this[kIsExpired](entry, now))
    )
    entries.sort((a, b) => a.updatedAt - b.updatedAt)

    const start = options.offset ?? 0
    return entries
      .slice(start, start + (options.batchSize ?? Infinity))
      .map(entry =>
        options.withValues ? { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] } : entry.id)
  }
}
