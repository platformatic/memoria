import { Heap } from 'mnemonist'
import { randomUUID } from 'node:crypto'
import { EventEmitter } from 'node:events'
import { setImmediate } from 'node:timers/promises'
import { NamespacedCache, tagFor, type TaggedListOptions } from './namespace.ts'
import { validateSchema, validateValue } from './schema.ts'
import { isPublicTag, MemoriaError, validateEntryNames, validateName, validateTagFilter } from './shared.ts'
import type {
  BaseListOptions,
  Cache,
  ChildrenIteratorOptions,
  ChildrenOptions,
  CloseListener,
  Deadline,
  Entry,
  GetOptions,
  IteratorOptions,
  LifecycleStatus,
  ListItem,
  MemoryCacheInfo,
  MemoryCacheOptions,
  NamespaceDefaults,
  SetOptions,
  TagFilter,
  TraversalContext,
  Unsubscribe
} from './types.ts'

type Index = Map<string, Set<string>>

function compare (left: Deadline, right: Deadline): number {
  return left.at - right.at
}

/* The heap orders deadlines by time. The map identifies the one live record for each key. */
export class Deadlines {
  #heap: Heap<Deadline>
  #current: Map<string, Deadline>

  constructor () {
    this.#heap = new Heap(compare)
    this.#current = new Map()
  }

  /* Peeks at the earliest live deadline without consuming it, or returns undefined if none remain. */
  get first (): Deadline | undefined {
    // Compare by identity: even a renewal for the same timestamp supersedes the old record.
    let first = this.#heap.peek()
    while (first && this.#current.get(first.id) !== first) {
      this.#heap.pop()
      first = this.#heap.peek()
    }

    return first
  }

  /* Schedules or renews a deadline. Passing null cancels it by dropping its live record from the map. */
  set (id: string, at: number | null): void {
    if (at === null) {
      this.#current.delete(id)
    } else {
      const deadline = { id, at }
      this.#current.set(id, deadline)
      this.#heap.push(deadline)
    }

    // Rebuild from live records when stale ones outnumber them, even if none have reached the front.
    if (this.#heap.size > 2 * this.#current.size) {
      this.#heap = Heap.from(this.#current.values(), compare)
    }
  }
}

const registry = new Map<string, WeakRef<MemoryCache>>()
const cleanup = new FinalizationRegistry<string>(registry.delete.bind(registry))

export class MemoryCache<T = unknown> implements Cache<T> {
  #id: string
  #lifecycleStatus: LifecycleStatus
  #events: EventEmitter
  #closeError?: Error
  #closePromise?: Promise<void>
  #requests: Set<Promise<unknown>>
  #options: MemoryCacheOptions<T>
  #entries: Map<string, Entry<T>>
  #parents: Index
  #tags: Index
  #timer?: NodeJS.Timeout
  #expirationCallback: () => Promise<void>
  #due: number
  #deadlines: Deadlines

  constructor (options: MemoryCacheOptions<T> = {}) {
    validateSchema(options.schema)
    for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution'] as const) {
      const n = options[key]
      if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    this.#id = randomUUID()
    this.#lifecycleStatus = 'ready'
    this.#requests = new Set()
    this.#options = { ...options }
    this.#entries = new Map()
    this.#parents = new Map()
    this.#tags = new Map()
    this.#events = new EventEmitter({ captureRejections: true })
    this.#due = Infinity
    this.#deadlines = new Deadlines()
    this.#expirationCallback = this.#onExpirationTimer.bind(this)

    if (options.discoverable !== false) {
      registry.set(this.#id, new WeakRef(this))
      cleanup.register(this, this.#id, this)
    }
  }

  async listCaches (): Promise<MemoryCacheInfo[]> {
    this.#assertReady()
    const now = Date.now()
    return Array.from(registry.values(), ref => ref.deref())
      .filter(cache => cache !== undefined)
      .map(cache => cache.#info(now))
  }

  async pruneEmptyCaches (): Promise<string[]> {
    this.#assertReady()
    const now = Date.now()
    const removed: string[] = []

    // Drop discovery records, not live cache instances or their expired entries.
    for (const [id, ref] of registry) {
      const cache = ref.deref()
      if (!cache || cache.#info(now).size === 0) {
        registry.delete(id)
        removed.push(id)
      }
    }
    return removed
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#lifecycleStatus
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
    const finishRequest = this.#createRequest()

    try {
      return await this.#get(key, options ?? {})
    } finally {
      finishRequest()
    }
  }

  async set (key: string, value: T, options?: SetOptions): Promise<void> {
    const finishRequest = this.#createRequest()

    try {
      await this.#set(key, value, options ?? {})
    } finally {
      finishRequest()
    }
  }

  async delete (key: string): Promise<void> {
    const finishRequest = this.#createRequest()

    try {
      await this.#delete(key, this.#createTraversal(key, 'delete', this.id))
    } finally {
      finishRequest()
    }
  }

  async deleteByTags (tags: TagFilter, internalTag?: string): Promise<void> {
    const finishRequest = this.#createRequest()

    try {
      // Collect IDs before deletion changes the indexes. Matches can share descendants.
      const ids = await this.#listByTags(tags, { internalTag, offset: 0, batchSize: Number.MAX_SAFE_INTEGER }) as string[]
      let context: TraversalContext | undefined
      for (const id of ids) {
        context ??= this.#createTraversal(id, 'delete', this.id)
        await this.#delete(id, context)
      }
    } finally {
      finishRequest()
    }
  }

  async updateValidity (key: string, expiresAt: number | null): Promise<void> {
    const finishRequest = this.#createRequest()

    try {
      if (expiresAt !== null && !Number.isSafeInteger(expiresAt)) {
        throw new MemoriaError('The value of expiresAt must be null or a safe integer.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entry = await this.#read(key)
      if (expiresAt !== null && expiresAt < (entry?.expiresAt ?? Infinity)) {
        await this.#limitValidity(key, expiresAt, this.#createTraversal(key, 'limit', this.id))
      } else {
        await this.#extendValidity(key, expiresAt)
      }
    } finally {
      finishRequest()
    }
  }

  async getMetadata (key: string, options?: GetOptions): Promise<unknown> {
    this.#assertReady()
    validateName(key, 'id')
    const entry = this.#readLocalEntry(key)
    const now = Date.now()
    if (
      entry &&
      !this.#isExpired(entry, now) &&
      (options?.allowStale || entry.staleAt === null || entry.staleAt > now)
    ) {
      return entry.metadata
    }
  }

  async updateMetadata (key: string, metadata: unknown): Promise<void> {
    this.#assertReady()
    validateName(key, 'id')
    const entry = this.#readLocalEntry(key)
    if (entry && !this.#isExpired(entry, Date.now())) {
      if (metadata === undefined) {
        delete entry.metadata
      } else {
        entry.metadata = metadata
      }
    }
  }

  async list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    const finishRequest = this.#createRequest()

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entries = await this.#list({ ...options, offset, batchSize: limit })
      return entries as ListItem<T, O>[]
    } finally {
      finishRequest()
    }
  }

  async listByTags<O extends BaseListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    const finishRequest = this.#createRequest()

    try {
      const { offset = 0, limit = Number.MAX_SAFE_INTEGER } = options ?? {}
      if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
        throw new MemoriaError('The offset and limit must be non-negative safe integers.', 'MEMORIA_INVALID_OPTIONS')
      }

      const entries = await this.#listByTags(tags, { ...options, offset, batchSize: limit })
      return entries as ListItem<T, O>[]
    } finally {
      finishRequest()
    }
  }

  async children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]> {
    const finishRequest = this.#createRequest()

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
      finishRequest()
    }
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#list({ ...options, offset, batchSize: limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#listByTags(tags, { ...options, offset, batchSize: limit }) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#children(
          key,
          { ...options, offset, batchSize: limit },
          this.#createTraversal(key, 'children', this.id)
        ) as Promise<ListItem<T, O>[]>,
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

  [Symbol.asyncDispose] (): Promise<void> {
    return this.close()
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#lifecycleStatus = 'closing'
      registry.delete(this.#id)
      cleanup.unregister(this)
      clearTimeout(this.#timer)

      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The cache could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
          throw this.#closeError
        })
        .finally((): void => {
          this.#lifecycleStatus = 'closed'
          try {
            this.#events.emit('close', this.#closeError)
          } finally {
            this.#events.removeAllListeners()
          }
        })
    }

    return this.#closePromise
  }

  #info (now: number): MemoryCacheInfo {
    // Only scan entries when expiration cleanup is behind the earliest deadline.
    let size = this.#entries.size
    if ((this.#deadlines.first?.at ?? Infinity) <= now) {
      for (const entry of this.#entries.values()) {
        if (this.#isExpired(entry, now)) {
          size--
        }
      }
    }
    return { id: this.#id, name: this.#options.name, size }
  }

  async #closeResources (): Promise<void> {
    await Promise.allSettled(this.#requests)

    this.#deadlines = new Deadlines()
    this.#clearLocalEntries()
    this.#tags.clear()
    this.#parents.clear()
  }

  #assertReady (): void {
    if (this.#lifecycleStatus !== 'ready') {
      throw new MemoriaError('The cache is closed.', 'MEMORIA_CLOSED')
    }
  }

  // Local entry helpers do not update indexes, deadlines, or a remote backend.
  #readLocalEntry (id: string): Entry<T> | undefined {
    return this.#entries.get(id)
  }

  #canStoreLocalEntry (id: string): boolean {
    return this.#entries.has(id) || this.#entries.size < (this.#options.maxEntries ?? Infinity)
  }

  #writeLocalEntry (entry: Entry<T>): void {
    this.#entries.set(entry.id, entry)

    // A successful write makes a pruned cache discoverable again, unless it is closing.
    if (this.#options.discoverable !== false && this.#lifecycleStatus === 'ready' && !registry.has(this.#id)) {
      registry.set(this.#id, new WeakRef(this))
    }
  }

  #deleteLocalEntry (id: string): void {
    this.#entries.delete(id)
  }

  #clearLocalEntries (): void {
    this.#entries.clear()
  }

  async #read (id: string, withValue = false): Promise<Entry<T> | undefined> {
    validateName(id, 'id')
    const entry = this.#readLocalEntry(id)
    if (entry && withValue && this.#options.schema) {
      return { ...entry, value: await validateValue(this.#options.schema, entry.value) }
    }
    return entry
  }

  async #get (id: string, options: GetOptions): Promise<Entry<T> | undefined> {
    const entry = await this.#read(id, true)
    const now = Date.now()
    if (
      !entry ||
      this.#isExpired(entry, now) ||
      (!options.allowStale && entry.staleAt !== null && entry.staleAt <= now)
    ) {
      return undefined
    }

    // Share the value, but keep callers from changing the metadata used by the indexes.
    return { ...entry, tags: entry.tags.filter(isPublicTag), parentIds: [...entry.parentIds] }
  }

  async #write (entry: Entry<T>): Promise<void> {
    // Expired entries can still occupy slots until the cleanup timer fires.
    if (!this.#canStoreLocalEntry(entry.id)) {
      await this.#sweep(Infinity)
      /* c8 ignore next - else */
      if (this.#entries.size >= (this.#options.maxEntries ?? Infinity)) {
        throw new MemoriaError('The cache has reached its maximum number of entries.', 'MEMORIA_FULL')
      }
    }

    const previous = this.#readLocalEntry(entry.id)
    if (previous) {
      await this.#forget(previous)
    }

    this.#writeLocalEntry(entry)
    this.#indexEntry(this.#parents, entry.parentIds, entry.id, true)
    this.#indexEntry(this.#tags, entry.tags, entry.id, true)
    this.#deadlines.set(entry.id, entry.expiresAt)
    this.#schedule()
  }

  async #set (id: string, value: T, options: SetOptions, source = this.id): Promise<void> {
    // Reject invalid names before a rewrite can delete the old entry or its descendants.
    validateEntryNames(id, options)
    const internalTag = tagFor(id, options, this.#options.namespace?.mapper)
    const tags = [...new Set(options.tags)]
    if (internalTag) {
      tags.push(internalTag)
    }

    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const stale = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, stale].every((n): boolean => Number.isSafeInteger(n) && n >= 0)) {
      throw new MemoriaError(
        'The ttl and staleTtl options must be non-negative safe integers.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Validate before a rejected replacement can invalidate the existing dependency graph.
    if (this.#options.schema) {
      value = await validateValue(this.#options.schema, value)
    }

    // Keep the original creation time, but invalidate everything derived from the old value.
    const old = await this.#read(id)
    if (old) {
      await this.#delete(id, this.#createTraversal(id, 'replace', source))
    }

    const now = Date.now()
    const parentIds = [...new Set(options.parentIds)].filter((parent): boolean => parent !== id)
    const expiresAt = await this.#bound(parentIds, ttl ? now + ttl + stale : null)
    await this.#write({
      id,
      value,
      parentIds,
      tags,
      ...(options.metadata === undefined ? {} : { metadata: options.metadata }),
      createdAt: old?.createdAt ?? now,
      updatedAt: now,
      staleAt: ttl ? now + ttl : null,
      expiresAt
    })

    // A virtual parent can acquire a finite expiration after its children were written.
    if (!old && expiresAt !== null) {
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

    // Let timers and other requests run during large root selections and cascades.
    context.processed = (context.processed ?? 0) + 1
    if (context.processed % 128 === 0) {
      await setImmediate()
    }

    // Walk even when the parent has no entry. Expiration is per entry and never cascades.
    if (context.reason !== 'expire') {
      for (const child of await this.#directChildren(id)) {
        await this.#delete(child, context)
      }
    }

    const entry = await this.#read(id)
    if (!entry || (context.reason === 'expire' && !this.#isExpired(entry, Date.now()))) {
      return
    }
    await this.#forget(entry)
  }

  async #limitValidity (id: string, expiresAt: number, context: TraversalContext): Promise<void> {
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)

    // If the entry already meets the bound, so do its descendants.
    const entry = await this.#read(id)
    if (!entry || (entry.expiresAt ?? Infinity) <= expiresAt) {
      return
    }

    this.#applyValidity(entry, expiresAt)
    for (const child of await this.#directChildren(id)) {
      await this.#limitValidity(child, expiresAt, context)
    }
  }

  async #extendValidity (id: string, requested: number | null): Promise<void> {
    const entry = await this.#read(id)
    if (!entry) {
      return
    }
    const bound = await this.#bound(entry.parentIds, requested)
    if ((bound ?? Infinity) > (entry.expiresAt ?? Infinity)) {
      this.#applyValidity(entry, bound)
    }
  }

  async #list (options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    return this.#page(this.#entries.keys(), options)
  }

  async #listByTags (tags: TagFilter, options: TaggedListOptions): Promise<(string | Entry<T>)[]> {
    validateTagFilter(tags, options.internalTag)

    // Intersect tags within each group, then take the union of the groups.
    const ids = new Set<string>()
    for (const group of tags) {
      const keys = typeof group === 'string' ? [group] : group
      if (keys.length) {
        for (const id of this.#tags.get(keys[0]) ?? []) {
          if (keys.every((key): boolean | undefined => this.#tags.get(key)?.has(id))) {
            ids.add(id)
          }
        }
      }
    }
    return this.#page(ids, options)
  }

  async #children (id: string, options: TaggedListOptions, context: TraversalContext): Promise<(string | Entry<T>)[]> {
    validateName(id, 'id')

    const result: (string | Entry<T>)[] = []
    let level = [id]
    context.visited.add(id)
    /* c8 ignore next - else */
    const start = options.offset ?? 0
    /* c8 ignore next - else */
    const end = start + (options.batchSize ?? Infinity)

    // Sort each level separately so direct children precede grandchildren on every page.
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

      // Traverse every child, but paginate only those visible in this view.
      const tag = options.internalTag
      const visible = tag ? ids.filter(child => this.#tags.get(tag)?.has(child)) : ids
      for (const item of await this.#page(visible, { ...options, offset: 0, batchSize: undefined })) {
        result.push(item)
      }

      level = options.recursive ? ids : []
    }

    return result.slice(start, end)
  }

  #createTraversal (target: string, reason: TraversalContext['reason'], source: string): TraversalContext {
    return { visited: new Set(), target, reason, source }
  }

  #isExpired (entry: Entry<T>, now: number): boolean {
    return entry.expiresAt !== null && entry.expiresAt <= now
  }

  #indexEntry (index: Index, keys: string[], id: string, add: boolean): void {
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

  async #bound (parents: string[], requested: number | null): Promise<number | null> {
    let bound = requested
    for (const id of parents) {
      const parent = await this.#read(id)
      if (parent?.expiresAt != null) {
        bound = Math.min(bound ?? Infinity, parent.expiresAt)
      }
    }
    return bound
  }

  #forget (entry: Entry<T>): void | Promise<void> {
    this.#deleteLocalEntry(entry.id)
    this.#indexEntry(this.#parents, entry.parentIds, entry.id, false)
    this.#indexEntry(this.#tags, entry.tags, entry.id, false)
    this.#deadlines.set(entry.id, null)
    this.#schedule()
  }

  async #directChildren (id: string): Promise<string[]> {
    return [...(this.#parents.get(id) ?? [])]
  }

  #applyValidity (entry: Entry<T>, expiresAt: number | null): void {
    if (this.#entries.has(entry.id)) {
      this.#deadlines.set(entry.id, expiresAt)
      this.#schedule()
    }

    const local = this.#readLocalEntry(entry.id)
    if (local) {
      local.expiresAt = expiresAt
    }
  }

  #schedule (): void {
    if (this.#lifecycleStatus !== 'ready') {
      return
    }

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
    this.#timer = setTimeout(this.#expirationCallback, Math.min(Math.max(1, delay), 2 ** 31 - 1)).unref()
  }

  async #onExpirationTimer (): Promise<void> {
    if (this.#lifecycleStatus !== 'ready') {
      return
    }

    const finishRequest = this.#createRequest()
    try {
      this.#due = Infinity
      await this.#sweep(128)
    } finally {
      finishRequest()
    }
  }

  async #sweep (limit: number): Promise<void> {
    while (limit-- > 0) {
      const next = this.#deadlines.first
      if (!next || next.at > Date.now()) {
        break
      }
      await this.#delete(next.id, this.#createTraversal(next.id, 'expire', this.id))
    }
    this.#schedule()
  }

  async #page (ids: Iterable<string>, options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    const now = Date.now()
    const entries = Array.from(ids, (id): Entry<T> => this.#readLocalEntry(id)!).filter(
      (entry): boolean => entry && (options.expired || !this.#isExpired(entry, now))
    )
    entries.sort((a, b): number => a.updatedAt - b.updatedAt)

    /* c8 ignore next - else */
    const start = options.offset ?? 0
    const page: (string | Entry<T>)[] = []
    for (const entry of entries.slice(start, start + (options.batchSize ?? Infinity))) {
      if (options.withValues) {
        const value = this.#options.schema ? await validateValue(this.#options.schema, entry.value) : entry.value
        page.push({ ...entry, value, tags: entry.tags.filter(isPublicTag), parentIds: [...entry.parentIds] })
      } else {
        page.push(entry.id)
      }
    }
    return page
  }

  #createRequest (): Unsubscribe {
    this.#assertReady()

    const { promise, resolve } = Promise.withResolvers<void>()

    this.#requests.add(promise)

    return this.#finishRequest.bind(this, promise, resolve)
  }

  #finishRequest (promise: Promise<void>, resolve: PromiseWithResolvers<void>['resolve']): void {
    resolve()
    this.#requests.delete(promise)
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

    // Each page is a separate operation; abandoning an iterator leaves no cursor in the cache.
    while (true) {
      const finishRequest = this.#createRequest()
      let items: ListItem<T, O>[]

      try {
        items = await page(offset, batchSize)
      } finally {
        finishRequest()
      }

      // eslint-disable-next-line @stylistic/yield-star-spacing
      yield* items
      if (items.length < batchSize) {
        return
      }
      offset += items.length
    }
  }
}

export function createMemoryCache<T = unknown> (options?: MemoryCacheOptions<T>): Cache<T> {
  return new MemoryCache<T>(options)
}

export function createCache<T = unknown> (options?: MemoryCacheOptions<T>): Cache<T> {
  return new MemoryCache<T>(options)
}
