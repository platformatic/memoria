import { Heap } from 'mnemonist'
import { randomUUID } from 'node:crypto'
import {
  kDispatch,
  MemoriaError,
  Protocol,
  validateEntryNames,
  validateName,
  validateTagFilter,
  type Request
} from './shared.ts'
import type {
  CacheEvent,
  CacheListener,
  ChildrenIteratorOptions,
  Entry,
  GetOptions,
  ProviderOptions,
  SetOptions,
  TagFilter,
  TraversalContext,
  Unsubscribe
} from './types.ts'

type Index = Map<string, Set<string>>
type ProviderStatus = 'initializing' | 'ready' | 'closing' | 'closed'

interface Deadline {
  id: string
  at: number
}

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

export class Provider<T = unknown> {
  #id: string
  protected lifecycleStatus: ProviderStatus
  #closePromise?: Promise<void>
  #requests: Set<Promise<unknown>>
  #options: ProviderOptions
  #entries: Map<string, Entry<T>>
  #parents: Index
  #tags: Index
  #listeners: Set<CacheListener>
  #timer?: NodeJS.Timeout
  #onExpirationTimer: () => Promise<void>
  #due: number
  #deadlines: Deadlines

  constructor (options: ProviderOptions = {}) {
    for (const key of ['ttl', 'staleTtl', 'maxEntries', 'expirationResolution'] as const) {
      const n = options[key]
      if (n !== undefined && (!Number.isSafeInteger(n) || n < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    this.#id = randomUUID()
    this.lifecycleStatus = 'ready'
    this.#requests = new Set()
    this.#options = { ...options }
    this.#entries = new Map()
    this.#parents = new Map()
    this.#tags = new Map()
    this.#listeners = new Set()
    this.#due = Infinity
    this.#deadlines = new Deadlines()
    this.#onExpirationTimer = this.onExpirationTimer.bind(this)
  }

  get id (): string {
    return this.#id
  }

  get status (): ProviderStatus {
    return this.lifecycleStatus
  }

  subscribe (listener: CacheListener): Unsubscribe {
    this.assertReady()

    this.#listeners.add(listener)
    return (): void => {
      this.#listeners.delete(listener)
    }
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.lifecycleStatus = 'closing'
      clearTimeout(this.#timer)

      this.#closePromise = this.closeResources()
        .catch((cause): never => {
          throw new MemoriaError('The provider could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
        })
        .finally((): void => {
          this.lifecycleStatus = 'closed'
        })
    }

    return this.#closePromise
  }

  protected async closeResources (): Promise<void> {
    await Promise.allSettled(this.#requests)

    this.#deadlines = new Deadlines()
    this.#listeners.clear()
    this.clearLocalEntries()
    this.#tags.clear()
    this.#parents.clear()
  }

  protected assertReady (): void {
    if (this.lifecycleStatus === 'initializing') {
      throw new MemoriaError('The provider is not initialized.', 'MEMORIA_NOT_INITIALIZED')
    } else if (this.lifecycleStatus !== 'ready') {
      throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
    }
  }

  protected async publish (event: CacheEvent): Promise<void> {
    for (const listener of this.#listeners) {
      this.invokeListener(listener, event)
    }
  }

  // Local entry helpers do not update indexes, deadlines, or a remote backend.
  protected readLocalEntry (id: string): Entry<T> | undefined {
    return this.#entries.get(id)
  }

  protected canStoreLocalEntry (id: string): boolean {
    return this.#entries.has(id) || this.#entries.size < (this.#options.maxEntries ?? Infinity)
  }

  protected writeLocalEntry (entry: Entry<T>): void {
    this.#entries.set(entry.id, entry)
  }

  protected deleteLocalEntry (id: string): void {
    this.#entries.delete(id)
  }

  protected clearLocalEntries (): void {
    this.#entries.clear()
  }

  // withValue here is not used since the value is in memory anyway
  protected async read (id: string, _withValue = false): Promise<Entry<T> | undefined> {
    validateName(id, 'id')
    return this.readLocalEntry(id)
  }

  protected async get (id: string, options: GetOptions): Promise<Entry<T> | undefined> {
    const entry = await this.read(id, true)
    const now = Date.now()
    if (
      !entry ||
      this.isExpired(entry, now) ||
      (!options.allowStale && entry.staleAt !== null && entry.staleAt <= now)
    ) {
      return undefined
    }

    // Share the value, but keep callers from changing the metadata used by the indexes.
    return { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] }
  }

  protected async write (entry: Entry<T>): Promise<void> {
    // Expired entries can still occupy slots until the cleanup timer fires.
    if (!this.canStoreLocalEntry(entry.id)) {
      await this.sweep(Infinity)
      /* c8 ignore next - else */
      if (this.#entries.size >= (this.#options.maxEntries ?? Infinity)) {
        throw new MemoriaError('The cache has reached its maximum number of entries.', 'MEMORIA_FULL')
      }
    }

    const previous = this.readLocalEntry(entry.id)
    if (previous) {
      await this.forget(previous)
    }

    this.writeLocalEntry(entry)
    this.indexEntry(this.#parents, entry.parentIds, entry.id, true)
    this.indexEntry(this.#tags, entry.tags, entry.id, true)
    this.#deadlines.set(entry.id, entry.expiresAt)
    this.schedule()
  }

  protected async set (id: string, value: T, options: SetOptions, source = this.id): Promise<void> {
    // Reject invalid names before a rewrite can delete the old entry or its descendants.
    validateEntryNames(id, options)
    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const stale = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, stale].every((n): boolean => Number.isSafeInteger(n) && n >= 0)) {
      throw new MemoriaError(
        'The ttl and staleTtl options must be non-negative safe integers.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Keep the original creation time, but invalidate everything derived from the old value.
    const old = await this.read(id)
    if (old) {
      await this.delete(id, this.createTraversal(id, 'replace', source))
    }

    const now = Date.now()
    const parentIds = [...new Set(options.parentIds)].filter((parent): boolean => parent !== id)
    const expiresAt = await this.bound(parentIds, ttl ? now + ttl + stale : null)
    await this.write({
      id,
      value,
      parentIds,
      tags: [...new Set(options.tags)],
      createdAt: old?.createdAt ?? now,
      updatedAt: now,
      staleAt: ttl ? now + ttl : null,
      expiresAt
    })
    await this.publish({ type: old ? 'update' : 'create', id, source })

    // A virtual parent can acquire a finite expiration after its children were written.
    if (!old && expiresAt !== null) {
      const context = this.createTraversal(id, 'limit', source)
      context.visited.add(id)
      for (const child of await this.directChildren(id)) {
        await this.limitValidity(child, expiresAt, context)
      }
    }
  }

  protected async delete (id: string, context: TraversalContext): Promise<void> {
    validateName(id, 'id')
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)

    // Walk even when the parent has no entry. Expiration is per entry and never cascades.
    if (context.reason !== 'expire') {
      for (const child of await this.directChildren(id)) {
        await this.delete(child, context)
      }
    }

    const entry = await this.read(id)
    if (!entry || (context.reason === 'expire' && !this.isExpired(entry, Date.now()))) {
      return
    }
    await this.forget(entry)

    // The replacement target gets an update event; only its descendants get delete events.
    if (context.reason !== 'replace' || context.target !== id) {
      await this.publish({
        type: context.reason === 'expire' ? 'expire' : 'delete',
        id,
        source: context.source ?? this.id
      })
    }
  }

  protected async limitValidity (id: string, expiresAt: number, context: TraversalContext): Promise<void> {
    if (context.visited.has(id)) {
      return
    }
    context.visited.add(id)

    // If the entry already meets the bound, so do its descendants.
    const entry = await this.read(id)
    if (!entry || (entry.expiresAt ?? Infinity) <= expiresAt) {
      return
    }

    await this.applyValidity(entry, expiresAt, context.source ?? this.id)
    for (const child of await this.directChildren(id)) {
      await this.limitValidity(child, expiresAt, context)
    }
  }

  protected async extendValidity (id: string, requested: number | null, source = this.id): Promise<void> {
    const entry = await this.read(id)
    if (!entry) {
      return
    }
    const bound = await this.bound(entry.parentIds, requested)
    if ((bound ?? Infinity) > (entry.expiresAt ?? Infinity)) {
      await this.applyValidity(entry, bound, source)
    }
  }

  protected async list (options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    return this.page(this.#entries.keys(), options)
  }

  protected async listByTags (tags: TagFilter, options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    validateTagFilter(tags)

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
    return this.page(ids, options)
  }

  protected async children (
    id: string,
    options: ChildrenIteratorOptions,
    context: TraversalContext
  ): Promise<(string | Entry<T>)[]> {
    validateName(id, 'id')

    const result: (string | Entry<T>)[] = []
    let level = [id]
    context.visited.add(id)
    const start = options.offset ?? 0
    const end = start + (options.batchSize ?? Infinity)

    // Sort each level separately so direct children precede grandchildren on every page.
    while (level.length && result.length < end) {
      const ids: string[] = []
      for (const parent of level) {
        for (const child of await this.directChildren(parent)) {
          if (!context.visited.has(child)) {
            ids.push(child)
            context.visited.add(child)
          }
        }
      }

      for (const item of await this.page(ids, { ...options, offset: 0, batchSize: undefined })) {
        result.push(item)
      }

      level = options.recursive ? ids : []
    }

    return result.slice(start, end)
  }

  async [kDispatch] (message: Request<T>, peer: string): Promise<unknown> {
    const finishRequest = this.createRequest()

    try {
      return await this.handle(message, peer)
    } finally {
      finishRequest()
    }
  }

  protected async handle (message: Request<T>, peer: string): Promise<unknown> {
    const key = message.key!
    const options = message.options ?? {}
    switch (message.type) {
      case Protocol.GET:
        return this.get(key, options)
      case Protocol.SET:
        return this.set(key, message.value as T, options, peer)
      case Protocol.DELETE:
        return this.delete(key, this.createTraversal(key, 'delete', peer))
      case Protocol.UPDATE_VALIDITY: {
        const requested = message.expiresAt ?? null
        if (requested !== null && !Number.isSafeInteger(requested)) {
          throw new MemoriaError('The value of expiresAt must be null or a safe integer.', 'MEMORIA_INVALID_OPTIONS')
        }
        const entry = await this.read(key)
        if (requested !== null && requested < (entry?.expiresAt ?? Infinity)) {
          return this.limitValidity(key, requested, this.createTraversal(key, 'limit', peer))
        }
        return this.extendValidity(key, requested, peer)
      }
      case Protocol.LIST:
        return this.list(options)
      case Protocol.LIST_BY_TAGS:
        return this.listByTags(message.tags!, options)
      case Protocol.CHILDREN:
        return this.children(key, options, this.createTraversal(key, 'children', peer))
      default:
        throw new MemoriaError('The cache request type is unknown.', 'MEMORIA_UNKNOWN_MESSAGE')
    }
  }

  protected createTraversal (target: string, reason: TraversalContext['reason'], source: string): TraversalContext {
    return { visited: new Set(), target, reason, source }
  }

  protected isExpired (entry: Entry<T>, now: number): boolean {
    return entry.expiresAt !== null && entry.expiresAt <= now
  }

  protected indexEntry (index: Index, keys: string[], id: string, add: boolean): void {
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

  protected async bound (parents: string[], requested: number | null): Promise<number | null> {
    let bound = requested
    for (const id of parents) {
      const parent = await this.read(id)
      if (parent?.expiresAt != null) {
        bound = Math.min(bound ?? Infinity, parent.expiresAt)
      }
    }
    return bound
  }

  protected forget (entry: Entry<T>): void | Promise<void> {
    this.deleteLocalEntry(entry.id)
    this.indexEntry(this.#parents, entry.parentIds, entry.id, false)
    this.indexEntry(this.#tags, entry.tags, entry.id, false)
    this.#deadlines.set(entry.id, null)
    this.schedule()
  }

  protected async directChildren (id: string): Promise<string[]> {
    return [...(this.#parents.get(id) ?? [])]
  }

  protected async applyValidity (entry: Entry<T>, expiresAt: number | null, source: string): Promise<void> {
    if (this.#entries.has(entry.id)) {
      this.#deadlines.set(entry.id, expiresAt)
      this.schedule()
    }

    const local = this.readLocalEntry(entry.id)
    if (local) {
      local.expiresAt = expiresAt
    }
    await this.publish({ type: 'updateValidity', id: entry.id, source })
  }

  protected schedule (): void {
    if (this.lifecycleStatus !== 'ready') {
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
    this.#timer = setTimeout(this.#onExpirationTimer, Math.min(Math.max(1, delay), 2 ** 31 - 1)).unref()
  }

  protected async onExpirationTimer (): Promise<void> {
    if (this.lifecycleStatus !== 'ready') {
      return
    }

    let finishRequest: Unsubscribe | undefined
    try {
      finishRequest = this.createRequest()
      this.#due = Infinity
      await this.sweep(128)
    } catch (error) {
      if (this.lifecycleStatus === 'ready') {
        process.emitWarning(error)
      }
    } finally {
      finishRequest?.()
    }
  }

  protected async sweep (limit: number): Promise<void> {
    while (limit-- > 0) {
      const next = this.#deadlines.first
      if (!next || next.at > Date.now()) {
        break
      }
      await this.delete(next.id, this.createTraversal(next.id, 'expire', this.id))
    }
    this.schedule()
  }

  protected page (
    ids: Iterable<string>,
    options: ChildrenIteratorOptions
  ): (string | Entry<T>)[] | Promise<(string | Entry<T>)[]> {
    const now = Date.now()
    const entries = Array.from(ids, (id): Entry<T> => this.readLocalEntry(id)!).filter(
      (entry): boolean => entry && (options.expired || !this.isExpired(entry, now))
    )
    entries.sort((a, b): number => a.updatedAt - b.updatedAt)

    const start = options.offset ?? 0
    return entries
      .slice(start, start + (options.batchSize ?? Infinity))
      .map((entry): string | Entry<T> =>
        options.withValues ? { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] } : entry.id)
  }

  protected async invokeListener<TEvent> (
    subscriber: (event: TEvent) => void | Promise<void>,
    event: TEvent
  ): Promise<void> {
    try {
      await subscriber(event)
    } catch (error) {
      process.emitWarning(error)
    }
  }

  protected createRequest (): Unsubscribe {
    this.assertReady()

    const { promise, resolve } = Promise.withResolvers<void>()

    this.#requests.add(promise)

    return this.finishRequest.bind(this, promise, resolve)
  }

  protected finishRequest (promise: Promise<void>, resolve: PromiseWithResolvers<void>['resolve']): void {
    resolve()
    this.#requests.delete(promise)
  }
}

export function createProvider<T = unknown> (options?: ProviderOptions): Provider<T> {
  return new Provider<T>(options)
}
