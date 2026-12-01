import { Heap } from 'mnemonist'
import { randomUUID } from 'node:crypto'
import { MessageChannel, postMessageToThread, type MessagePort } from 'node:worker_threads'
import { MemoriaError, Protocol, validateEntryNames, validateName, validateTagFilter } from './shared.ts'
import type {
  CacheEvent,
  CacheListener,
  ChildrenIteratorOptions,
  CloseListener,
  Deadline,
  Entry,
  GetOptions,
  LifecycleStatus,
  ProviderAPI,
  ProviderOperation,
  ProviderOptions,
  ProviderResult,
  SetOptions,
  TagFilter,
  TraversalContext,
  Unsubscribe,
  Message as WireMessage,
  WorkerProviderOptions
} from './types.ts'

type Index = Map<string, Set<string>>

interface Pending extends PromiseWithResolvers<unknown> {
  timer?: NodeJS.Timeout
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

export class Provider<T = unknown> implements ProviderAPI<T> {
  #id: string
  #lifecycleStatus: LifecycleStatus
  #closeListeners: Set<CloseListener>
  #closeError?: Error
  #closePromise?: Promise<void>
  #requests: Set<Promise<unknown>>
  #options: ProviderOptions
  #entries: Map<string, Entry<T>>
  #parents: Index
  #tags: Index
  #listeners: Set<CacheListener>
  #timer?: NodeJS.Timeout
  #expirationCallback: () => Promise<void>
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
    this.#lifecycleStatus = 'ready'
    this.#requests = new Set()
    this.#options = { ...options }
    this.#entries = new Map()
    this.#parents = new Map()
    this.#tags = new Map()
    this.#listeners = new Set()
    this.#closeListeners = new Set()
    this.#due = Infinity
    this.#deadlines = new Deadlines()
    this.#expirationCallback = this.#onExpirationTimer.bind(this)
  }

  get id (): string {
    return this.#id
  }

  get status (): LifecycleStatus {
    return this.#lifecycleStatus
  }

  async dispatch<O extends ProviderOperation<T>> (operation: O, source: string): Promise<ProviderResult<T, O>> {
    const finishRequest = this.#createRequest()
    let result: Entry<T> | (string | Entry<T>)[] | void

    try {
      switch (operation.type) {
        case Protocol.GET:
          result = await this.#get(operation.key, operation.options ?? {})
          break
        case Protocol.SET:
          result = await this.#set(operation.key, operation.value, operation.options ?? {}, source)
          break
        case Protocol.DELETE:
          result = await this.#delete(operation.key, this.#createTraversal(operation.key, 'delete', source))
          break
        case Protocol.UPDATE_VALIDITY: {
          const { key, expiresAt: requested } = operation
          if (requested !== null && !Number.isSafeInteger(requested)) {
            throw new MemoriaError('The value of expiresAt must be null or a safe integer.', 'MEMORIA_INVALID_OPTIONS')
          }
          const entry = await this.#read(key)
          if (requested !== null && requested < (entry?.expiresAt ?? Infinity)) {
            result = await this.#limitValidity(key, requested, this.#createTraversal(key, 'limit', source))
          } else {
            result = await this.#extendValidity(key, requested, source)
          }
          break
        }
        case Protocol.LIST:
        case Protocol.LIST_BY_TAGS:
        case Protocol.CHILDREN: {
          const { offset, limit } = operation.options
          if (![offset, limit].every((value): boolean => Number.isSafeInteger(value) && value >= 0)) {
            throw new MemoriaError(
              'The offset and limit must be non-negative safe integers.',
              'MEMORIA_INVALID_OPTIONS'
            )
          }

          const options = { ...operation.options, batchSize: limit }
          if (operation.type === Protocol.LIST) {
            result = await this.#list(options)
          } else if (operation.type === Protocol.LIST_BY_TAGS) {
            result = await this.#listByTags(operation.tags, options)
          } else {
            result = await this.#children(
              operation.key,
              options,
              this.#createTraversal(operation.key, 'children', source)
            )
          }
          break
        }
        default:
          throw new MemoriaError('The cache request type is unknown.', 'MEMORIA_UNKNOWN_MESSAGE')
      }
    } finally {
      finishRequest()
    }

    return result as ProviderResult<T, O>
  }

  subscribe (listener: CacheListener): Unsubscribe {
    this.#assertReady()

    this.#listeners.add(listener)
    return (): void => {
      this.#listeners.delete(listener)
    }
  }

  onClose (listener: CloseListener): Unsubscribe {
    this.#assertReady()

    this.#closeListeners.add(listener)
    return (): void => {
      this.#closeListeners.delete(listener)
    }
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#lifecycleStatus = 'closing'
      clearTimeout(this.#timer)

      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The provider could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
          throw this.#closeError
        })
        .finally((): void => {
          this.#lifecycleStatus = 'closed'
          for (const listener of this.#closeListeners) {
            this.#invokeListener(listener, this.#closeError)
          }
          this.#closeListeners.clear()
        })
    }

    return this.#closePromise
  }

  async #closeResources (): Promise<void> {
    await Promise.allSettled(this.#requests)

    this.#deadlines = new Deadlines()
    this.#listeners.clear()
    this.#clearLocalEntries()
    this.#tags.clear()
    this.#parents.clear()
  }

  #assertReady (): void {
    if (this.#lifecycleStatus !== 'ready') {
      throw new MemoriaError('The provider is closed.', 'MEMORIA_CLOSED')
    }
  }

  async #publish (event: CacheEvent): Promise<void> {
    for (const listener of this.#listeners) {
      this.#invokeListener(listener, event)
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
  }

  #deleteLocalEntry (id: string): void {
    this.#entries.delete(id)
  }

  #clearLocalEntries (): void {
    this.#entries.clear()
  }

  // withValue here is not used since the value is in memory anyway
  async #read (id: string, _withValue = false): Promise<Entry<T> | undefined> {
    validateName(id, 'id')
    return this.#readLocalEntry(id)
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
    return { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] }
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
    const ttl = options.ttl ?? this.#options.ttl ?? 0
    const stale = options.staleTtl ?? this.#options.staleTtl ?? 0
    if (![ttl, stale].every((n): boolean => Number.isSafeInteger(n) && n >= 0)) {
      throw new MemoriaError(
        'The ttl and staleTtl options must be non-negative safe integers.',
        'MEMORIA_INVALID_OPTIONS'
      )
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
      tags: [...new Set(options.tags)],
      createdAt: old?.createdAt ?? now,
      updatedAt: now,
      staleAt: ttl ? now + ttl : null,
      expiresAt
    })
    await this.#publish({ type: old ? 'update' : 'create', id, source })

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

    // The replacement target gets an update event; only its descendants get delete events.
    if (context.reason !== 'replace' || context.target !== id) {
      await this.#publish({
        type: context.reason === 'expire' ? 'expire' : 'delete',
        id,
        /* c8 ignore next - else */
        source: context.source ?? this.id
      })
    }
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

    /* c8 ignore next - else */
    await this.#applyValidity(entry, expiresAt, context.source ?? this.id)
    for (const child of await this.#directChildren(id)) {
      await this.#limitValidity(child, expiresAt, context)
    }
  }

  async #extendValidity (id: string, requested: number | null, source = this.id): Promise<void> {
    const entry = await this.#read(id)
    if (!entry) {
      return
    }
    const bound = await this.#bound(entry.parentIds, requested)
    if ((bound ?? Infinity) > (entry.expiresAt ?? Infinity)) {
      await this.#applyValidity(entry, bound, source)
    }
  }

  async #list (options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
    return this.#page(this.#entries.keys(), options)
  }

  async #listByTags (tags: TagFilter, options: ChildrenIteratorOptions): Promise<(string | Entry<T>)[]> {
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
    return this.#page(ids, options)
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

      for (const item of await this.#page(ids, { ...options, offset: 0, batchSize: undefined })) {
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

  async #applyValidity (entry: Entry<T>, expiresAt: number | null, source: string): Promise<void> {
    if (this.#entries.has(entry.id)) {
      this.#deadlines.set(entry.id, expiresAt)
      this.#schedule()
    }

    const local = this.#readLocalEntry(entry.id)
    if (local) {
      local.expiresAt = expiresAt
    }
    await this.#publish({ type: 'updateValidity', id: entry.id, source })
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

    let finishRequest: Unsubscribe | undefined
    try {
      finishRequest = this.#createRequest()
      this.#due = Infinity
      await this.#sweep(128)
    } catch (error) {
      if (this.#lifecycleStatus === 'ready') {
        process.emitWarning(error)
      }
    } finally {
      finishRequest?.()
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

  #page (
    ids: Iterable<string>,
    options: ChildrenIteratorOptions
  ): (string | Entry<T>)[] | Promise<(string | Entry<T>)[]> {
    const now = Date.now()
    const entries = Array.from(ids, (id): Entry<T> => this.#readLocalEntry(id)!).filter(
      (entry): boolean => entry && (options.expired || !this.#isExpired(entry, now))
    )
    entries.sort((a, b): number => a.updatedAt - b.updatedAt)

    /* c8 ignore next - else */
    const start = options.offset ?? 0
    return entries
      .slice(start, start + (options.batchSize ?? Infinity))
      .map((entry): string | Entry<T> =>
        options.withValues ? { ...entry, tags: [...entry.tags], parentIds: [...entry.parentIds] } : entry.id)
  }

  async #invokeListener<TEvent> (subscriber: (event: TEvent) => void | Promise<void>, event: TEvent): Promise<void> {
    try {
      await subscriber(event)
    } catch (error) {
      process.emitWarning(error)
    }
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
}

export class WorkerProvider<T = unknown> implements ProviderAPI<T> {
  #options: WorkerProviderOptions
  #port: MessagePort
  #channel?: MessageChannel
  #status: LifecycleStatus
  #connected: boolean
  #ready?: PromiseWithResolvers<void>
  #closePromise?: Promise<void>
  #closeError?: Error
  #listeners: Set<CacheListener>
  #closeListeners: Set<CloseListener>
  #pending: Map<number, Pending>
  #sequence: number
  #onMessage: (raw: unknown) => void
  #onClose: () => void

  constructor (options: WorkerProviderOptions) {
    if ((options.threadId === undefined) === (options.messagePort === undefined)) {
      throw new MemoriaError('Exactly one of threadId or messagePort is required.', 'MEMORIA_INVALID_OPTIONS')
    }
    if (options.name !== undefined && options.threadId === undefined) {
      throw new MemoriaError('The name option requires threadId.', 'MEMORIA_INVALID_OPTIONS')
    }
    for (const key of ['threadId', 'connectTimeout', 'requestTimeout'] as const) {
      const value = options[key]
      if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
        throw new MemoriaError(`The value of ${key} must be a non-negative safe integer.`, 'MEMORIA_INVALID_OPTIONS')
      }
    }

    this.#options = { ...options }
    this.#status = 'ready'
    this.#connected = false
    this.#listeners = new Set()
    this.#closeListeners = new Set()
    this.#pending = new Map()
    this.#sequence = 0
    this.#onMessage = this.#handleMessage.bind(this)
    this.#onClose = this.#handleClose.bind(this)
    this.#channel = options.messagePort ? undefined : new MessageChannel()
    this.#port = options.messagePort ?? this.#channel!.port1
  }

  get status (): LifecycleStatus {
    return this.#status
  }

  async dispatch<O extends ProviderOperation<T>> (operation: O, source: string): Promise<ProviderResult<T, O>> {
    this.#assertReady()

    const id = ++this.#sequence
    const pending: Pending = Promise.withResolvers<unknown>()
    this.#pending.set(id, pending)
    this.#port.ref()

    try {
      if (this.#options.requestTimeout !== undefined) {
        pending.timer = setTimeout(
          (): void => this.#settle(id, 'reject', new MemoriaError('The request timed out.', 'MEMORIA_TIMEOUT')),
          this.#options.requestTimeout
        )
      }
      this.#send({ ...operation, id, source })
    } catch (cause) {
      this.#settle(id, 'reject', cause)
    }

    return (await pending.promise) as ProviderResult<T, O>
  }

  subscribe (listener: CacheListener): Unsubscribe {
    this.#assertReady()

    if (!this.#listeners.size) {
      this.#send({ type: Protocol.SUBSCRIBE })
    }
    this.#listeners.add(listener)

    let subscribed = true
    return (): void => {
      if (!subscribed) {
        return
      }
      subscribed = false
      this.#listeners.delete(listener)
      if (!this.#listeners.size && this.#status === 'ready') {
        this.#send({ type: Protocol.UNSUBSCRIBE })
      }
    }
  }

  onClose (listener: CloseListener): Unsubscribe {
    this.#assertReady()

    this.#closeListeners.add(listener)
    return (): void => {
      this.#closeListeners.delete(listener)
    }
  }

  close (): Promise<void> {
    if (!this.#closePromise) {
      this.#status = 'closing'
      this.#closePromise = this.#closeResources()
        .catch((cause): never => {
          this.#closeError = new MemoriaError('The worker provider could not be closed.', 'MEMORIA_CLOSE_FAILED', cause)
          throw this.#closeError
        })
        .finally((): void => {
          this.#status = 'closed'
          for (const listener of this.#closeListeners) {
            this.#invokeListener(listener, this.#closeError)
          }
          this.#closeListeners.clear()
        })
    }

    return this.#closePromise
  }

  async connect (): Promise<void> {
    if (this.#channel && !postMessageToThread) {
      throw new MemoriaError('The function postMessageToThread is unavailable.', 'MEMORIA_CONNECT_FAILED')
    }

    const ready = Promise.withResolvers<void>()
    this.#ready = ready
    const timeout = this.#options.connectTimeout ?? 5000
    const timer = setTimeout(
      (): void => ready.reject(new MemoriaError('The connection timed out.', 'MEMORIA_CONNECT_FAILED')),
      timeout
    )

    try {
      this.#port.on('message', this.#onMessage)
      this.#port.once('close', this.#onClose)
      if (this.#channel) {
        postMessageToThread(
          this.#options.threadId!,
          { type: Protocol.CONNECT, name: this.#options.name ?? 'default', port: this.#channel.port2 },
          [this.#channel.port2],
          timeout
        ).catch(ready.reject)
      }

      // Delivery of a port does not mean the requested server accepted the connection.
      await ready.promise
      if (this.#status !== 'ready') {
        throw this.#closeError ?? new MemoriaError('The worker provider is closed.', 'MEMORIA_CLOSED')
      }
      this.#connected = true
      this.#port.unref()
    } catch (cause) {
      throw new MemoriaError('The connection failed.', 'MEMORIA_CONNECT_FAILED', cause)
    } finally {
      clearTimeout(timer)
      this.#ready = undefined
    }
  }

  #assertReady (): void {
    if (this.#status !== 'ready') {
      throw new MemoriaError('The worker provider is closed.', 'MEMORIA_CLOSED')
    }
    if (!this.#connected) {
      throw new MemoriaError('The worker provider is not connected.', 'MEMORIA_NOT_CONNECTED')
    }
  }

  async #closeResources (): Promise<void> {
    // Let accepted requests settle before closing a healthy connection.
    await Promise.allSettled([...this.#pending.values()].map(pending => pending.promise))

    this.#listeners.clear()
    this.#port.off('message', this.#onMessage)
    this.#port.off('close', this.#onClose)
    this.#port.close()
    this.#channel?.port2.close()
    this.#connected = false
  }

  #handleMessage (raw: unknown): void {
    if (!raw || typeof raw !== 'object' || !('type' in raw) || typeof raw.type !== 'string') {
      this.#disconnect(new MemoriaError('The message could not be deserialized.', 'MEMORIA_SERIALIZATION_FAILED'))
      return
    }

    const message = raw as WireMessage<T>
    switch (message.type) {
      case Protocol.READY:
        this.#ready?.resolve()
        break
      case Protocol.EVENT:
        if (message.event) {
          for (const listener of this.#listeners) {
            this.#invokeListener(listener, message.event)
          }
        }
        break
      case Protocol.RESPONSE:
        this.#settle(message.id!, 'resolve', message.result)
        break
      case Protocol.ERROR: {
        const error =
          message.error ??
          new MemoriaError('The remote cache request failed.', message.code ?? 'MEMORIA_UNKNOWN_MESSAGE')
        if (message.code !== undefined) {
          Object.assign(error, { code: message.code })
        }
        this.#settle(message.id!, 'reject', error)
        break
      }
    }
  }

  #handleClose (): void {
    if (!this.#connected) {
      this.#disconnect(
        new MemoriaError('The port closed before the peer confirmed readiness.', 'MEMORIA_CONNECT_FAILED')
      )
      return
    }

    this.#disconnect(new MemoriaError('The connection was lost.', 'MEMORIA_DISCONNECTED'))
  }

  #disconnect (error: Error): void {
    this.#closeError ??= error
    this.#ready?.reject(error)
    for (const id of this.#pending.keys()) {
      this.#settle(id, 'reject', error)
    }
    this.close().catch((cause): void => process.emitWarning(cause))
  }

  #settle (id: number, action: 'resolve' | 'reject', value: unknown): void {
    const pending = this.#pending.get(id)
    if (!pending) {
      return
    }

    // Retire the request first so a late reply cannot settle another request.
    clearTimeout(pending.timer)
    this.#pending.delete(id)
    if (!this.#pending.size) {
      this.#port.unref()
    }
    pending[action](value)
  }

  #send (message: WireMessage<T>): void {
    try {
      this.#port.postMessage(message)
    } catch (cause) {
      throw new MemoriaError('The message could not be sent over the port.', 'MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }

  async #invokeListener<TEvent> (listener: (event: TEvent) => void | Promise<void>, event: TEvent): Promise<void> {
    try {
      await listener(event)
    } catch (error) {
      process.emitWarning(error)
    }
  }
}

export function createProvider<T = unknown> (options?: ProviderOptions): ProviderAPI<T> {
  return new Provider<T>(options)
}

export async function createWorkerProvider<T = unknown> (options: WorkerProviderOptions): Promise<ProviderAPI<T>> {
  const provider = new WorkerProvider<T>(options)

  try {
    await provider.connect()
  } catch (cause) {
    await provider.close().catch((error): void => process.emitWarning(error))
    throw cause
  }

  return provider
}
