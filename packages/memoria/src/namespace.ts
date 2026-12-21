import { isPublicTag, MemoriaError, validateName, validateTagFilter } from './shared.ts'
import type {
  BaseListOptions,
  Cache,
  ChildrenIteratorOptions,
  ChildrenOptions,
  Entry,
  GetOptions,
  IteratorOptions,
  LifecycleStatus,
  ListItem,
  NamespaceDefaults,
  NamespaceMapping,
  NamespaceOptions,
  SetOptions,
  TagFilter
} from './types.ts'

// Unlike symbols, this private option survives structured cloning across worker ports.
interface TaggedOptions {
  internalTag?: string | null
}

export interface TaggedListOptions extends ChildrenIteratorOptions, TaggedOptions {}

// The view and worker transport pass the same private tag used for scoped listings.
export interface TaggedCache<T> extends Cache<T> {
  deleteByTags (tags: TagFilter, internalTag?: string): Promise<void>
}

function defaultMapper (id: string): NamespaceMapping | undefined {
  const separator = id.indexOf('/')
  if (separator > 0 && separator < id.length - 1) {
    return { namespace: id.slice(0, separator), id: id.slice(separator + 1) }
  }
}

function namespaceTag (name: string): string {
  validateName(name, 'prefix')
  return `::namespace:${name}`
}

export function tagFor (
  id: string,
  options: SetOptions & TaggedOptions,
  mapper: typeof defaultMapper = defaultMapper
): string | null {
  // A worker client already classified the absolute ID. Null means explicitly unscoped.
  if (options.internalTag !== undefined) {
    const tag = options.internalTag
    if (tag !== null && (typeof tag !== 'string' || isPublicTag(tag))) {
      throw new MemoriaError('Internal tags must start with "::".', 'MEMORIA_INVALID_OPTIONS')
    }
    return tag
  }

  const mapped = mapper(id)
  return mapped ? namespaceTag(mapped.namespace) : null
}

function isPlainObject (value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== 'object') {
    return false
  }
  const prototype = Object.getPrototypeOf(value)
  return prototype === Object.prototype || prototype === null
}

export class NamespacedCache<T = unknown> implements Cache<T> {
  #root: TaggedCache<T>
  #name: string
  #tag: string
  #defaults: NamespaceDefaults
  #mapper: NonNullable<NamespaceOptions['mapper']>
  #formatter: NonNullable<NamespaceOptions['formatter']>
  readonly onClose: Cache<T>['onClose']
  readonly onDisconnect: Cache<T>['onDisconnect']
  readonly onReconnect: Cache<T>['onReconnect']
  readonly listCaches: Cache<T>['listCaches']
  readonly pruneEmptyCaches: Cache<T>['pruneEmptyCaches']

  constructor (root: Cache, name: string, defaults: NamespaceDefaults = {}, options: NamespaceOptions = {}) {
    this.#root = root as Cache<T>
    this.#name = name
    this.#tag = namespaceTag(name)
    this.#defaults = defaults
    this.#mapper = options.mapper ?? defaultMapper
    this.#formatter = options.formatter ?? ((name, id): string => `${name}/${id}`)
    this.onClose = root.onClose.bind(root)
    this.onDisconnect = root.onDisconnect?.bind(root)
    this.onReconnect = root.onReconnect?.bind(root)
    this.listCaches = root.listCaches?.bind(root)
    this.pruneEmptyCaches = root.pruneEmptyCaches?.bind(root)
  }

  get id (): string {
    return this.#root.id
  }

  get status (): LifecycleStatus {
    return this.#root.status
  }

  namespace<V = T> (name: string, defaults?: NamespaceDefaults): Cache<V> {
    return this.#root.namespace<V>(name, defaults)
  }

  ref (id: string): string {
    validateName(id, 'id')
    const absolute = this.#formatter(this.#name, id)
    validateName(absolute, 'id')
    const mapped = this.#mapper(absolute)
    if (mapped?.namespace !== this.#name || mapped.id !== id) {
      throw new MemoriaError('The namespace mapper must reverse the formatter.', 'MEMORIA_INVALID_OPTIONS')
    }
    return absolute
  }

  belongsTo (id: string): boolean {
    return this.#mapper(id)?.namespace === this.#name
  }

  async get (id: string, options?: GetOptions): Promise<Entry<T> | undefined> {
    const entry = await this.#root.get(this.ref(id), options)
    return entry && this.#local(entry)
  }

  set (id: string, value: T, options?: SetOptions): Promise<void> {
    const defaults = this.#defaults.metadata
    let metadata = options?.metadata
    if (metadata === undefined) {
      metadata = defaults
    } else if (isPlainObject(defaults) && isPlainObject(metadata)) {
      metadata = { ...defaults, ...metadata }
    }

    return this.#root.set(this.ref(id), value, {
      ...options,
      metadata,
      ttl: options?.ttl ?? this.#defaults.ttl,
      staleTtl: options?.staleTtl ?? this.#defaults.staleTtl
    })
  }

  delete (id: string): Promise<void> {
    return this.#root.delete(this.ref(id))
  }

  deleteByTags (tags: TagFilter): Promise<void> {
    // Keep absolute IDs on the backend, even if several IDs map to the same local name.
    return this.#root.deleteByTags(this.#filter(tags), this.#tag)
  }

  updateValidity (id: string, at: number | null): Promise<void> {
    return this.#root.updateValidity(this.ref(id), at)
  }

  getMetadata (id: string, options?: GetOptions): Promise<unknown> {
    return this.#root.getMetadata(this.ref(id), options)
  }

  updateMetadata (id: string, metadata: unknown): Promise<void> {
    return this.#root.updateMetadata(this.ref(id), metadata)
  }

  list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]> {
    return this.#page(this.#root.listByTags([[this.#tag]], this.#scoped(options)))
  }

  listByTags<O extends BaseListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]> {
    return this.#page(this.#root.listByTags(this.#filter(tags), this.#scoped(options)))
  }

  children<O extends ChildrenOptions = {}> (id: string, options?: O): Promise<ListItem<T, O>[]> {
    return this.#page(this.#root.children(this.ref(id), this.#scoped(options)))
  }

  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>> {
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#root.listByTags([[this.#tag]], this.#scoped({ ...options, offset, limit })) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    const filter = this.#filter(tags)
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#root.listByTags(filter, this.#scoped({ ...options, offset, limit })) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    id: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>> {
    const key = this.ref(id)
    return this.#iterate(
      (offset, limit): Promise<ListItem<T, O>[]> =>
        this.#root.children(key, this.#scoped({ ...options, offset, limit })) as Promise<ListItem<T, O>[]>,
      options
    )
  }

  // Only the root owns the backend.
  close (): Promise<void> {
    return Promise.resolve()
  }

  [Symbol.asyncDispose] (): Promise<void> {
    return Promise.resolve()
  }

  #filter (tags: TagFilter): TagFilter {
    validateTagFilter(tags)
    const filter: string[][] = []
    for (const group of tags) {
      const keys = typeof group === 'string' ? [group] : group
      filter.push(keys.length ? [this.#tag, ...keys] : [])
    }
    return filter
  }

  #scoped<O extends object> (options?: O): O {
    return { ...options, internalTag: this.#tag } as O
  }

  // Only the entry ID is local. Parent IDs and public tags can cross namespaces.
  #local<I extends string | Entry<T>> (item: I): I {
    const mapped = this.#mapper(typeof item === 'string' ? item : item.id)
    if (mapped?.namespace !== this.#name) {
      throw new MemoriaError('The entry does not belong to this namespace.', 'MEMORIA_INVALID_OPTIONS')
    }
    return (typeof item === 'string' ? mapped.id : { ...(item as Entry<T>), id: mapped.id }) as I
  }

  async #page<I extends string | Entry<T>> (items: Promise<I[]>): Promise<I[]> {
    const entries = await items
    const local: I[] = []
    for (const item of entries) {
      local.push(this.#local(item))
    }
    return local
  }

  async * #iterate<I extends string | Entry<T>> (
    page: (offset: number, limit: number) => Promise<I[]>,
    options?: IteratorOptions
  ): AsyncIterableIterator<I> {
    const batchSize = options?.batchSize ?? 10
    let offset = options?.offset ?? 0
    if (!Number.isSafeInteger(batchSize) || batchSize <= 0 || !Number.isSafeInteger(offset) || offset < 0) {
      throw new MemoriaError(
        'The batchSize must be a positive safe integer, and the offset must be a non-negative safe integer.',
        'MEMORIA_INVALID_OPTIONS'
      )
    }

    // Convert whole pages without fetching the next one until the consumer requests it.
    while (true) {
      const items = await this.#page(page(offset, batchSize))
      yield * items
      if (items.length < batchSize) {
        return
      }
      offset += items.length
    }
  }
}
