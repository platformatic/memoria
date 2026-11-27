export interface Entry<T = unknown> {
  id: string
  value: T
  parentIds: string[]
  tags: string[]
  createdAt: number
  updatedAt: number
  staleAt: number | null
  expiresAt: number | null
}

export type TagFilter = readonly (string | readonly string[])[]

export interface GetOptions {
  allowStale?: boolean
}

export interface SetOptions {
  parentIds?: readonly string[]
  tags?: readonly string[]
  ttl?: number
  staleTtl?: number
}

export interface ListOptions {
  withValues?: boolean
  expired?: boolean
}

export interface ChildrenOptions extends ListOptions {
  recursive?: boolean
}

export interface IteratorOptions extends ListOptions {
  batchSize?: number
  offset?: number
}

export interface ChildrenIteratorOptions extends IteratorOptions, ChildrenOptions {}

export type ListItem<T, O extends ListOptions> = O extends { withValues: true }
  ? Entry<T>
  : 'withValues' extends keyof O
    ? true extends O['withValues']
      ? string | Entry<T>
      : string
    : string

export interface CacheEvent {
  type: 'create' | 'update' | 'updateValidity' | 'delete' | 'expire'
  id: string
  source: string
}

export type CacheListener = (event: CacheEvent) => void
export type DisconnectListener = (error: Error) => void
export type Unsubscribe = () => void

export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
  source?: string
}

export type StorageEvent = ExcludeEvent | Invalidation

interface ExcludeEvent extends CacheEvent {
  type: Exclude<CacheEvent['type'], 'expire'>
}

interface Invalidation {
  type: 'invalidate'
  id: string | null
}

export type StorageListener = (event: StorageEvent) => void

export interface StorageGetOptions {
  withValue?: boolean
}

export interface StorageListOptions {
  offset: number
  limit: number
  withValues?: boolean
}

export interface Storage<T = unknown> {
  readonly initialized: boolean

  initialize (): Promise<void>
  close (): Promise<void>
  subscribe (listener: StorageListener): void

  get (id: string, options?: StorageGetOptions): Promise<Entry<T> | undefined>
  set (entry: Entry<T>): Promise<void>
  delete (id: string): Promise<void>
  updateValidity (id: string, expiresAt: number | null): Promise<void>

  list (options: StorageListOptions): Promise<(string | Entry<T>)[]>
  listByTags (tags: TagFilter, options: StorageListOptions): Promise<(string | Entry<T>)[]>
  children (id: string, options: StorageListOptions): Promise<(string | Entry<T>)[]>

  publish (event: CacheEvent): Promise<void>
}

export interface ProviderOptions<T = unknown> {
  ttl?: number
  staleTtl?: number
  maxEntries?: number
  expirationResolution?: number
  storage?: Storage<T>
}
