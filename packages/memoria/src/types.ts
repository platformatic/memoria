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

export type CacheListener = (event: CacheEvent) => void | Promise<void>
export type Unsubscribe = () => void

export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
  source?: string
}

export interface ProviderOptions {
  ttl?: number
  staleTtl?: number
  maxEntries?: number
  expirationResolution?: number
}
