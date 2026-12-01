import type { MessagePort, Transferable } from 'node:worker_threads'
import type { Protocol } from './shared.ts'

export type Unsubscribe = () => void

export type LifecycleStatus = 'ready' | 'closing' | 'closed'

export interface Deadline {
  id: string
  at: number
}

export interface CacheEvent {
  type: 'create' | 'update' | 'updateValidity' | 'delete' | 'expire'
  id: string
  source: string
}

export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
  source?: string
}

export type CacheListener = (event: CacheEvent) => void | Promise<void>

export type CloseListener = (error: Error | undefined) => void | Promise<void>

export type TagFilter = readonly (string | readonly string[])[]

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

// Providers return one page; caches build iterators from successive pages.
export interface ProviderListOptions extends ChildrenOptions {
  offset: number
  limit: number
}

export interface IteratorOptions extends ListOptions {
  batchSize?: number
  offset?: number
}

export interface GetOperation {
  type: typeof Protocol.GET
  key: string
  options?: GetOptions
}

export interface SetOperation<T = unknown> {
  type: typeof Protocol.SET
  key: string
  value: T
  options?: SetOptions
}

export interface DeleteOperation {
  type: typeof Protocol.DELETE
  key: string
}

export interface UpdateValidityOperation {
  type: typeof Protocol.UPDATE_VALIDITY
  key: string
  expiresAt: number | null
}

export interface ListOperation {
  type: typeof Protocol.LIST
  options: ProviderListOptions
}

export interface ListByTagsOperation {
  type: typeof Protocol.LIST_BY_TAGS
  tags: TagFilter
  options: ProviderListOptions
}

export interface ChildrenOperation {
  type: typeof Protocol.CHILDREN
  key: string
  options: ProviderListOptions
}

export interface ChildrenIteratorOptions extends IteratorOptions, ChildrenOptions {}

export type ListItem<T, O extends ListOptions> = O extends { withValues: true }
  ? Entry<T>
  : 'withValues' extends keyof O
    ? true extends O['withValues']
      ? string | Entry<T>
      : string
    : string

export type ProviderOperation<T = unknown> =

    | GetOperation
    | SetOperation<T>
    | DeleteOperation
    | UpdateValidityOperation
    | ListOperation
    | ListByTagsOperation
    | ChildrenOperation

export type ProviderResult<T, O extends ProviderOperation<T>> = O extends GetOperation
  ? Entry<T> | undefined
  : O extends ListOperation | ListByTagsOperation | ChildrenOperation
    ? ListItem<T, O['options']>[]
    : void

export interface Request<T = unknown> {
  type: string
  key?: string
  value?: T
  options?: GetOptions & SetOptions & ChildrenIteratorOptions
  tags?: TagFilter
  expiresAt?: number | null
}

export interface Message<T = unknown> extends Request<T> {
  id?: number
  source?: string
  result?: unknown
  error?: Error
  code?: string
  event?: CacheEvent
}

export interface SerializedMessage {
  message: unknown
  transferList?: Transferable[]
}

export interface ConnectRequest {
  type: typeof Protocol.CONNECT
  name: string
  port: MessagePort
}

export interface ProviderAPI<T = unknown> {
  readonly status: LifecycleStatus

  dispatch<O extends ProviderOperation<T>> (operation: O, source: string): Promise<ProviderResult<T, O>>
  subscribe (listener: CacheListener): Unsubscribe
  onClose (listener: CloseListener): Unsubscribe
  close (): Promise<void>
}

export interface CacheAPI<T = unknown> {
  readonly id: string
  readonly status: LifecycleStatus

  get (key: string, options?: GetOptions): Promise<Entry<T> | undefined>
  set (key: string, value: T, options?: SetOptions): Promise<void>
  delete (key: string): Promise<void>
  updateValidity (key: string, expiresAt: number | null): Promise<void>
  list<O extends ListOptions = {}> (options?: O): Promise<ListItem<T, O>[]>
  listByTags<O extends ListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]>
  children<O extends ChildrenOptions = {}> (key: string, options?: O): Promise<ListItem<T, O>[]>
  listIterator<O extends IteratorOptions = {}> (options?: O): AsyncIterableIterator<ListItem<T, O>>
  listByTagsIterator<O extends IteratorOptions = {}> (
    tags: TagFilter,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>>
  childrenIterator<O extends ChildrenIteratorOptions = {}> (
    key: string,
    options?: O
  ): AsyncIterableIterator<ListItem<T, O>>

  subscribe (listener: CacheListener): Unsubscribe
  onClose (listener: CloseListener): Unsubscribe
  close (): Promise<void>
}

export interface ServerAPI {
  readonly id: string
  readonly status: LifecycleStatus

  close (): Promise<void>
}

export interface ProviderOptions {
  ttl?: number
  staleTtl?: number
  maxEntries?: number
  expirationResolution?: number
}

export interface WorkerProviderOptions {
  threadId?: number
  messagePort?: MessagePort
  name?: string
  connectTimeout?: number
  requestTimeout?: number
}

export interface CacheOptions<T = unknown> extends ProviderOptions {
  provider?: ProviderAPI<T>
  /** Close a supplied provider with the cache. Internally created providers are always owned. */
  ownsProvider?: boolean
}

export interface ServerOptions<T = unknown> {
  provider?: ProviderAPI<T>
  /** Close a supplied provider with the server. Internally created providers are always owned. */
  ownsProvider?: boolean
  name?: string
}
