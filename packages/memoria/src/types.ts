import type { MessagePort, Transferable } from 'node:worker_threads'
import type { StandardSchemaV1 } from '@standard-schema/spec'
import type { Protocol } from './shared.ts'

export type Unsubscribe = () => void

export type LifecycleStatus = 'ready' | 'reconnecting' | 'closing' | 'closed'

export interface Deadline {
  id: string
  at: number
}

export interface TraversalContext {
  visited: Set<string>
  target: string
  reason: 'delete' | 'replace' | 'expire' | 'limit' | 'children'
  source?: string
}

export type CloseListener = (error: Error | undefined) => void | Promise<void>
export type DisconnectListener = (error: Error) => void | Promise<void>
export type ReconnectListener = () => void | Promise<void>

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

export interface BaseListOptions {
  withValues?: boolean
  expired?: boolean
  offset?: number
  limit?: number
}

export interface ChildrenOptions extends BaseListOptions {
  recursive?: boolean
}

export interface ListOptions extends ChildrenOptions {
  offset: number
  limit: number
}

export interface IteratorOptions extends BaseListOptions {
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
  options: ListOptions
}

export interface ListByTagsOperation {
  type: typeof Protocol.LIST_BY_TAGS
  tags: TagFilter
  options: ListOptions
}

export interface ChildrenOperation {
  type: typeof Protocol.CHILDREN
  key: string
  options: ListOptions
}

export interface ChildrenIteratorOptions extends IteratorOptions, ChildrenOptions {}

export type ListItem<T, O extends BaseListOptions> = O extends { withValues: true }
  ? Entry<T>
  : 'withValues' extends keyof O
    ? true extends O['withValues']
      ? string | Entry<T>
      : string
    : string

export type Operation<T = unknown> =

    | GetOperation
    | SetOperation<T>
    | DeleteOperation
    | UpdateValidityOperation
    | ListOperation
    | ListByTagsOperation
    | ChildrenOperation

export type Response<T, O extends Operation<T>> = O extends GetOperation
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

export interface Cache<T = unknown> {
  readonly id: string
  readonly status: LifecycleStatus

  get (key: string, options?: GetOptions): Promise<Entry<T> | undefined>
  set (key: string, value: T, options?: SetOptions): Promise<void>
  delete (key: string): Promise<void>
  updateValidity (key: string, expiresAt: number | null): Promise<void>
  list<O extends BaseListOptions = {}> (options?: O): Promise<ListItem<T, O>[]>
  listByTags<O extends BaseListOptions = {}> (tags: TagFilter, options?: O): Promise<ListItem<T, O>[]>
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

  onDisconnect? (listener: DisconnectListener): Unsubscribe
  onReconnect? (listener: ReconnectListener): Unsubscribe
  onClose (listener: CloseListener): Unsubscribe
  close (): Promise<void>
  [Symbol.asyncDispose] (): Promise<void>
}

export interface Server {
  readonly id: string
  readonly status: LifecycleStatus

  close (): Promise<void>
  [Symbol.asyncDispose] (): Promise<void>
}

export interface CacheOptions<T = unknown> {
  schema?: StandardSchemaV1<NoInfer<T>, T>
}

export interface MemoryCacheOptions<T = unknown> extends CacheOptions<T> {
  ttl?: number
  staleTtl?: number
  maxEntries?: number
  expirationResolution?: number
}

export interface WorkerCacheOptions<T = unknown> extends CacheOptions<T> {
  threadId?: number | (() => number | Promise<number>)
  messagePort?: MessagePort | (() => MessagePort | Promise<MessagePort>)
  reconnectAttempts?: number
  reconnectInterval?: number | ((attempt: number) => number)
  name?: string
  connectTimeout?: number
  requestTimeout?: number
}

export interface ServerOptions<T = unknown> {
  cache?: Cache<T>
  closeCache?: boolean
  name?: string
}
