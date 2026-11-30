import type { MessagePort, TransferListItem } from 'node:worker_threads'
import type { CacheEvent, ChildrenIteratorOptions, GetOptions, SetOptions, TagFilter } from './types.ts'

export class MemoriaError extends Error {
  readonly code: string

  constructor (message: string, code: string, cause?: unknown) {
    super(message, { cause })
    this.code = code
  }
}

export const kDispatch = Symbol('plt.memoria.dispatch')
export const kPortClosingListener = Symbol('plt.memoria.portClosingListener')
export const kPortMessagingListener = Symbol('plt.memoria.portMessagingListener')
export const kUnsubscribe = Symbol('plt.memoria.unsubscribe')

export const Protocol = {
  CONNECT: 'plt.memoria.connect',
  READY: 'plt.memoria.ready',
  SUBSCRIBE: 'plt.memoria.subscribe',
  UNSUBSCRIBE: 'plt.memoria.unsubscribe',
  EVENT: 'plt.memoria.event',
  RESPONSE: 'plt.memoria.response',
  ERROR: 'plt.memoria.error',
  GET: 'plt.memoria.get',
  SET: 'plt.memoria.set',
  DELETE: 'plt.memoria.delete',
  UPDATE_VALIDITY: 'plt.memoria.updateValidity',
  LIST: 'plt.memoria.list',
  LIST_BY_TAGS: 'plt.memoria.listByTags',
  CHILDREN: 'plt.memoria.children'
} as const

export interface ConnectRequest {
  type: typeof Protocol.CONNECT
  name: string
  port: MessagePort
}

export interface PortWithListeners extends MessagePort {
  [kPortClosingListener]?: () => void
  [kPortMessagingListener]?: (message: unknown) => void
}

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
  transferList?: TransferListItem[]
}

export function isValidName (value: unknown, allowEmpty = false): value is string {
  return typeof value === 'string' && (allowEmpty || value.length > 0) && value.isWellFormed() && !/[{}]|::/.test(value)
}

export function validateName (value: unknown, kind: 'id' | 'parentId' | 'tag' | 'prefix'): void {
  if (!isValidName(value, kind === 'tag')) {
    const nonEmpty = kind === 'tag' ? '' : 'non-empty, '
    throw new MemoriaError(
      `The ${kind} must be a ${nonEmpty}well-formed string without "{", "}" or "::".`,
      'MEMORIA_INVALID_OPTIONS'
    )
  }
}

export function validateEntryNames (id: string, options: SetOptions): void {
  validateName(id, 'id')
  for (const parent of options.parentIds ?? []) {
    validateName(parent, 'parentId')
  }
  for (const tag of options.tags ?? []) {
    validateName(tag, 'tag')
  }
}

export function validateTagFilter (tags: TagFilter): void {
  for (const group of tags) {
    if (typeof group === 'string') {
      validateName(group, 'tag')
    } else {
      for (const tag of group) {
        validateName(tag, 'tag')
      }
    }
  }
}
