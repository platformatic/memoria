import type { MessagePort } from 'node:worker_threads'
import type { SetOptions, TagFilter, Unsubscribe } from './types.ts'

export const kPortClosingListener = Symbol('plt.memoria.portClosingListener')
export const kPortMessagingListener = Symbol('plt.memoria.portMessagingListener')
export const kPortUnsubscribe = Symbol('plt.memoria.portUnsubscribe')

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

export interface PortWithListeners extends MessagePort {
  [kPortClosingListener]?: () => void
  [kPortMessagingListener]?: (message: unknown) => void
  [kPortUnsubscribe]?: Unsubscribe
}

export class MemoriaError extends Error {
  readonly code: string

  constructor (message: string, code: string, cause?: unknown) {
    super(message, { cause })
    this.code = code
  }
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
