import type { CacheEvent } from '@platformatic/memoria'
import { isValidName } from '@platformatic/memoria/validators'

interface PeerEvent extends CacheEvent {
  type: Exclude<CacheEvent['type'], 'expire'>
}

interface Invalidation {
  type: 'invalidate'
  id: string | null
}

export type ValkeyEvent = PeerEvent | Invalidation

export function entryPrefix (namespace: string): string {
  return `${namespace}entry::{`
}

export function entryKey (namespace: string, id: string): string {
  return `${entryPrefix(namespace)}${id}}`
}

export function childrenKey (namespace: string, id: string): string {
  return `${namespace}entry:children::{${id}}`
}

export function tagKey (namespace: string, tag: string): string {
  return `${namespace}tag::${tag}`
}

export function entryId (namespace: string, key: string): string | undefined {
  const prefix = entryPrefix(namespace)
  if (!key.startsWith(prefix) || !key.endsWith('}')) {
    return undefined
  }
  const id = key.slice(prefix.length, -1)
  return isValidName(id) ? id : undefined
}

export function encodeEvent (sender: string, event: CacheEvent): string {
  return JSON.stringify({ sender, event })
}

export function decodeEvent (payload: Buffer, self: string): PeerEvent | undefined {
  let envelope
  try {
    envelope = JSON.parse(payload.toString())
  } catch {
    return undefined
  }

  const event = envelope?.event
  if (
    typeof envelope?.sender === 'string' &&
    envelope.sender !== self &&
    isValidName(event?.id) &&
    typeof event.source === 'string' &&
    ['create', 'update', 'delete', 'updateValidity'].includes(event.type)
  ) {
    return event
  }
}
