import type { MessagePort } from 'node:worker_threads'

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
