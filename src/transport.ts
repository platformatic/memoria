import type { MessagePort, TransferListItem } from 'node:worker_threads'
import { Lifecycle, MemoriaError } from './lifecycle.ts'
import type { Request } from './provider.ts'
import type { CacheEvent } from './types.ts'

export const kSerialize = Symbol('plt.memoria.serialize')
export const kDeserialize = Symbol('plt.memoria.deserialize')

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

export abstract class Transport<T> extends Lifecycle {
  [kSerialize] (message: Message<T>): SerializedMessage {
    return { message }
  }

  [kDeserialize] (message: unknown): Message<T> {
    return message as Message<T>
  }

  protected send (port: MessagePort, payload: Message<T>) {
    try {
      const { message, transferList } = this[kSerialize](payload)
      port.postMessage(message, transferList)
    } catch (cause) {
      throw new MemoriaError('MEMORIA_SERIALIZATION_FAILED', cause)
    }
  }
}
