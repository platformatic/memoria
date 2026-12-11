import { MessageChannel, type MessagePort } from 'node:worker_threads'
import { Protocol } from '../src/shared.ts'

export function attachPort (name = 'default'): MessagePort {
  const { port1, port2 } = new MessageChannel()

  // Deliver the same connection message as a remote cache, without starting a second thread.
  process.emit('workerMessage', { type: Protocol.CONNECT, name, port: port2 }, 0)
  return port1
}
