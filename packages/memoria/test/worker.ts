import { parentPort, workerData } from 'node:worker_threads'
import { Server } from '../src/index.ts'
import { attachPort } from './ports.ts'

const server = new Server({ name: 'worker' })
await server.start()
if (workerData === 'messagePort') {
  const port = attachPort('worker')
  parentPort!.postMessage(port, [port])
} else {
  parentPort!.postMessage('ready')
}
