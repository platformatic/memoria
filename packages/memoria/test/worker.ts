import { parentPort, workerData } from 'node:worker_threads'
import { MemoryCache, createWorkerServer, type Entry } from '../src/index.ts'
import { attachPort } from './ports.ts'

class HostedCache extends MemoryCache {
  override async get (key: string): Promise<Entry | undefined> {
    if (workerData === 'hang' && key === 'wait') {
      parentPort!.postMessage('waiting')
      await new Promise<void>(() => {})
    }
    return super.get(key)
  }
}

const server = await createWorkerServer({ name: 'worker', cache: new HostedCache(), closeCache: true })
parentPort!.on('message', async (message): Promise<void> => {
  if (message === 'close') {
    await server.close()
    parentPort!.postMessage('closed')
    parentPort!.close()
  }
})
if (workerData === 'messagePort') {
  const port = attachPort('worker')
  parentPort!.postMessage(port, [port])
} else {
  parentPort!.postMessage('ready')
}
