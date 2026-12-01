import { parentPort, workerData } from 'node:worker_threads'
import {
  createProvider,
  createWorkerServer,
  Protocol,
  type ProviderAPI,
  type ProviderOperation,
  type ProviderResult
} from '../src/index.ts'
import { attachPort } from './ports.ts'

const inner = createProvider()
const provider: ProviderAPI = {
  get status () {
    return inner.status
  },
  async dispatch<O extends ProviderOperation> (operation: O, source: string): Promise<ProviderResult<unknown, O>> {
    if (workerData === 'hang' && operation.type === Protocol.GET && operation.key === 'wait') {
      parentPort!.postMessage('waiting')
      await new Promise<void>(() => {})
    }
    return inner.dispatch(operation, source)
  },
  subscribe: inner.subscribe.bind(inner),
  onClose: inner.onClose.bind(inner),
  close: inner.close.bind(inner)
}
const server = await createWorkerServer({ name: 'worker', provider, ownsProvider: true })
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
