import { MemoriaError } from '@platformatic/memoria'
import type { Client, ValkeyCacheOptions } from './types.ts'

export const registry = 'memoria:v2:caches'

export type DiscoveryOptions = Pick<ValkeyCacheOptions, 'connection' | 'nodes' | 'cluster'>

export interface ValkeyCacheInfo {
  prefix: string
  size: number
}

export function validateConnection ({ cluster, nodes, connection }: DiscoveryOptions): void {
  if ((cluster && !nodes) || nodes?.length === 0 || connection?.keyPrefix || cluster?.redisOptions?.keyPrefix) {
    throw new MemoriaError('Use prefix for key names and supply nodes for cluster mode.', 'MEMORIA_INVALID_OPTIONS')
  }
}

export function listValkeyCaches (options: DiscoveryOptions = {}): Promise<ValkeyCacheInfo[]> {
  return discover(options, 'list')
}

export async function pruneEmptyValkeyCaches (options: DiscoveryOptions = {}): Promise<string[]> {
  const removed = await discover(options, 'prune')
  return removed.map(cache => cache.prefix)
}

async function discover (options: DiscoveryOptions, mode: 'list' | 'prune'): Promise<ValkeyCacheInfo[]> {
  validateConnection(options)
  const { nodes, connection, cluster } = options
  const { Cluster, Redis } = await import('iovalkey')
  const config = { lazyConnect: true, enableAutoPipelining: true }
  const noRetry = (): null => null
  const client = nodes
    ? new Cluster(nodes, {
      ...cluster,
      ...config,
      scaleReads: 'master',
      redisOptions: { ...connection, ...cluster?.redisOptions },
      clusterRetryStrategy: noRetry
    })
    : new Redis({ ...connection, ...config, retryStrategy: noRetry })

  return readRegistry(client, mode)
    .catch((cause): never => {
      throw new MemoriaError('Valkey cache discovery failed.', 'MEMORIA_STORAGE_ERROR', cause)
    })
    .finally(() => client.disconnect())
}

async function readRegistry (client: Client, mode: 'list' | 'prune'): Promise<ValkeyCacheInfo[]> {
  await client.connect()
  const prefixes = await client.smembers(registry)
  const caches = await Promise.all(prefixes.map(async (prefix): Promise<ValkeyCacheInfo | undefined> => {
    const index = `${prefix}:v2:entries`
    const size = await client.hlen(index)
    if (mode === 'list') {
      return size > 0 ? { prefix, size } : undefined
    }

    if (size > 0 || !await client.srem(registry, prefix)) {
      return
    }
    // Restore the prefix if a writer registered it between HLEN and SREM.
    if (await client.hlen(index)) {
      await client.sadd(registry, prefix)
      return
    }
    return { prefix, size }
  }))
  return caches.filter(cache => cache !== undefined)
}
