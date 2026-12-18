import { type Cache, type Entry, type MemoryCacheOptions } from '@platformatic/memoria'
import type { Cluster, ClusterNode, ClusterOptions, Redis, RedisOptions } from 'iovalkey'

export type Client = Redis | Cluster

export type Serializer<T> = (value: T) => Buffer
export type Deserializer<T> = (bytes: Buffer) => T

export type Tracking = 'auto' | 'native' | 'pubsub'

export interface IndexListOptions {
  offset: number
  limit: number
  withValues?: boolean
}

export type Indexes = Map<string, Map<string, number>>

export interface Subscription {
  client: Redis
  ready: Promise<void>
  active: boolean
}

export interface ValkeyCacheOptions<T = unknown> extends Omit<MemoryCacheOptions<T>, 'name' | 'discoverable'> {
  prefix: string
  reconnectAttempts?: number
  reconnectInterval?: number | ((attempt: number) => number)
  cache?: Cache<Entry<T>>
  closeCache?: boolean
  connection?: RedisOptions
  cluster?: ClusterOptions
  nodes?: ClusterNode[]
  tracking?: Tracking
  serializer?: Serializer<T>
  deserializer?: Deserializer<T>
}
