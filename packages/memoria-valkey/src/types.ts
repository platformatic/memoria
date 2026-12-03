import { type Cache, type MemoryCacheOptions } from '@platformatic/memoria'
import type { Cluster, ClusterNode, ClusterOptions, Redis, RedisOptions } from 'iovalkey'

export type Client = Redis | Cluster

export interface Serializer<T> {
  serialize (value: T): Buffer
  deserialize (bytes: Buffer): T
}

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

export interface ValkeyCacheOptions<T = unknown> extends MemoryCacheOptions {
  prefix: string
  connection?: RedisOptions
  cluster?: ClusterOptions
  nodes?: ClusterNode[]
  tracking?: Tracking
  serializer?: Serializer<T>
}

export interface NewValkeyServerOptions<T = unknown> extends ValkeyCacheOptions<T> {
  name: string
  cache?: never
}

export interface SharedValkeyServerOptions<T = unknown> {
  name: string
  cache: Cache<T>
}

export type ValkeyServerOptions<T = unknown> = NewValkeyServerOptions<T> | SharedValkeyServerOptions<T>
