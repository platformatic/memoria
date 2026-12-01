import { type ProviderAPI, type ProviderOptions } from '@platformatic/memoria'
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

export interface ValkeyProviderOptions<T = unknown> extends ProviderOptions {
  prefix: string
  connection?: RedisOptions
  cluster?: ClusterOptions
  nodes?: ClusterNode[]
  tracking?: Tracking
  serializer?: Serializer<T>
}

export interface NewValkeyServerOptions<T = unknown> extends ValkeyProviderOptions<T> {
  name: string
  provider?: never
}

export interface SharedValkeyServerOptions<T = unknown> {
  name: string
  provider: ProviderAPI<T>
}

export type ValkeyServerOptions<T = unknown> = NewValkeyServerOptions<T> | SharedValkeyServerOptions<T>
