// msgpack5 7 returns Buffers and supports Map extensions, unlike the legacy community types.
declare module 'msgpack5' {
  export interface MsgPackOptions {
    mapExtension?: number
  }

  export interface MessagePack {
    encode (value: unknown): Buffer
    decode (bytes: Buffer): unknown
  }

  export default function msgpack5 (options?: MsgPackOptions): MessagePack
}
