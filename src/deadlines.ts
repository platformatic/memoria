import { Heap } from 'mnemonist'

interface Deadline {
  id: string
  at: number
}

function compare (left: Deadline, right: Deadline) {
  return left.at - right.at
}

/* The heap orders deadlines by time. The map identifies the one live record for each key. */
export class Deadlines {
  #heap: Heap<Deadline>
  #current: Map<string, Deadline>

  constructor () {
    this.#heap = new Heap(compare)
    this.#current = new Map()
  }

  /* Peeks at the earliest live deadline without consuming it, or returns undefined if none remain. */
  get first (): Deadline | undefined {
    // Compare by identity: even a renewal for the same timestamp supersedes the old record.
    let first = this.#heap.peek()
    while (first && this.#current.get(first.id) !== first) {
      this.#heap.pop()
      first = this.#heap.peek()
    }

    return first
  }

  /* Schedules or renews a deadline. Passing null cancels it by dropping its live record from the map. */
  set (id: string, at: number | null) {
    if (at === null) {
      this.#current.delete(id)
    } else {
      const deadline = { id, at }
      this.#current.set(id, deadline)
      this.#heap.push(deadline)
    }

    // Rebuild from live records when stale ones outnumber them, even if none have reached the front.
    if (this.#heap.size > 2 * this.#current.size) {
      this.#heap = Heap.from(this.#current.values(), compare)
    }
  }
}
