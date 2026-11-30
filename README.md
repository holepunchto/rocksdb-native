# rocksdb-native

<https://github.com/holepunchto/librocksdb> bindings for JavaScript.

```
npm i rocksdb-native
```

## Usage

```js
const RocksDB = require('rocksdb-native')

const db = new RocksDB('./example.db')

const w = db.write()
w.put('hello', 'world')
await w.flush()

const r = db.read()
const p = r.get('hello')
r.flush()

console.log(await p)
```

## Reclaiming space

`compact()` and `compactRange()` take `reclaim` for when the point of the compaction is to give disk space back, e.g. after deleting a range:

```js
await db.deleteRange(start, end)
await db.compactRange(start, end, { reclaim: true })
```

By default a compaction leaves the bottommost level alone and only collects blobs once the regular garbage collection thresholds are hit, so data that was deleted while it was pinned by a snapshot, and blob files that are mostly but not entirely dead, keep their space. `reclaim` forces both. It is more expensive, since the files get rewritten rather than skipped.

The underlying `bottommostLevelCompaction`, `blobGarbageCollectionPolicy` and `blobGarbageCollectionAgeCutoff` options remain available and take precedence over `reclaim` when passed explicitly.

## Block cache

`blockCache` bounds the memory the database spends caching blocks, index and filter data:

```js
const { LRUCache } = RocksDB

const db = new RocksDB('./example.db', { blockCache: new LRUCache(8 * 1024 * 1024) })
```

`LRUCache` takes `numShardBits`, `strictCapacityLimit`, `highPriPoolRatio` and `lowPriPoolRatio`. `HyperClockCache` is the lock-free alternative, which trades better CPU efficiency under parallel load for less strict cache priorities, and takes `estimatedEntryCharge` instead of the pool ratios.

One LRU cache of that size is created when the database opens and shared by every column family, so the number tells you the total. Without it each column family gets its own cache of RocksDB's default size, which cannot be bounded and grows with the number of column families.

Column families that set `blockCache: false` keep their own setting and stay out of the shared cache. Note that disabling the cache also requires `tableCacheIndexAndFilterBlocks: false`, as index and filter blocks have nowhere else to live.

## Durability

Writes return once the write-ahead log has been handed to the operating system, which is fast but leaves the last writes to be lost if the machine loses power. `sync` waits for the log to reach the disk instead:

```js
const db = new RocksDB('./example.db', { sync: true })
```

It is off by default. Every batch inherits the database's setting, and an individual batch can override it either way:

```js
const batch = db.write({ sync: false }) // do not wait, on a database that syncs
```

Waiting for the disk costs a great deal more than the write itself, so it is worth paying per write that actually needs it rather than for the database as a whole.

## License

Apache-2.0
