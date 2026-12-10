const ReadyResource = require('ready-resource')
const RefCounter = require('refcounter')
const rrp = require('resolve-reject-promise')
const SignalPromise = require('signal-promise')
const c = require('compact-encoding')
const { ReadBatch, WriteBatch } = require('./batch')
const ColumnFamily = require('./column-family')
const binding = require('../binding')
const constants = require('./constants')

const MAX_BATCH_REUSE = 64
const empty = Buffer.alloc(0)

module.exports = class RocksDBState extends ReadyResource {
  constructor(db, path, opts) {
    super()

    const {
      columnFamily = new ColumnFamily('default', opts),
      columnFamilies = [],
      readOnly = false,
      createIfMissing = true,
      createMissingColumnFamilies = true,
      maxBackgroundJobs = 6,
      bytesPerSync = 1048576,
      maxOpenFiles = -1,
      useDirectReads = false,
      avoidUnnecessaryBlockingIO = false,
      skipStatsUpdateOnOpen = false,
      useDirectIOForFlushAndCompaction = false,
      maxFileOpeningThreads = 16,
      lock = null,
      sync = false,
      walRecoveryMode = constants.walRecoveryMode.POINT_IN_TIME,
      bestEffortsRecovery = false,
      enableStatistics = false,
      statsLevel = constants.statsLevel.EXCEPT_HISTOGRAM_OR_TIMERS,
      walTtlSeconds = 0,
      walSizeLimitMegabytes = 0,
      avoidFlushDuringShutdown = false,
      walFilterPrefixes = [],
      blockCache = null,
      allowConcurrentMemtableWrite = true
    } = opts

    this.path = path
    this.db = db
    this.sync = sync
    this.handles = new RefCounter()
    this.io = new RefCounter()
    this.sessions = []
    this.columnFamilies = [columnFamily]
    this.deferSnapshotInit = true
    this.resumed = null
    this.stats = {
      gets: 0,
      puts: 0,
      deletes: 0,
      rangeDeletes: 0,
      readBatches: 0,
      writeBatches: 0
    }

    this._suspended = false
    this._suspending = false
    this._updating = false
    this._flushingWAL = null
    this._updatingSignal = new SignalPromise()
    this._columnsFlushed = false
    this._lock = lock
    this._readBatches = []
    this._writeBatches = []

    for (const columnFamily of columnFamilies) {
      this.columnFamilies.push(
        typeof columnFamily === 'string' ? new ColumnFamily(columnFamily, opts) : columnFamily
      )
    }

    const blockCacheArguments = [0, 0, 0, -1, false, 0, 0]

    if (typeof blockCache === 'object' && blockCache !== null) {
      blockCacheArguments[0] = blockCache.type
      blockCacheArguments[1] = blockCache.capacity
      blockCacheArguments[3] = blockCache.numShardBits
      blockCacheArguments[4] = blockCache.strictCapacityLimit

      switch (blockCache.type) {
        case 1: // LRU cache
          blockCacheArguments[5] = blockCache.highPriPoolRatio
          blockCacheArguments[6] = blockCache.lowPriPoolRatio
          break
        case 2: // Hyper clock cache
          blockCacheArguments[2] = blockCache.estimatedEntryCharge
          break
      }
    }

    this._handle = binding.init(
      readOnly,
      createIfMissing,
      createMissingColumnFamilies,
      maxBackgroundJobs,
      bytesPerSync,
      maxOpenFiles,
      useDirectReads,
      avoidUnnecessaryBlockingIO,
      skipStatsUpdateOnOpen,
      useDirectIOForFlushAndCompaction,
      maxFileOpeningThreads,
      walRecoveryMode,
      bestEffortsRecovery,
      enableStatistics,
      statsLevel,
      walTtlSeconds,
      walSizeLimitMegabytes,
      avoidFlushDuringShutdown,
      walFilterPrefixes.map(encodePrefix),
      ...blockCacheArguments,
      allowConcurrentMemtableWrite
    )
  }

  createReadBatch(db, opts) {
    if (this._readBatches.length === 0) return new ReadBatch(db, opts)
    const batch = this._readBatches.pop()
    batch._reuse(db, opts)
    return batch
  }

  createWriteBatch(db, opts) {
    if (this._writeBatches.length === 0) return new WriteBatch(db, opts)
    const batch = this._writeBatches.pop()
    batch._reuse(db, opts)
    return batch
  }

  freeBatch(batch, writable) {
    if (batch._capacity > 16) return
    const queue = writable ? this._writeBatches : this._readBatches
    if (queue.length >= MAX_BATCH_REUSE) return
    queue.push(batch)
  }

  addSession(db) {
    db._index = this.sessions.push(db) - 1
    if (db._snapshot) db._snapshot.ref()
  }

  removeSession(db) {
    const head = this.sessions.pop()
    if (head !== db) this.sessions[(head._index = db._index)] = head
    db._index = -1
    if (db._snapshot) db._snapshot.unref()
  }

  upsertColumnFamily(c) {
    if (typeof c === 'string') {
      let col = this.getColumnFamilyByName(c)
      if (col) return col
      col = this.columnFamilies[0].cloneSettings(c)
      this.columnFamilies.push(col)
      return col
    }

    if (this.columnFamilies.includes(c)) return c
    this.columnFamilies.push(c)
    return c
  }

  getColumnFamily(c) {
    if (!c) return this.columnFamilies[0]
    if (!this._columnsFlushed) return this.upsertColumnFamily(c)

    if (typeof c !== 'string') return c

    const col = this.getColumnFamilyByName(c)
    if (col === null) throw new Error('Unknown column family')
    return col
  }

  getColumnFamilyByName(name) {
    for (const col of this.columnFamilies) {
      if (col.name === name) return col
    }
    return null
  }

  async _open() {
    await Promise.resolve() // Allow column families to populate if on-demand

    if (this._lock) await this._lock.ready()

    const req = { resolve: null, reject: null, handle: null }

    const promise = new Promise((resolve, reject) => {
      req.resolve = resolve
      req.reject = reject
    })

    this._columnsFlushed = true

    const lock = this._lock === null ? -1 : this._lock.transfer()

    req.handle = binding.open(
      this._handle,
      this,
      this.path,
      this.columnFamilies.map((c) => c._handle),
      lock,
      req,
      onopen
    )

    await promise

    this.deferSnapshotInit = false

    for (const session of this.sessions) {
      if (session._snapshot) session._snapshot._init()
    }

    function onopen(err) {
      if (err) req.reject(err)
      else req.resolve()
    }
  }

  async _close() {
    while (this._updating) await this._updatingSignal.wait()
    if (this.resumed) this.resumed.resolve(false)

    while (!this.io.isIdle()) await this.io.idle()
    while (!this.handles.isIdle()) await this.handles.idle()

    while (this.sessions.length > 0) {
      await this.sessions[this.sessions.length - 1].close()
    }

    for (const columnFamily of this.columnFamilies) columnFamily.destroy()

    const req = { resolve: null, reject: null, handle: null }

    const promise = new Promise((resolve, reject) => {
      req.resolve = resolve
      req.reject = reject
    })

    req.handle = binding.close(this._handle, req, onclose)

    try {
      await promise
    } finally {
      if (this._lock) await this._lock.close()
    }

    function onclose(err) {
      if (err) req.reject(err)
      else req.resolve()
    }
  }

  async flush(db, opts) {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => {
      const req = { resolve: null, reject: null, handle: null }

      const promise = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      req.handle = binding.flush(this._handle, db._columnFamily._handle, req, onflush)

      return promise

      function onflush(err) {
        if (err) req.reject(err)
        else req.resolve()
      }
    })
  }

  suspend() {
    this._suspending = true
    return this.update()
  }

  resume() {
    this._suspending = false
    return this.update()
  }

  async update() {
    while (this._updating) await this._updatingSignal.wait()
    if (this._suspending === this._suspended || this.closing) return
    this._updating = true
    try {
      if (this._suspending) await this._suspend()
      else await this._resume()
    } finally {
      this._updating = false
      this._updatingSignal.notify()
    }
  }

  async waitForResume() {
    while (this.resumed !== null) {
      this.io.dec()
      const resumed = await this.resumed.promise
      this.io.inc()
      if (resumed === false) return false
    }
    return true
  }

  async _runWithIO(fn) {
    this.io.inc()

    try {
      if (this.resumed !== null) {
        const resumed = await this.waitForResume()
        if (!resumed) throw new Error('RocksDB session is closed')
      }

      return await fn()
    } finally {
      this.io.dec()
    }
  }

  async _suspend() {
    if (this._suspended === true) return
    if (this.opened === false) await this.ready()

    this.resumed = rrp()
    while (!this.io.isIdle()) await this.io.idle()
    this.io.inc()

    const req = { resolve: null, reject: null, handle: null }

    const promise = new Promise((resolve, reject) => {
      req.resolve = resolve
      req.reject = reject
    })

    try {
      req.handle = binding.suspend(this._handle, req, onsuspend)

      await promise

      this._suspended = true
    } catch (err) {
      const resumed = this.resumed
      this.resumed = null
      resumed.resolve(true)
      throw err
    } finally {
      this.io.dec()
    }

    function onsuspend(err) {
      if (err) req.reject(err)
      else req.resolve()
    }
  }

  async _resume() {
    if (this._suspended === false) return

    const req = { resolve: null, reject: null, handle: null }

    const promise = new Promise((resolve, reject) => {
      req.resolve = resolve
      req.reject = reject
    })

    req.handle = binding.resume(this._handle, req, onresume)

    await promise

    this._suspended = false

    const resumed = this.resumed
    this.resumed = null
    resumed.resolve(true)

    function onresume(err) {
      if (err) req.reject(err)
      else req.resolve()
    }
  }

  async compact(db, opts) {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => {
      const {
        exclusive,
        blobGarbageCollectionPolicy,
        blobGarbageCollectionAgeCutoff,
        bottommostLevelCompaction
      } = compactionOptions(opts)

      const req = { resolve: null, reject: null, handle: null }

      const promise = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      req.handle = binding.compact(
        this._handle,
        db._columnFamily._handle,
        exclusive,
        blobGarbageCollectionPolicy,
        blobGarbageCollectionAgeCutoff,
        bottommostLevelCompaction,
        req,
        oncompact
      )

      return promise

      function oncompact(err) {
        if (err) req.reject(err)
        else req.resolve()
      }
    })
  }

  async compactRange(db, start, end, opts) {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => {
      const {
        exclusive,
        blobGarbageCollectionPolicy,
        blobGarbageCollectionAgeCutoff,
        bottommostLevelCompaction
      } = compactionOptions(opts)

      start = this._encodeKey(start)
      end = this._encodeKey(end)

      const req = { resolve: null, reject: null, handle: null, start, end }

      const promise = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      req.handle = binding.compactRange(
        this._handle,
        db._columnFamily._handle,
        start,
        end,
        exclusive,
        blobGarbageCollectionPolicy,
        blobGarbageCollectionAgeCutoff,
        bottommostLevelCompaction,
        req,
        oncompactrange
      )

      return promise

      function oncompactrange(err) {
        if (err) req.reject(err)
        else req.resolve()
      }
    })
  }

  async approximateSize(db, start, end, opts) {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => {
      const { includeMemtables = false, includeFiles = true, filesSizeErrorMargin = -1 } = opts

      start = this._encodeKey(start)
      end = this._encodeKey(end)

      const req = { resolve: null, reject: null, handle: null, start, end }

      const promise = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      req.handle = binding.approximateSize(
        this._handle,
        db._columnFamily._handle,
        start,
        end,
        includeMemtables,
        includeFiles,
        filesSizeErrorMargin,
        req,
        onapproximatesize
      )

      return promise

      function onapproximatesize(err, result) {
        if (err) req.reject(err)
        else req.resolve(result)
      }
    })
  }

  async currentWalFile() {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => {
      const req = { resolve: null, reject: null, handle: null }

      const promise = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      req.handle = binding.currentWalFile(this._handle, req, oncurrentwalfile)

      return promise

      function oncurrentwalfile(err, path, number, type, startSequence, size) {
        if (err) req.reject(err)
        else req.resolve({ path, number, type, startSequence, size })
      }
    })
  }

  async flushWAL() {
    if (this.opened === false) await this.ready()

    return this._runWithIO(async () => {
      try {
        await this._flushingWAL
      } catch {
        // thrown to previous caller
      }

      if (this._flushingWAL) return this._flushingWAL

      const req = { resolve: null, reject: null, handle: null }

      this._flushingWAL = new Promise((resolve, reject) => {
        req.resolve = resolve
        req.reject = reject
      })

      try {
        try {
          req.handle = binding.flushWal(this._handle, req, onflushwal)
        } catch (err) {
          req.reject(err) // reject promise for synchronous throws
        }

        await this._flushingWAL
      } finally {
        this._flushingWAL = null
      }

      function onflushwal(err) {
        if (err) req.reject(err)
        else req.resolve()
      }
    })
  }

  async getStatsLevel() {
    if (this.opened === false) await this.ready()

    return binding.statsLevelGet(this._handle)
  }

  async setStatsLevel(level) {
    if (this.opened === false) await this.ready()

    binding.statsLevelSet(this._handle, level)
  }

  async getProperty(name, db = this.db) {
    if (this.opened === false) await this.ready()

    return this._runWithIO(() => binding.propertyGet(this._handle, db._columnFamily._handle, name))
  }

  _encodeKey(k) {
    if (this.db._keyEncoding) return c.encode(this.db._keyEncoding, k)
    if (typeof k === 'string') return Buffer.from(k)
    if (k === null) return empty
    return k
  }

  diagnostics() {
    return {
      suspended: this._suspended,
      suspending: this._suspending,
      updating: this._updating,
      resumedPending: this.resumed !== null,
      io: this.io.count,
      handles: this.handles.count,
      sessions: this.sessions.length
    }
  }
}

function encodePrefix(prefix) {
  if (typeof prefix === 'string') return Buffer.from(prefix)
  return prefix
}

// `reclaim` compacts to give the space back: without it the bottommost level
// is left alone, so keys deleted long ago keep their files, and dead blobs are
// only rewritten once the regular garbage collection thresholds are hit.
function compactionOptions(opts) {
  const defaults = opts.reclaim
    ? {
        blobGarbageCollectionPolicy: constants.garbageCollectionPolicy.FORCE,
        blobGarbageCollectionAgeCutoff: 1,
        bottommostLevelCompaction: constants.bottommostLevelCompaction.FORCE_OPTIMIZED
      }
    : {
        blobGarbageCollectionPolicy: constants.garbageCollectionPolicy.DEFAULT,
        blobGarbageCollectionAgeCutoff: 0.25,
        bottommostLevelCompaction: constants.bottommostLevelCompaction.NONE
      }

  const {
    exclusive = false,
    blobGarbageCollectionPolicy = defaults.blobGarbageCollectionPolicy,
    blobGarbageCollectionAgeCutoff = defaults.blobGarbageCollectionAgeCutoff,
    bottommostLevelCompaction = defaults.bottommostLevelCompaction
  } = opts

  return {
    exclusive,
    blobGarbageCollectionPolicy,
    blobGarbageCollectionAgeCutoff,
    bottommostLevelCompaction
  }
}
