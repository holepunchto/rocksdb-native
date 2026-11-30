exports.LRUCache = class RocksDBLRUCache {
  get type() {
    return 1
  }

  constructor(capacity, opts = {}) {
    const {
      numShardBits = -1,
      strictCapacityLimit = false,
      highPriPoolRatio = 0.5,
      lowPriPoolRatio = 0
    } = opts

    this.capacity = capacity
    this.numShardBits = numShardBits
    this.strictCapacityLimit = strictCapacityLimit
    this.highPriPoolRatio = highPriPoolRatio
    this.lowPriPoolRatio = lowPriPoolRatio
  }
}

exports.HyperClockCache = class RocksDBHyperClockCache {
  get type() {
    return 2
  }

  constructor(capacity, opts = {}) {
    const { estimatedEntryCharge = 0, numShardBits = -1, strictCapacityLimit = false } = opts

    this.capacity = capacity
    this.estimatedEntryCharge = estimatedEntryCharge
    this.numShardBits = numShardBits
    this.strictCapacityLimit = strictCapacityLimit
  }
}
