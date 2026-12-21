const test = require('brittle')
const fs = require('fs')
const path = require('path')
const c = require('compact-encoding')
const FDLock = require('fd-lock')
const RocksDB = require('.')

test('open + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.close()
})

test('create + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.close()
})

test('open, path with NUL', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(`${dir}\0/../other`)
  await t.exception.all(db.ready(), /null bytes/)

  t.alike(fs.readdirSync(dir), [], 'nothing was created')
})

test('open, path that is too long', async (t) => {
  const db = new RocksDB(path.join(await t.tmp(), 'a'.repeat(5000)))
  await t.exception(db.ready(), /name too long/)
})

test('column family name with a NUL', async (t) => {
  const db = new RocksDB(await t.tmp())
  t.teardown(() => db.close())

  t.exception.all(() => db.columnFamily('a\0b'), TypeError)
})

test('write + read', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await t.execution(p)
  }
  {
    const batch = db.read()
    const p = batch.get('hello')
    await batch.flush()
    batch.destroy()
    t.alike(await p, Buffer.from('world'))
  }

  await db.close()
})

test('write + read multiple batches', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await t.execution(p)
  }

  for (let i = 0; i < 50; i++) {
    const batch = db.read()
    const p = batch.get('hello')
    await batch.flush()
    batch.destroy()
    t.alike(await p, Buffer.from('world'))
  }

  await db.close()
})

test('write + read multiple', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = []

    for (let i = 0; i < 100; i++) {
      p.push(batch.put(`${i}`, `${i}`))
    }

    await batch.flush()
    batch.destroy()

    await t.execution(await Promise.all(p))
  }
  {
    const batch = db.read()
    const p = []

    for (let i = 0; i < 100; i++) {
      p.push(batch.get(`${i}`))
    }

    await batch.flush()
    batch.destroy()

    t.alike(
      await Promise.all(p),
      new Array(100).fill(0).map((_, i) => Buffer.from(`${i}`))
    )
  }

  await db.close()
})

test('write + flush', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  const p = batch.put('hello', 'world')
  await batch.flush()
  batch.destroy()
  await t.execution(p)

  await db.flush()
  await db.close()
})

test('read missing', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.read()
  const p = batch.get('hello')
  await batch.flush()
  batch.destroy()
  t.alike(await p, null)

  await db.close()
})

test('read + autoDestroy', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.read({ autoDestroy: true })
  const p = batch.get('hello')
  await batch.flush()
  t.alike(await p, null)

  await db.close()
})

test('read with snapshot', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await t.execution(p)
  }

  const snapshot = db.snapshot()

  {
    const batch = db.write()
    const p = batch.put('hello', 'earth')
    await batch.flush()
    batch.destroy()
    await t.execution(p)
  }
  {
    const batch = snapshot.read()
    const p = batch.get('hello')
    await batch.flush()
    batch.destroy()
    t.alike(await p, Buffer.from('world'))
  }

  await snapshot.close()
  await db.close()
})

test('delete range', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    batch.put('aa', 'aa')
    batch.put('ab', 'ab')
    batch.put('ba', 'ba')
    batch.put('bb', 'bb')
    batch.put('bc', 'bc')
    batch.put('ac', 'ac')
    await batch.flush()

    batch.deleteRange('a', 'b')
    await batch.flush()
    batch.destroy()
  }
  {
    const batch = db.read()
    const p = []
    p.push(batch.get('aa'))
    p.push(batch.get('ab'))
    p.push(batch.get('ac'))
    p.push(batch.get('ba'))
    p.push(batch.get('bb'))
    p.push(batch.get('bc'))
    await batch.flush()
    batch.destroy()

    t.alike(await Promise.all(p), [
      null,
      null,
      null,
      Buffer.from('ba'),
      Buffer.from('bb'),
      Buffer.from('bc')
    ])
  }

  await db.close()
})

test('delete range, end does not exist', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    batch.put('aa', 'aa')
    batch.put('ab', 'ab')
    batch.put('ac', 'ac')
    await batch.flush()

    batch.deleteRange('a', 'b')
    await batch.flush()
    batch.destroy()
  }
  {
    const batch = db.read()
    const p = []
    p.push(batch.get('aa'))
    p.push(batch.get('ab'))
    p.push(batch.get('ac'))
    await batch.flush()
    batch.destroy()

    t.alike(await Promise.all(p), [null, null, null])
  }

  await db.close()
})

test('prefix iterator', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of db.iterator({ gte: 'a', lt: 'b' })) {
    entries.push(entry)
  }

  t.alike(entries, [
    { key: Buffer.from('aa'), value: Buffer.from('aa') },
    { key: Buffer.from('ab'), value: Buffer.from('ab') },
    { key: Buffer.from('ac'), value: Buffer.from('ac') }
  ])

  await db.close()
})

test('values option', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', '')
  batch.put('ab', '')
  batch.put('ba', '')
  batch.put('bb', '')
  batch.put('ac', '')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of db.iterator({ gte: 'a', lt: 'b', values: false })) {
    entries.push(entry)
  }

  t.alike(entries, [
    { key: Buffer.from('aa'), value: null },
    { key: Buffer.from('ab'), value: null },
    { key: Buffer.from('ac'), value: null }
  ])

  await db.close()
})

test('key iterator', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', '')
  batch.put('ab', '')
  batch.put('ba', '')
  batch.put('bb', '')
  batch.put('ac', '')
  await batch.flush()
  batch.destroy()

  const keys = []

  for await (const key of db.keys({ gte: 'a', lt: 'b' })) {
    keys.push(key)
  }

  t.alike(keys, [Buffer.from('aa'), Buffer.from('ab'), Buffer.from('ac')])

  await db.close()
})

test('manual compaction', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  await db.compactRange('ab', 'bb')
  await db.compactRange('bb', { exclusive: true })
  await db.compactRange()

  t.pass()

  await db.close()
})

test('manual compaction, buffer keys', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  for (const keys of [
    ['a', 'b', 'c'],
    ['m', 'n', 'o'],
    ['x', 'y', 'z']
  ]) {
    for (const key of keys) await db.put(key, key)
    await db.flush()
  }

  t.is(await db.getProperty('rocksdb.num-files-at-level0'), '3')

  await db.compactRange(Buffer.from('x'))

  t.is(await db.getProperty('rocksdb.num-files-at-level0'), '2')

  await db.compactRange(Buffer.from('a'), Buffer.from('c'))

  t.is(await db.getProperty('rocksdb.num-files-at-level0'), '1')

  await db.close()
})

test('manual compaction, buffer keys with options', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('a', 'a')
  await db.put('b', 'b')
  await db.flush()

  const snapshot = db.snapshot()

  await db.put('a', 'aa')
  await db.flush()

  await db.compactRange()
  await snapshot.close()

  t.is(await db.getProperty('rocksdb.estimate-num-keys'), '3')

  await db.compactRange(Buffer.from('a'), Buffer.from('b'), {
    bottommostLevelCompaction: RocksDB.constants.bottommostLevelCompaction.FORCE
  })

  t.is(await db.getProperty('rocksdb.estimate-num-keys'), '2')

  await db.close()
})

test('approximate size', async (t) => {
  t.plan(2)

  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  {
    const result = await db.approximateSize('aa', 'bb', {
      includeMemtables: true,
      includeFiles: true
    })

    t.ok(result > 0)
  }

  {
    await t.exception(async () => {
      await db.approximateSize('aa', 'bb', {
        includeMemtables: false,
        includeFiles: false
      })
    }, /Invalid options/)
  }

  await db.close()
})

test('prefix iterator, reverse', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of db.iterator({ gte: 'a', lt: 'b' }, { reverse: true })) {
    entries.push(entry)
  }

  t.alike(entries, [
    { key: Buffer.from('ac'), value: Buffer.from('ac') },
    { key: Buffer.from('ab'), value: Buffer.from('ab') },
    { key: Buffer.from('aa'), value: Buffer.from('aa') }
  ])

  await db.close()
})

test('prefix iterator, reverse with limit', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of db.iterator({ gte: 'a', lt: 'b' }, { reverse: true, limit: 1 })) {
    entries.push(entry)
  }

  t.alike(entries, [{ key: Buffer.from('ac'), value: Buffer.from('ac') }])

  await db.close()
})

test('iterator with encoding', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const session = db.session({ keyEncoding: c.string, valueEncoding: c.string })
  const batch = session.write()
  batch.put('a', 'hello')
  batch.put('b', 'world')
  batch.put('c', '!')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of session.iterator({ gte: 'a', lt: 'c' })) {
    entries.push(entry)
  }

  t.alike(entries, [
    { key: 'a', value: 'hello' },
    { key: 'b', value: 'world' }
  ])

  await session.close()
  await db.close()
})

test('iterator with snapshot', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ac', 'ac')
  await batch.flush()

  const snapshot = db.snapshot()

  batch.put('aa', 'ba')
  batch.put('ab', 'bb')
  batch.put('ac', 'bc')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of snapshot.iterator({ gte: 'a', lt: 'b' })) {
    entries.push(entry)
  }

  await snapshot.close()

  t.alike(entries, [
    { key: Buffer.from('aa'), value: Buffer.from('aa') },
    { key: Buffer.from('ab'), value: Buffer.from('ab') },
    { key: Buffer.from('ac'), value: Buffer.from('ac') }
  ])

  await db.close()
})

test('iterator with snapshot before db open', async (t) => {
  const db = new RocksDB(await t.tmp())

  const snapshot = db.snapshot()

  await db.ready()

  const batch = db.write()
  batch.put('aa', 'ba')
  batch.put('ab', 'bb')
  batch.put('ac', 'bc')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of snapshot.iterator({ gte: 'a', lt: 'b' })) {
    entries.push(entry)
  }

  await snapshot.close()

  t.alike(entries, [])

  await db.close()
})

test('destroy iterator immediately', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const it = db.iterator({ gte: 'a', lt: 'b' })
  it.destroy()

  t.pass()

  await db.close()
})

test('destroy snapshot before db open', async (t) => {
  const db = new RocksDB(await t.tmp())

  const snapshot = db.snapshot()
  await snapshot.close()

  await db.ready()
  await db.close()
})

test('peek', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  t.alike(await db.peek({ gte: 'a', lt: 'b' }), {
    key: Buffer.from('aa'),
    value: Buffer.from('aa')
  })

  await db.close()
})

test('peek, reverse', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  t.alike(await db.peek({ gte: 'a', lt: 'b' }, { reverse: true }), {
    key: Buffer.from('ac'),
    value: Buffer.from('ac')
  })

  await db.close()
})

test('delete', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    batch.put('hello', 'world')
    batch.put('next', 'value')
    batch.put('another', 'entry')
    await batch.flush()

    batch.delete('hello')
    batch.delete('next')
    batch.delete('another')
    await batch.flush()
    batch.destroy()
  }
  {
    const batch = db.read()
    const p = []
    p.push(batch.get('hello'))
    p.push(batch.get('next'))
    p.push(batch.get('another'))
    await batch.flush()
    batch.destroy()
    t.alike(await Promise.all(p), [null, null, null])
  }

  await db.close()
})

test('idle', async function (t) {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  t.ok(db.isIdle())

  {
    const b = db.write()
    b.put('hello', 'world')
    b.put('next', 'value')
    b.put('another', 'entry')

    t.absent(db.isIdle())
    const idle = db.idle()

    await b.flush()
    b.destroy()

    await t.execution(idle)
    t.ok(db.isIdle())
  }

  {
    let idle = false

    const b1 = db.read()
    const b2 = db.read()
    const b3 = db.read()

    const node1 = b1.get('hello')
    const node2 = b2.get('next')
    const node3 = b3.get('another')

    const promise = db.idle().then(() => {
      idle = true
    })

    b1.tryFlush()

    t.absent(idle)
    t.absent(db.isIdle())

    b2.tryFlush()

    t.absent(idle)
    t.absent(db.isIdle())

    b3.tryFlush()

    t.alike(await node1, Buffer.from('world'))
    t.alike(await node2, Buffer.from('value'))
    t.alike(await node3, Buffer.from('entry'))

    b1.destroy()
    b2.destroy()
    b3.destroy()

    await t.execution(promise)

    t.ok(idle)
    t.ok(db.isIdle())
  }

  await db.close()
})

test('write + read after close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.close()

  t.exception(() => db.read())
  t.exception(() => db.write())
})

test('session reuse after close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const session = db.session()
  const read = session.read({ autoDestroy: true })

  read.get('key')
  read.tryFlush()

  await session.close()

  t.exception(() => session.read())
  t.exception(() => session.write())

  await t.execution(db.close())
})

test('put + get', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('key', 'value')
  t.alike(await db.get('key'), Buffer.from('value'))

  await db.close()
})

test('put + delete + get', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('key', 'value')
  await db.delete('key')
  t.alike(await db.get('key'), null)

  await db.close()
})

test('column families, batch per family', async (t) => {
  const db = new RocksDB(await t.tmp(), { columnFamilies: ['a', 'b'] })
  await db.ready()

  const a = db.session({ columnFamily: 'a' })
  const b = db.session({ columnFamily: 'b' })

  {
    const batch = a.write()
    batch.put('key', 'a')
    await batch.flush()
    batch.destroy()
  }
  {
    const batch = b.write()
    batch.put('key', 'b')
    await batch.flush()
    batch.destroy()
  }

  {
    const batch = a.read()
    const p = batch.get('key')
    batch.tryFlush()
    t.alike(await p, Buffer.from('a'))
    batch.destroy()
  }
  {
    const batch = b.read()
    const p = batch.get('key')
    batch.tryFlush()
    t.alike(await p, Buffer.from('b'))
    batch.destroy()
  }

  await a.close()
  await b.close()
  await db.close()
})

test('column families setup implicitly', async (t) => {
  const db = new RocksDB(await t.tmp())

  const a = db.columnFamily('a')
  const b = db.columnFamily('b')

  await b.put('hello', 'world')
  t.is(await a.get('hello'), null)
  t.alike(await b.get('hello'), Buffer.from('world'))

  await a.close()
  await b.close()
  await db.close()
})

test('read-only', async (t) => {
  const dir = await t.tmp()

  const w = new RocksDB(dir)
  await w.ready()

  {
    const batch = w.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await t.execution(p)
  }

  const r = new RocksDB(dir, { readOnly: true })
  await r.ready()

  {
    const batch = r.read()
    const p = batch.get('hello')
    await batch.flush()
    batch.destroy()
    t.alike(await p, Buffer.from('world'))
  }

  await w.close()
  await r.close()
})

test('read-only + write', async (t) => {
  const dir = await t.tmp()

  const w = new RocksDB(dir)
  await w.ready()

  const r = new RocksDB(dir, { readOnly: true })
  await r.ready()

  const batch = r.write()
  const p = batch.put('hello', 'world')
  await t.exception(batch.flush(), /Batch was not applied/)
  batch.destroy()
  await t.exception(p, /Not supported operation in read only mode/)

  await w.close()
  await r.close()
})

test('suspend + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()
  await db.resume()
  await db.close()
})

test('suspend + resume + close before resolved', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  db.suspend()
  db.resume()
  await db.close()
})

test('suspend + resume + write', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()
  await db.resume()
  {
    const w = db.write({ autoDestroy: true })
    w.put('hello2', 'world2')
    await w.flush()
  }
  await db.close()
})

test('suspend while opening + resume + read', async (t) => {
  const db = new RocksDB(await t.tmp())
  db.ready()
  await db.suspend()
  await db.resume()
  t.is(await db.get('hello'), null)
  await db.close()
})

test('suspend + write + flush + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()
  {
    const w = db.write()
    const p = w.flush()
    p.catch(() => {})
  }
  await db.close()
})

test('suspend + close without resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()
  await db.close()
})

test('suspend + read', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  let flushed = false

  const batch = db.read()
  const p = batch.get('hello')
  batch.flush().then(
    () => (flushed = true),
    () => {}
  )

  await wait(250)
  t.is(flushed, false)

  p.catch(() => {}) // Will abort due to close during suspend
  await db.close()
})

test('resume + resume + suspend + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await wait(250)

  await db.resume()
  await db.resume()

  await db.suspend()
  await db.resume()

  const batch = db.write()
  batch.tryPut('hello', 'world')
  await batch.flush()
  batch.destroy()

  await db.close()
})

test('suspend + write', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  let flushed = false

  const batch = db.write()
  const p = batch.put('hello', 'world')
  batch.flush().then(
    () => (flushed = true),
    () => {}
  )

  await wait(250)
  t.is(flushed, false)

  p.catch(() => {}) // Will abort due to close during suspend
  await db.close()
})

test('write while suspending', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const busy = db.write()
  busy.tryPut('busy', 'value')
  const busyFlushed = busy.flush()

  const suspending = db.suspend()

  let flushed = false
  const batch = db.write()
  const p = batch.put('hello', 'world')
  batch.flush().then(() => (flushed = true))

  await busyFlushed
  busy.destroy()
  await suspending

  t.is(flushed, false)

  await db.resume()
  await p
  batch.destroy()
  await db.close()
})

test('read while suspending', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const busy = db.write()
  busy.tryPut('hello', 'world')
  const busyFlushed = busy.flush()

  const suspending = db.suspend()

  let flushed = false
  const batch = db.read()
  const p = batch.get('hello')
  batch.flush().then(() => (flushed = true))

  await busyFlushed
  busy.destroy()
  await suspending

  t.is(flushed, false)

  await db.resume()
  t.alike(await p, Buffer.from('world'))
  batch.destroy()

  await db.close()
})

test('suspend + write + resume + suspend before fully resumed', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  let flushed = false

  const batch = db.write()
  const p = batch.put('hello', 'world')
  batch.flush().then(() => {
    flushed = true
  })

  db.resume()
  await 1 // give it time to tick
  await db.suspend()

  await wait(250)
  t.is(flushed, true)
  batch.destroy()

  p.catch(() => {}) // Will abort due to close during suspend
  await db.close()
})

test('iterator + suspend', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('hello', 'world')
  await batch.flush()
  batch.destroy()

  const it = db.iterator({ gte: 'hello', lt: 'z' })

  await db.suspend()

  const gen = it[Symbol.asyncIterator]()
  const p = gen.next()

  await db.resume()

  t.alike(await p, {
    value: {
      key: Buffer.from('hello'),
      value: Buffer.from('world')
    },
    done: false
  })

  await db.close()
})

test('iterator + suspend + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('hello', 'world')
  await batch.flush()
  batch.destroy()

  const it = db.iterator({ gte: 'hello', lt: 'z' })

  await db.suspend()

  const gen = it[Symbol.asyncIterator]()
  const p = gen.next()

  p.catch(() => {})
  await db.close()

  await t.exception(p)
})

test('iterator + suspend + resume while reading', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('hello', 'world')
  await batch.flush()
  batch.destroy()

  const entries = []

  for await (const entry of db.iterator({ gte: 'hello', lt: 'z' })) {
    await db.suspend()
    entries.push(entry)
    await db.resume()
  }

  t.alike(entries, [{ key: Buffer.from('hello'), value: Buffer.from('world') }])

  await db.close()
})

test('make a batch, queue read, destroy + suspend + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.read()

  batch.get(Buffer.from('hello')).catch(noop)
  batch.destroy()

  await db.suspend()
  await db.close()
})

test('make a batch, queue write, destroy + suspend + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()

  batch.put(Buffer.from('hello'), Buffer.from('world')).catch(noop)
  batch.destroy()

  await db.suspend()
  await db.close()
})

test('make a batch, queue delete, destroy + suspend + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()

  batch.delete(Buffer.from('hello')).catch(noop)
  batch.destroy()

  await db.suspend()
  await db.close()
})

test('suspend + open new writer', async (t) => {
  const dir = await t.tmp()

  const w1 = new RocksDB(dir)
  await w1.ready()
  await w1.suspend()

  const w2 = new RocksDB(dir)
  await w2.ready()

  await t.exception(w1.resume())

  await w2.close()

  await t.exception(w1.resume())

  await w1.close()
})

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve), ms)
}

test('suspend + flush + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  let flushed = true

  db.flush().catch(() => {
    flushed = false
  })

  await db.close()

  t.is(flushed, false)
})

test('suspend + flush + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  const p = db.flush()
  await db.resume()
  await p

  t.pass()

  await db.close()
})

test('suspend + stats + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  const size = await db.approximateSize('a', 'z', { includeMemtables: true })
  const nKeys = await db.getProperty('rocksdb.estimate-num-keys')
  const wal = await db.currentWalFile()

  await db.suspend()

  const calls = [
    settled(db, db.approximateSize('a', 'z', { includeMemtables: true })),
    settled(db, db.getProperty('rocksdb.estimate-num-keys')),
    settled(db, db.currentWalFile())
  ]

  await db.resume()

  t.alike(await Promise.all(calls), [
    { beforeResume: false, value: size },
    { beforeResume: false, value: nKeys },
    { beforeResume: false, value: wal }
  ])

  await db.close()
})

test('stats while suspending', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  const size = await db.approximateSize('a', 'z', { includeMemtables: true })
  const nKeys = await db.getProperty('rocksdb.estimate-num-keys')
  const wal = await db.currentWalFile()

  // Already running when suspend starts, so suspend has to wait for it
  const inflight = db.approximateSize('a', 'z', { includeMemtables: true })

  const suspending = db.suspend()

  const draining = db.diagnostics()
  t.ok(draining.resumedPending && !draining.suspended && draining.io > 0, 'suspend is draining io')

  const calls = [
    settled(db, db.approximateSize('a', 'z', { includeMemtables: true })),
    settled(db, db.getProperty('rocksdb.estimate-num-keys')),
    settled(db, db.currentWalFile())
  ]

  t.is(db.diagnostics().io, draining.io, 'waiting calls hold no io')

  t.is(await inflight, size)
  await suspending
  t.is(db.diagnostics().suspended, true)

  await db.resume()

  t.alike(await Promise.all(calls), [
    { beforeResume: false, value: size },
    { beforeResume: false, value: nKeys },
    { beforeResume: false, value: wal }
  ])

  await db.close()
})

test('suspend + stats + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  const calls = [
    t.exception(db.approximateSize('a', 'z'), /RocksDB session is closed/),
    t.exception(db.getProperty('rocksdb.estimate-num-keys'), /RocksDB session is closed/),
    t.exception(db.currentWalFile(), /RocksDB session is closed/)
  ]

  await db.close()
  await Promise.all(calls)
})

test('suspend + compact + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  await db.suspend()

  const calls = [settled(db, db.compact()), settled(db, db.compactRange('a', 'z'))]

  await db.resume()

  t.alike(await Promise.all(calls), [
    { beforeResume: false, value: undefined },
    { beforeResume: false, value: undefined }
  ])

  await db.close()
})

test('suspend + compact + close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  const calls = [
    t.exception(db.compact(), /RocksDB session is closed/),
    t.exception(db.compactRange('a', 'z'), /RocksDB session is closed/)
  ]

  await db.close()
  await Promise.all(calls)
})

test('approximateSize releases io when a key fails to encode', async (t) => {
  const db = new RocksDB(await t.tmp(), { keyEncoding: c.fixed32 })
  await db.ready()

  await t.exception(db.approximateSize(Buffer.alloc(1), Buffer.alloc(1)))

  await db.suspend()
  await db.resume()

  await db.close()
})

test('compactRange releases io when a key fails to encode', async (t) => {
  const db = new RocksDB(await t.tmp(), { keyEncoding: c.fixed32 })
  await db.ready()

  await t.exception(db.compactRange(Buffer.alloc(1), Buffer.alloc(1)))

  await db.suspend()
  await db.resume()

  await db.close()
})

test('batch flush rejects when open fails', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(dir)
  await db.ready()

  const locked = new RocksDB(dir)

  const batch = locked.read()
  const get = batch.get('hello')

  const calls = [t.exception(batch.flush()), t.exception(get), t.exception(locked.get('hello'))]

  await Promise.all(calls)
  await db.close()
})

test('fd lock', async (t) => {
  const fd = fs.openSync('test/fixtures/lock', 'w+')

  const lock = new FDLock(fd)

  const db = new RocksDB(await t.tmp(), { lock })
  await db.ready()
  await db.close()

  await t.exception(() => fs.fstatSync(fd), /EBADF/)
})

test('fd lock + suspend + resume', async (t) => {
  const fd = fs.openSync('test/fixtures/lock', 'w+')

  const lock = new FDLock(fd)

  const db = new RocksDB(await t.tmp(), { lock })
  await db.ready()
  await db.suspend()
  await db.resume()
  await db.close()

  await t.exception(() => fs.fstatSync(fd), /EBADF/)
})

test('fd lock + suspend + close', async (t) => {
  const fd = fs.openSync('test/fixtures/lock', 'w+')

  const lock = new FDLock(fd)

  const db = new RocksDB(await t.tmp(), { lock })
  await db.ready()
  await db.suspend()
  await db.close()

  await t.exception(() => fs.fstatSync(fd), /EBADF/)
})

test('fd lock + suspend + open new writer, attempt to overwrite', async (t) => {
  const dir = await t.tmp()

  const fd1 = fs.openSync('test/fixtures/lock', 'w+')
  const lock1 = new FDLock(fd1)

  const w1 = new RocksDB(dir, { lock: lock1 })
  await w1.ready()
  await w1.suspend()

  const fd2 = fs.openSync('test/fixtures/lock', 'w+')
  const lock2 = new FDLock(fd2)

  const w2 = new RocksDB(dir, { lock: lock2 })
  await w2.ready()

  {
    const batch = w2.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await p
  }

  await w2.close()

  await t.exception(w1.resume())

  await w1.close()
})

test('open utf8', async (t) => {
  const db = new RocksDB(path.join(await t.tmp(), 'hællø'))
  await db.ready()
  await db.close()
})

test('stats', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await p
    t.is(db.stats.writeBatches, 1)
    t.is(db.stats.puts, 1)
  }

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    const p2 = batch.put('hello2', 'world')

    await batch.flush()
    batch.destroy()
    await p
    await p2
    t.is(db.stats.writeBatches, 2)
    t.is(db.stats.puts, 3)
  }

  t.is(db.stats.readBatches, 0, 'sanity check')
  t.is(db.stats.gets, 0, 'sanity check')

  {
    const batch = db.read()
    const p = batch.get('hello')
    await batch.flush()
    batch.destroy()
    await p
    t.is(db.stats.readBatches, 1)
    t.is(db.stats.gets, 1)
  }

  {
    const batch = db.read()
    const p = batch.get('hello')
    const p2 = batch.get('hello2')
    await batch.flush()
    batch.destroy()
    await p
    await p2
    t.is(db.stats.readBatches, 2)
    t.is(db.stats.gets, 3)
  }

  {
    const batch = db.write()
    const p = batch.delete('hello', 'world')
    const p2 = batch.delete('hello2', 'world')

    await batch.flush()
    batch.destroy()
    await p
    await p2
    t.is(db.stats.writeBatches, 3)
    t.is(db.stats.deletes, 2)
  }

  {
    const batch = db.write()
    const p = batch.deleteRange('hello', 'hello4')
    const p2 = batch.deleteRange('more', 'range')

    await batch.flush()
    batch.destroy()
    await p
    await p2
    t.is(db.stats.writeBatches, 4)
    t.is(db.stats.rangeDeletes, 2)
  }

  await db.close()
})

test('getProperty', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  {
    const batch = db.write()
    const p = batch.put('hello', 'world')
    await batch.flush()
    batch.destroy()
    await p
  }

  const nKeys = await db.getProperty('rocksdb.estimate-num-keys')

  t.is(typeof nKeys, 'string')
  t.is(parseInt(nKeys), 1)

  await db.close()
})

test('getProperty, column family', async (t) => {
  const db = new RocksDB(await t.tmp())
  const cf = db.columnFamily('a')

  await cf.put('hello', 'world')
  await cf.flush()

  t.ok(parseInt(await cf.getProperty('rocksdb.total-sst-files-size')) > 0)
  t.is(parseInt(await db.getProperty('rocksdb.total-sst-files-size')), 0)
  t.is(await cf.getProperty('rocksdb.unknown-property'), undefined)

  await cf.close()
  await db.close()
})

test('enableStatistics populates property', async (t) => {
  let db = new RocksDB(await t.tmp(), {
    enableStatistics: false
  })
  await db.ready()

  let stats = await db.getProperty('rocksdb.options-statistics')
  t.is(stats, undefined, 'not enabled')

  await db.close()

  db = new RocksDB(await t.tmp(), {
    enableStatistics: true
  })

  stats = await db.getProperty('rocksdb.options-statistics')
  t.is(typeof stats, 'string', 'stats enabled')
  t.ok(stats.includes('rocksdb.block.cache.hit COUNT'))
  t.ok(stats.includes('rocksdb.block.cache.miss COUNT'))

  await db.close()
})

test('diagnostics reflects state', async (t) => {
  const db = new RocksDB(await t.tmp())
  t.teardown(() => db.close())

  await db.ready()

  {
    t.alike(db.diagnostics(), {
      suspended: false,
      suspending: false,
      updating: false,
      resumedPending: false,
      io: 0,
      handles: 0,
      sessions: 1
    })
    t.comment(db.diagnostics())
  }

  {
    const s = db.session()
    t.is(db.diagnostics().sessions, 2)
    await s.close()
    t.is(db.diagnostics().sessions, 1)
  }

  {
    const batch = db.read()
    t.is(db.diagnostics().handles, 1)
    await batch.destroy()
    t.is(db.diagnostics().handles, 0)
  }

  {
    await db.suspend()
    const d = db.diagnostics()
    t.is(d.suspended, true)
    // resumed promise is set until resume() clears it
    t.is(d.resumedPending, true)

    await db.resume()
    const d2 = db.diagnostics()
    t.is(d2.suspended, false)
    t.is(d2.resumedPending, false)
  }

  {
    await db.suspend()
    t.is(db.diagnostics().suspended, true)
  }
})

test('compact', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('aa', 'aa')
  batch.put('ab', 'ab')
  batch.put('ba', 'ba')
  batch.put('bb', 'bb')
  batch.put('ac', 'ac')
  await batch.flush()
  batch.destroy()

  await db.compact()
  await db.compact({ exclusive: true })

  t.pass()

  await db.close()
})

test('current WAL file', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write()
  batch.put('hello', 'world')
  await batch.flush()
  batch.destroy()

  const wal = await db.currentWalFile()

  t.ok(typeof wal.path === 'string' && wal.path.length > 0, 'has a path')
  t.ok(Number.isInteger(wal.number), 'has a log number')
  t.is(wal.type, RocksDB.constants.walFileType.ALIVE)
  t.ok(Number.isInteger(wal.startSequence), 'has a start sequence')
  t.ok(Number.isInteger(wal.size), 'has a size')

  await db.close()
})

test('statistics + stats level', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    enableStatistics: true,
    statsLevel: RocksDB.constants.statsLevel.ALL
  })
  await db.ready()

  t.is(await db.getStatsLevel(), RocksDB.constants.statsLevel.ALL)

  await db.setStatsLevel(RocksDB.constants.statsLevel.EXCEPT_TIMERS)

  t.is(await db.getStatsLevel(), RocksDB.constants.statsLevel.EXCEPT_TIMERS)

  await db.close()
})

test('stats level without statistics enabled', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await t.exception(db.getStatsLevel())

  await db.close()
})

test('open read-only with WAL filter prefixes', async (t) => {
  const dir = await t.tmp()

  const w = new RocksDB(dir)
  await w.ready()

  const batch = w.write()
  batch.put('aa', 'aa')
  batch.put('bb', 'bb')
  await batch.flush()
  batch.destroy()

  const r = new RocksDB(dir, {
    readOnly: true,
    walFilterPrefixes: ['a']
  })
  await r.ready()

  t.alike(await r.get('aa'), Buffer.from('aa'))

  await w.close()
  await r.close()
})

test('read-only WAL filter excludes unmatched prefixes', async (t) => {
  const dir = await t.tmp()

  // Keep the writes in the WAL so that the filter applies during replay rather
  // than reading flushed values back from an SST file.
  const w = new RocksDB(dir, { avoidFlushDuringShutdown: true })
  await w.ready()

  const batch = w.write()
  batch.put('a', 'a')
  batch.put('b', 'b')
  await batch.flush()
  batch.destroy()

  await w.close()

  const r = new RocksDB(dir, {
    readOnly: true,
    walFilterPrefixes: ['a']
  })
  await r.ready()

  t.alike(await r.get('a'), Buffer.from('a'))
  t.is(await r.get('b'), null)

  await r.close()
})

test('WAL database options', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    walTtlSeconds: 60,
    walSizeLimitMegabytes: 16,
    avoidFlushDuringShutdown: true,
    writeBufferSize: 1024 * 1024
  })
  await db.ready()

  await db.put('hello', 'world')

  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('flushWAL', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')
  await db.flushWAL()

  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('flushWAL debounces concurrent calls', async (t) => {
  const binding = require('./binding')
  const flushWal = binding.flushWal

  let calls = 0
  binding.flushWal = function (...args) {
    calls++
    return flushWal.apply(this, args)
  }
  t.teardown(() => {
    binding.flushWal = flushWal
  })

  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  const first = db.flushWAL()
  await new Promise(setImmediate)

  const rest = []
  for (let i = 0; i < 10; i++) rest.push(db.flushWAL())

  await first
  await Promise.all(rest)

  t.is(calls, 2)

  await db.close()
})

test('flushWAL + close waits for the flush', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  const p = db.flushWAL()
  await db.close()

  await t.execution(p)
})

test('flushWAL after close', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.close()

  await t.exception(db.flushWAL())
})

test('suspend + flushWAL + resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')
  await db.suspend()

  const p = db.flushWAL()
  await db.resume()

  await t.execution(p)
  await db.close()
})

test('flushWAL before ready', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.flushWAL()
  await db.close()
})

test('suspend + flushWAL + close without resume', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()
  await db.suspend()

  const p = db.flushWAL()
  p.catch(noop)

  await db.close()
  await t.exception(p)
})

test('manual compaction, reclaim rewrites the bottommost level', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await fillKeys(db, 2000)
  await db.compactRange()

  const before = await sstSize(db)
  t.ok(before > 0, 'data on disk')

  // the snapshot pins the deleted keys, so they survive into the bottommost
  // level together with their tombstone
  const snapshot = db.snapshot()

  await db.deleteRange(compactionKey(0), compactionKey(2000))
  await db.flush()
  await db.compactRange(compactionKey(0), compactionKey(2000))

  await snapshot.close()

  await db.compactRange(compactionKey(0), compactionKey(2000))
  t.ok((await sstSize(db)) > 0, 'bottommost level is left alone by default')

  await db.compactRange(compactionKey(0), compactionKey(2000), { reclaim: true })
  t.is(await sstSize(db), 0, 'reclaim rewrote the bottommost level')

  await db.close()
})

test('manual compaction, an explicit bottommost level wins over reclaim', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await fillKeys(db, 2000)
  await db.compactRange()

  const snapshot = db.snapshot()

  await db.deleteRange(compactionKey(0), compactionKey(2000))
  await db.flush()
  await db.compactRange(compactionKey(0), compactionKey(2000))

  await snapshot.close()

  await db.compactRange(compactionKey(0), compactionKey(2000), {
    reclaim: true,
    bottommostLevelCompaction: RocksDB.constants.bottommostLevelCompaction.SKIP
  })

  t.ok((await sstSize(db)) > 0, 'the explicit skip is honoured')

  await db.close()
})

test('reclaim uses the optimized bottommost compaction', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await fillKeys(db, 2000)
  await db.compactRange()

  const snapshot = db.snapshot()

  await db.deleteRange(compactionKey(0), compactionKey(2000))
  await db.flush()
  await db.compactRange(compactionKey(0), compactionKey(2000))

  await snapshot.close()

  // kForceOptimized still rewrites the bottommost level, it just does not
  // re-ingest the files the same compaction wrote
  await db.compactRange(compactionKey(0), compactionKey(2000), { reclaim: true })
  t.is(await sstSize(db), 0, 'the stranded data is still collected')

  await db.close()
})

test('manual compaction, reclaim collects dead blobs', async (t) => {
  const db = await fillBlobs(t)

  const before = await blobSize(db)
  t.ok(before > 0, 'blobs on disk')

  await db.deleteRange(compactionKey(0), compactionKey(1000))
  await db.flush()

  await db.compactRange(compactionKey(0), compactionKey(2000))
  const collected = await blobSize(db)
  t.ok(collected < before, 'some blobs are collected by default')

  await db.compactRange(compactionKey(0), compactionKey(2000), { reclaim: true })
  t.ok((await blobSize(db)) < collected, 'reclaim collects the blobs left behind')

  await db.close()
})

test('manual compaction, explicit blob options win over reclaim', async (t) => {
  const overrides = [
    ['policy', { blobGarbageCollectionPolicy: RocksDB.constants.garbageCollectionPolicy.DISABLE }],
    ['age cutoff', { blobGarbageCollectionAgeCutoff: 0 }]
  ]

  for (const [name, override] of overrides) {
    const db = await deadBlobs(t)
    const before = await blobSize(db)

    await db.compactRange(compactionKey(0), compactionKey(2000), {
      reclaim: true,
      ...override
    })

    t.is(await blobSize(db), before, `the explicit ${name} is honoured`)

    await db.close()
  }

  // the same compaction without an override does collect, so the assertions
  // above are not just observing a compaction that had nothing to do
  const db = await deadBlobs(t)
  const before = await blobSize(db)

  await db.compactRange(compactionKey(0), compactionKey(2000), { reclaim: true })
  t.ok((await blobSize(db)) < before, 'reclaim collects without an override')

  await db.close()
})

test('sync writes', async (t) => {
  const db = new RocksDB(await t.tmp(), { sync: true })
  await db.ready()

  t.is(await walSyncs(db), 0)

  await db.put('hello', 'world')

  t.is(await walSyncs(db), 1, 'the write waited for the log')
  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('writes are not synced by default', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  await db.put('hello', 'world')

  t.is(await walSyncs(db), 0)
  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('a write can opt out of the database default', async (t) => {
  const db = new RocksDB(await t.tmp(), { sync: true })
  await db.ready()

  const batch = db.write({ sync: false })
  batch.tryPut('hello', 'world')
  await batch.flush()
  batch.destroy()

  t.is(await walSyncs(db), 0, 'the opted out write did not wait')
  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('a write can opt in on a database that does not sync', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  const batch = db.write({ sync: true })
  batch.tryPut('hello', 'world')
  await batch.flush()
  batch.destroy()

  t.is(await walSyncs(db), 1)

  await db.close()
})

function compactionKey(n) {
  return 'k' + n.toString().padStart(5, '0')
}

async function fillBlobs(t) {
  const columnFamily = new RocksDB.ColumnFamily('default', {
    enableBlobFiles: true,
    minBlobSize: 512,
    blobFileSize: 1024 * 1024,
    enableBlobGarbageCollection: true
  })

  const db = new RocksDB(await t.tmp(), { columnFamily })
  await db.ready()

  await fillKeys(db, 2000, 4096)
  await db.compactRange()

  return db
}

// blobs that a regular compaction leaves behind, as its garbage collection
// thresholds are not met
async function deadBlobs(t) {
  const db = await fillBlobs(t)

  await db.deleteRange(compactionKey(0), compactionKey(1000))
  await db.flush()
  await db.compactRange(compactionKey(0), compactionKey(2000))

  return db
}

async function fillKeys(db, n, size = 1024) {
  const batch = db.write()
  for (let i = 0; i < n; i++) batch.tryPut(compactionKey(i), Buffer.alloc(size, i % 251))
  await batch.flush()
  batch.destroy()
  await db.flush()
}

async function sstSize(db) {
  return Number(await db.getProperty('rocksdb.total-sst-files-size'))
}

async function blobSize(db) {
  return Number(await db.getProperty('rocksdb.total-blob-file-size'))
}

test('block cache size', async (t) => {
  const db = new RocksDB(await t.tmp(), { blockCache: new RocksDB.LRUCache(4 * 1024 * 1024) })
  await db.ready()

  t.is(await db.getProperty('rocksdb.block-cache-capacity'), '4194304')

  await db.close()
})

test('block cache is shared between column families', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    blockCache: new RocksDB.LRUCache(4 * 1024 * 1024),
    columnFamilies: ['a', 'b']
  })

  const a = db.columnFamily('a')
  const b = db.columnFamily('b')

  await db.ready()

  t.is(await a.getProperty('rocksdb.block-cache-capacity'), '4194304')
  t.is(await b.getProperty('rocksdb.block-cache-capacity'), '4194304')

  // reading through one family populates the cache the other one sees
  await a.put('hello', 'world')
  await a.flush()
  t.alike(await a.get('hello'), Buffer.from('world'))

  t.ok(Number(await b.getProperty('rocksdb.block-cache-usage')) > 0)

  await a.close()
  await b.close()
  await db.close()
})

test('a hyper clock cache can be used instead', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    blockCache: new RocksDB.HyperClockCache(4 * 1024 * 1024)
  })
  await db.ready()

  t.is(await db.getProperty('rocksdb.block-cache-capacity'), '4194304')

  await db.close()
})

test('cache options are passed on', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    blockCache: new RocksDB.LRUCache(4 * 1024 * 1024, { numShardBits: 2 })
  })
  await db.ready()

  // 2^2 shards, each with a quarter of the capacity
  t.is(await db.getProperty('rocksdb.block-cache-capacity'), '4194304')

  await db.close()
})

test('block cache can be disabled for the default column family', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    blockCache: false,
    tableCacheIndexAndFilterBlocks: false
  })
  await db.ready()

  t.is(await db.getProperty('rocksdb.block-cache-capacity'), undefined)

  await db.close()
})

test('block cache size is not set by default', async (t) => {
  const db = new RocksDB(await t.tmp())
  await db.ready()

  // RocksDB's own default, which is per column family rather than shared
  t.not(await db.getProperty('rocksdb.block-cache-capacity'), '0')

  await db.close()
})

test('the optimized bottommost compaction writes the files once', async (t) => {
  const run = async (bottommostLevelCompaction) => {
    const dir = await t.tmp()

    const db = new RocksDB(dir)
    await db.ready()

    await fillKeys(db, 2000)
    await db.compactRange()

    await db.deleteRange(compactionKey(0), compactionKey(500))
    await db.flush()

    const before = highestTableFile(dir)

    await db.compactRange(compactionKey(0), compactionKey(500), { bottommostLevelCompaction })

    const written = highestTableFile(dir) - before

    await db.close()

    return written
  }

  const { bottommostLevelCompaction } = RocksDB.constants

  // kForce re-ingests the file the same compaction just wrote to the
  // bottommost level, kForceOptimized skips it by file number
  t.is(await run(bottommostLevelCompaction.FORCE), 2)
  t.is(await run(bottommostLevelCompaction.FORCE_OPTIMIZED), 1)
  t.is(await run(bottommostLevelCompaction.NONE), 1)
})

test('periodic compaction reaches rocksdb', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(dir, { periodicCompactionSeconds: 7 * 24 * 60 * 60 })
  await db.ready()
  await db.put('hello', 'world')
  await db.close()

  t.is(loggedOption(dir, 'periodic_compaction_seconds'), '604800')
})

test('periodic compaction is off unless asked for', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(dir)
  await db.ready()
  await db.put('hello', 'world')
  await db.close()

  // RocksDB only defaults this for level compaction with a compaction filter
  t.is(loggedOption(dir, 'periodic_compaction_seconds'), '0')
})

test('periodic compaction seconds', async (t) => {
  const db = new RocksDB(await t.tmp(), { periodicCompactionSeconds: 7 * 24 * 60 * 60 })
  await db.ready()

  t.is(db.defaultColumnFamily._options.periodicCompactionSeconds, 604800)

  await db.put('hello', 'world')
  t.alike(await db.get('hello'), Buffer.from('world'))

  await db.close()
})

test('ttl reaches rocksdb', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(dir, { ttl: 60 * 60 })
  await db.ready()
  await db.put('hello', 'world')
  await db.close()

  t.is(loggedOption(dir, 'ttl'), '3600')
})

test('ttl is 30 days unless asked for', async (t) => {
  const dir = await t.tmp()

  const db = new RocksDB(dir)
  await db.ready()
  await db.put('hello', 'world')
  await db.close()

  t.is(loggedOption(dir, 'ttl'), '2592000')
})

test('blob direct write reaches rocksdb', async (t) => {
  const dir = await t.tmp()

  const opts = {
    enableBlobFiles: true,
    minBlobSize: 16,
    enableBlobDirectWrite: true,
    blobDirectWritePartitions: 2,
    allowConcurrentMemtableWrite: false
  }

  const value = Buffer.alloc(1024, 'a')

  const db = new RocksDB(dir, opts)
  await db.ready()

  await db.put('hello', value)
  t.alike(await db.get('hello'), value)

  await db.close()

  t.is(loggedOption(dir, 'enable_blob_direct_write'), 'true')
  t.is(loggedOption(dir, 'blob_direct_write_partitions'), '2')
  t.is(loggedOption(dir, 'allow_concurrent_memtable_write'), '0')

  const reopened = new RocksDB(dir, opts)
  await reopened.ready()

  t.alike(await reopened.get('hello'), value)

  await reopened.close()
})

test('blob direct write is refused with concurrent memtable writes', async (t) => {
  const db = new RocksDB(await t.tmp(), {
    enableBlobFiles: true,
    enableBlobDirectWrite: true
  })

  await t.exception(db.ready(), /concurrent memtable writes/)
})

function highestTableFile(dir) {
  let highest = 0

  for (const name of fs.readdirSync(dir)) {
    if (name.endsWith('.sst')) highest = Math.max(highest, parseInt(name, 10))
  }

  return highest
}

// RocksDB writes the options it actually opened with to its own log
function loggedOption(dir, name) {
  const log = fs.readFileSync(path.join(dir, 'LOG'), 'utf8')

  for (const line of log.split('\n')) {
    const match = line.match(new RegExp('Options\\.' + name + ':\\s*(\\S+)'))
    if (match) return match[1]
  }

  return null
}

// RocksDB counts the write-ahead log syncs it has done
async function walSyncs(db) {
  const stats = await db.getProperty('rocksdb.dbstats')

  return Number(/Cumulative WAL: \d+ writes, (\d+) syncs/.exec(stats)[1])
}

function noop() {}

// A call that settles before resume got past the suspend
async function settled(db, promise) {
  try {
    const value = await promise
    return { beforeResume: db.diagnostics().resumedPending, value }
  } catch (err) {
    return { beforeResume: db.diagnostics().resumedPending, error: err.message }
  }
}
