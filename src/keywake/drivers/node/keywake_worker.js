'use strict'

/*
 * Persistent stdin/stdout worker around the real kafkajs package (2.2.4).
 *
 * Protocol (one request per line, space separated):
 *   INFO                       -> "kafkajs.default <version> <node.version>"
 *   H default|legacy <token>   -> signed 32-bit murmur2 output
 *   P kafkajs.<x> <n> <token> [<token> ...]
 *                              -> space separated partitions, "R" for nondeterministic
 *   PROBE kafkajs.<x> <n> <token> <count>
 *                              -> partitions returned by repeated real calls (to observe
 *                                 sticky/counter randomization for null/empty keys)
 *
 * Token encoding: "N" = null key, "E" = zero-length non-null key, otherwise hex.
 * Only the kafkajs package itself is required; no Kafka broker is contacted.
 */

const path = require('path')
const readline = require('readline')

const kafkajsPath = process.env.KEYWAKE_KAFKAJS_PATH || 'kafkajs'
const kafkajs = require(kafkajsPath)
const kafkajsPkg = require(path.join(kafkajsPath, 'package.json'))
const { Partitioners } = kafkajs

const defaultMurmur2 = require(path.join(kafkajsPath, 'src/producer/partitioners/default/murmur2.js'))
const legacyMurmur2 = require(path.join(kafkajsPath, 'src/producer/partitioners/legacy/murmur2.js'))

const TOPIC = 'keywake'
const metadataCache = new Map()
const partitionerCache = new Map()

function metadata (n) {
  if (!metadataCache.has(n)) {
    const arr = []
    for (let i = 0; i < n; i++) {
      arr.push({ partitionId: i, leader: 0, replicas: [0], isr: [0] })
    }
    metadataCache.set(n, arr)
  }
  return metadataCache.get(n)
}

function factoryFor (impl) {
  switch (impl) {
    case 'kafkajs.default': return Partitioners.DefaultPartitioner
    case 'kafkajs.legacy': return Partitioners.LegacyPartitioner
    default: throw new Error('unknown impl ' + impl)
  }
}

function partitionerFor (impl) {
  if (!partitionerCache.has(impl)) {
    partitionerCache.set(impl, factoryFor(impl)())
  }
  return partitionerCache.get(impl)
}

function decode (tok) {
  if (tok === 'N') return null
  if (tok === 'E') return Buffer.alloc(0)
  if (tok.length % 2 !== 0 || /[^0-9a-fA-F]/.test(tok)) throw new Error('bad hex token')
  return Buffer.from(tok, 'hex')
}

function toSigned32 (x) {
  return x | 0
}

function callReal (impl, n, token) {
  const key = decode(token)
  if (key === null) {
    // partitioner.js branches to a random-seeded counter for null keys
    return 'R'
  }
  const partitioner = partitionerFor(impl)
  const p = partitioner({
    topic: TOPIC,
    partitionMetadata: metadata(n),
    message: { key, partition: null }
  })
  if (typeof p !== 'number' || !Number.isInteger(p)) throw new Error('partitioner returned ' + String(p))
  return String(p)
}

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity })
rl.on('line', line => {
  if (!line) return
  const parts = line.split(' ')
  try {
    switch (parts[0]) {
      case 'INFO':
        console.log(`kafkajs.default ${kafkajsPkg.version} node ${process.version}`)
        break
      case 'H': {
        const key = decode(parts[2])
        if (key === null) {
          console.log('N')
        } else {
          const h = parts[1] === 'default' ? defaultMurmur2(key) : parts[1] === 'legacy' ? legacyMurmur2(key) : null
          if (h === null) throw new Error('unknown hash fn ' + parts[1])
          console.log(String(toSigned32(h)))
        }
        break
      }
      case 'P': {
        const impl = parts[1]
        const n = parseInt(parts[2], 10)
        if (!Number.isInteger(n) || n < 1) throw new Error('bad partition count')
        const out = []
        for (let i = 3; i < parts.length; i++) out.push(callReal(impl, n, parts[i]))
        console.log(out.join(' '))
        break
      }
      case 'PROBE': {
        // Repeated real calls with fresh partitioner instances, to observe null-key
        // randomization (which our deterministic P op reports as "R").
        const impl = parts[1]
        const n = parseInt(parts[2], 10)
        const token = parts[3]
        const count = parseInt(parts[4], 10)
        const key = decode(token)
        const out = []
        const factory = factoryFor(impl)
        for (let i = 0; i < count; i++) {
          // A fresh real partitioner per call: for a null key the counter seed is
          // drawn from randomBytes(32), so repeated probes expose the randomization.
          const p = factory()({ topic: TOPIC, partitionMetadata: metadata(n), message: { key, partition: null } })
          out.push(String(p))
        }
        console.log(out.join(' '))
        break
      }
      default:
        throw new Error('unknown command ' + parts[0])
    }
  } catch (err) {
    console.log('ERR ' + (err && err.message ? err.message : String(err)))
  }
})
