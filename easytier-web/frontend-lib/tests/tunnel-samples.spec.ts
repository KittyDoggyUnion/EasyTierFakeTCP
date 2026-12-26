import { describe, expect, it } from 'vitest'
import { connectionSamples, type PeerLinks } from '../src/modules/statusDisplay'

function report(tx: string, rx: string, id = 'one'): PeerLinks[] {
  return [{ peer_id: 11, conns: [{ conn_id: id, stats: { tx_bytes: tx, rx_bytes: rx } }] }]
}

describe('per-tunnel snapshot boundaries', () => {
  it('subtracts 64-bit counters at actual snapshot times and discards reconnects and stale data', () => {
    const sample = connectionSamples()
    const first = report('9007199254740992', '151')
    expect(sample('A', first, 1000).size).toBe(0)
    expect(sample('A', first, 1000).size).toBe(0)
    expect(sample('A', report('9007199254740993', '158'), 3250).get('11:one'))
      .toEqual({ tx: 1n, rx: 7n, elapsed: 2250 })
    expect(sample('B', report('9007199254740993', '159'), 4250).size).toBe(0)
    expect(sample('B', report('2', '1'), 5250).size).toBe(0)
    expect(sample('B', report('3', '2', 'replacement'), 6250).size).toBe(0)
    expect(sample('B', [], 7250).size).toBe(0)
    expect(sample('B', report('5', '3', 'replacement'), 8250).size).toBe(0)
  })
})
