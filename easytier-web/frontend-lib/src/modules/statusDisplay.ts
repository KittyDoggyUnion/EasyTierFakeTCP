import { NatType, type CommonUuid, type PeerRoutePair, type StunInfo } from '../types/network'

const udpNatTypeStrMap: Record<NatType, string> = {
  [NatType.Unknown]: 'Unknown',
  [NatType.OpenInternet]: 'Open Internet',
  [NatType.NoPAT]: 'No PAT',
  [NatType.FullCone]: 'Full Cone',
  [NatType.Restricted]: 'Restricted',
  [NatType.PortRestricted]: 'Port Restricted',
  [NatType.Symmetric]: 'Symmetric',
  [NatType.SymUdpFirewall]: 'Symmetric UDP Firewall',
  [NatType.SymmetricEasyInc]: 'Symmetric Easy Inc',
  [NatType.SymmetricEasyDec]: 'Symmetric Easy Dec',
}

export function numericValue(value: unknown): number | undefined {
  if (typeof value === 'number')
    return Number.isFinite(value) ? value : undefined

  if (typeof value !== 'string' || value.trim() === '')
    return undefined

  const parsed = Number(value)
  return Number.isFinite(parsed) ? parsed : undefined
}

export function peerConns(info: PeerRoutePair) {
  return info.peer?.conns || []
}

export type TrafficCounters = Map<string, { tx: number, rx: number }>

// Keep counters per connection: peers come and go, so a delta of the summed
// counters jumps by whole lifetime totals and is not a rate.
export function trafficCounters(infos: PeerRoutePair[]): TrafficCounters {
  const counters: TrafficCounters = new Map()
  for (const info of infos) {
    for (const conn of peerConns(info)) {
      counters.set(conn.conn_id, {
        tx: numericValue(conn.stats?.tx_bytes) ?? 0,
        rx: numericValue(conn.stats?.rx_bytes) ?? 0,
      })
    }
  }
  return counters
}

// Bytes per second; connections missing from either sample and counters that
// went backwards (the node restarted) add nothing.
export function trafficRate(prev: TrafficCounters, cur: TrafficCounters, seconds: number) {
  let tx = 0
  let rx = 0
  for (const [connId, counter] of cur) {
    const before = prev.get(connId)
    if (!before)
      continue

    tx += Math.max(0, counter.tx - before.tx)
    rx += Math.max(0, counter.rx - before.rx)
  }
  return { tx: tx / seconds, rx: rx / seconds }
}

export function defaultConnId(defaultConn: CommonUuid | string | undefined) {
  if (typeof defaultConn === 'string') return defaultConn || undefined
  if (!defaultConn)
    return undefined

  const part1 = defaultConn.part1 ?? 0
  const part2 = defaultConn.part2 ?? 0
  const part3 = defaultConn.part3 ?? 0
  const part4 = defaultConn.part4 ?? 0
  if (part1 === 0 && part2 === 0 && part3 === 0 && part4 === 0)
    return undefined

  const toHex = (value: number) => value.toString(16).padStart(8, '0')
  const part1Hex = toHex(part1)
  const part2Hex = toHex(part2)
  const part3Hex = toHex(part3)
  const part4Hex = toHex(part4)
  return `${part1Hex}-${part2Hex.slice(0, 4)}-${part2Hex.slice(4, 8)}-${part3Hex.slice(0, 4)}-${part3Hex.slice(4, 8)}${part4Hex}`
}

export interface TunnelRow {
  conn_id: string
  is_closed?: boolean
  has_loss_samples?: boolean
  loss_rate?: number | string
  stats?: { latency_us?: number | string, rx_bytes?: number | string, tx_bytes?: number | string } | null
  tunnel?: { tunnel_type?: string, remote_addr?: { url?: string }, resolved_remote_addr?: { url?: string } } | null
}

export interface PeerLinks {
  peer_id: number
  conns?: TunnelRow[]
  default_conn_id?: CommonUuid | string
}

// RTT and loss must describe the very same live connection, irrespective of
// iteration order. Multiple connections without a default have no summary.
export function summaryConnection(peer?: PeerLinks) {
  const live = peer?.conns?.filter(conn => !conn.is_closed) ?? []
  const id = defaultConnId(peer?.default_conn_id)
  return live.length === 1 ? live[0] : live.find(conn => conn.conn_id === id)
}

export function rttMs(link?: TunnelRow) {
  const us = numericValue(link?.stats?.latency_us)
  return us && us > 0 ? Math.ceil(us / 1000) : undefined
}

export function heartbeatLoss(link?: TunnelRow) {
  if (!link || link.has_loss_samples === false)
    return ''
  // Older snapshots can omit both the sample flag and a default-valued rate.
  const rate = numericValue(link.loss_rate ?? (link.has_loss_samples ? 0 : undefined))
  return rate != null && rate >= 0 && rate <= 1 ? `${Math.round(rate * 1000) / 10}%` : ''
}

export function latencyMs(info: PeerRoutePair) {
  const latency = rttMs(summaryConnection(info.peer))
  return latency ? `${latency}ms` : ''
}

export function lossRate(info: PeerRoutePair) {
  return heartbeatLoss(summaryConnection(info.peer))
}

export interface ConnectionDelta { tx: bigint, rx: bigint, elapsed: number }
export function counterValue(value?: number | string) {
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0)
    return BigInt(value)
  if (typeof value === 'string' && /^\d{1,20}$/.test(value))
    return BigInt(value)
}

// Feed each fresh RPC response once, including missing frames. Keep only the
// previous frame for this instance, never entire connection histories.
export function connectionSamples() {
  let previous = new Map<string, { tx: bigint, rx: bigint }>()
  let scope = ''
  let timestamp = 0
  return (instance: string, peers: PeerLinks[], now: number) => {
    const deltas = new Map<string, ConnectionDelta>()
    if (scope === instance && now === timestamp) return deltas
    const next = new Map<string, { tx: bigint, rx: bigint }>()
    const elapsed = now - timestamp
    for (const peer of peers) {
      for (const link of peer.conns ?? []) {
        if (link.is_closed || !link.stats || !link.conn_id) continue
        const key = `${peer.peer_id}:${link.conn_id}`
        const tx = counterValue(link.stats.tx_bytes)
        const rx = counterValue(link.stats.rx_bytes)
        if (tx == null || rx == null) continue
        next.set(key, { tx, rx })
        const prev = previous.get(key)
        if (scope === instance && prev && Number.isFinite(elapsed) && elapsed > 0
          && tx >= prev.tx && rx >= prev.rx) {
          deltas.set(key, { tx: tx - prev.tx, rx: rx - prev.rx, elapsed })
        }
      }
    }
    previous = next
    scope = instance
    timestamp = now
    return deltas
  }
}

export function outerFamily(link: TunnelRow) {
  const tunnel = link.tunnel
  const address = tunnel?.resolved_remote_addr?.url || tunnel?.remote_addr?.url
  if (!address) return ''
  try {
    const host = new URL(address).hostname
    if (host.startsWith('[')) return 'IPv6'
    if (/^\d{1,3}(\.\d{1,3}){3}$/.test(host)) return 'IPv4'
  } catch { /* Some older transports do not have URL addresses. */ }
  return ''
}

export function udpNatTypeName(stunInfo: StunInfo | undefined) {
  if (!stunInfo)
    return ''

  const value = stunInfo.udp_nat_type ?? NatType.Unknown
  const natType = numericValue(value) ?? NatType[value as keyof typeof NatType]
  return udpNatTypeStrMap[natType as NatType] ?? udpNatTypeStrMap[NatType.Unknown]
}
