<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import { counterValue, defaultConnId, heartbeatLoss, numericValue, outerFamily, rttMs, type ConnectionDelta, type PeerLinks } from '../modules/statusDisplay'
import type { PunchDiagnostic } from '../types/network'

const props = defineProps<{
  peerId: number
  links?: PeerLinks
  diagnostics?: PunchDiagnostic[]
  deltas: ReadonlyMap<string, ConnectionDelta>
}>()
const { t, locale } = useI18n()
const recent = computed(() => (props.diagnostics ?? []).filter(d => d.peer_id === props.peerId))
const rows = computed(() => (props.links?.conns ?? []).filter(c => !c.is_closed).map(c => ({
  link: c,
  selected: c.conn_id === defaultConnId(props.links?.default_conn_id),
  delta: props.deltas.get(`${props.peerId}:${c.conn_id}`),
  rtt: rttMs(c),
  loss: heartbeatLoss(c),
  family: outerFamily(c),
})))
function bytes(n?: bigint) {
  return n == null ? '—' : n.toLocaleString() + ' B'
}
function time(seconds: number | string | undefined) {
  const epoch = numericValue(seconds)
  if (!epoch || epoch < 0) return ''
  return new Date(epoch * 1000).toLocaleString(locale?.value === 'cn' ? 'zh-CN' : 'en-GB')
}
function label(value: string) {
  return t('status.punch_' + value)
}
</script>

<template>
  <section class="peer-details" :aria-label="t('status.punch_details')">
    <p v-if="recent.some(item => item.path_unavailable)">{{ t('status.punch_unavailable') }}</p>
    <p v-if="!rows.length">{{ t('status.link_none') }}</p>
    <article v-for="{ link, selected, delta, rtt, loss, family } in rows" :key="link.conn_id" class="peer-link">
      <div>
        <b>{{ link.tunnel?.tunnel_type || '—' }} · {{ family || '—' }}</b>
        <span v-if="selected" class="default-badge">{{ t('status.link_default') }}</span>
        <small :title="link.conn_id">#{{ link.conn_id.slice(-8) }}</small>
      </div>
      <div>
        <span>{{ t('status.link_delta') }}{{ delta ? ' · ' + (delta.elapsed / 1000).toFixed(2) + ' ' + t('status.link_seconds') : '' }}</span>
        <strong>↑ {{ bytes(delta?.tx) }} ↓ {{ bytes(delta?.rx) }}</strong>
      </div>
      <div>
        <span>{{ t('status.link_total') }}</span>
        <span>↑ {{ bytes(counterValue(link.stats?.tx_bytes)) }} ↓ {{ bytes(counterValue(link.stats?.rx_bytes)) }}</span>
      </div>
      <div>
        <span>RTT {{ rtt ? rtt + ' ms' : '—' }}</span>
        <span>{{ t('status.heartbeat_loss') }} {{ loss || '—' }}</span>
      </div>
    </article>
    <small v-if="rows.length">{{ t('status.link_note') }}</small>
    <div v-for="item in recent" :key="item.protocol" class="punch-result">
      <b>{{ item.protocol === 'faketcp' ? 'FakeTCP' : item.protocol.toUpperCase() }}</b>
      <span v-if="item.decision">{{ t('status.punch_decision') }} · {{ label(item.decision) }} {{ time(item.observed_at) }}</span>
      <span v-if="item.outcome">{{ t('status.punch_last') }} · {{ item.role ? label(item.role) + ' · ' : '' }}{{ label(item.outcome) }} {{ time(item.attempt_at) }}</span>
      <span v-if="item.retry_at">{{ t('status.punch_until') }} {{ time(item.retry_at) }}</span>
    </div>
    <small v-if="!recent.length">{{ t('status.punch_missing') }}</small>
  </section>
</template>

<style scoped>
.peer-details { font-size:.85rem; line-height:1.55; padding:.65rem; display:grid; gap:.6rem; white-space:normal; overflow-wrap:anywhere; color:inherit; container-type:inline-size; }
.peer-details p { margin:0; }
.peer-link { display:grid; grid-template-columns:1fr 1.35fr 1.35fr 1fr; gap:.5rem; background:color-mix(in srgb,currentColor 4%,transparent); border-radius:.5rem; padding:.65rem; font-variant-numeric:tabular-nums; }
.peer-link > div { display:flex; flex-wrap:wrap; align-items:baseline; gap:.1rem .45rem; }
.peer-link > div:not(:first-child) { flex-direction:column; }
.peer-details small { opacity:.8; font-size:.78rem; }
.punch-result { display:flex; gap:.22rem .9rem; flex-wrap:wrap; border-top:1px solid #8884; padding-top:.45rem; }
.punch-result b { min-width:4.5rem; }
.default-badge { color:var(--p-primary-color); font-weight:600; }
@container (max-width: 40rem) {
  .peer-link { grid-template-columns:1fr; }
  .peer-link > div:not(:first-child) { flex-direction:row; justify-content:space-between; }
  .punch-result { flex-direction:column; }
}
</style>
