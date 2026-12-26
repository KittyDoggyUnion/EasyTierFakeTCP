<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import type { NatProbe, StunInfo } from '../types/network'
import { numericValue, udpNatTypeName } from '../modules/statusDisplay'

const props = defineProps<{ info?: StunInfo, local?: boolean }>()
const { t, locale } = useI18n()
const states = ['pending', 'success', 'unknown', 'failed', 'timeout']

function category(value: number | string | undefined) {
  const label = udpNatTypeName({ udp_nat_type: value })
  if (label === 'Unknown' && value != null && ![0, '0', 'Unknown'].includes(value))
    return `Unknown (${value})`
  if (locale?.value !== 'cn')
    return label
  return ({
    'No PAT': '端口保留', 'Full Cone': '全锥型', 'Port Restricted': '端口受限',
    'Open Internet': '开放网络', 'Restricted': '地址受限', 'Symmetric': '对称型',
    'Symmetric Easy Inc': '对称型（递增）', 'Symmetric Easy Dec': '对称型（递减）',
    'Symmetric UDP Firewall': '对称型 UDP 防火墙', 'Unknown': '未知',
  } as Record<string, string>)[label] ?? label
}

function probeTime(value: unknown) {
  const seconds = numericValue(value)
  if (!seconds || seconds <= 0) return
  const date = new Date(seconds * 1000)
  if (!Number.isFinite(date.getTime())) return
  return {
    iso: date.toISOString(),
    label: date.toLocaleString(locale?.value === 'cn' ? 'zh-CN' : 'en-GB', { dateStyle: 'short', timeStyle: 'medium' }),
  }
}

function observation(protocol: string, value?: number | string, probe?: NatProbe) {
  const state = !probe ? 'missing' : states[numericValue(probe.state) ?? 0]
  const name = probe && typeof probe.state === 'string' && numericValue(probe.state) == null
    ? probe.state.toLowerCase() : state
  const outcome = states.includes(name) ? name : 'missing'
  const last = probeTime(probe?.last_success_at)
  const historical = last && outcome !== 'success' && probe?.last_success_type != null
  const label = historical ? category(probe?.last_success_type)
    : value != null || (!probe && props.info) ? category(value) : t('status.probe_none')
  return { protocol, label, last, outcome, historical, observed: probeTime(probe?.observed_at) }
}

const rows = computed(() => [
  observation('UDP', props.info?.udp_nat_type, props.local ? props.info?.udp_probe : undefined),
  observation('TCP', props.info?.tcp_nat_type, props.local ? props.info?.tcp_probe : undefined),
])
</script>

<template>
  <div v-if="info || local" :data-nat="local ? 'local' : 'peer'" class="nat-status">
    <div v-for="row in rows" :key="row.protocol" :data-protocol="row.protocol" class="nat-line">
      <b>{{ row.protocol }}</b>
      <span>{{ row.label }}<template v-if="row.historical"> · {{ t('status.probe_history') }}</template></span>
      <template v-if="local">
        <span v-if="row.last" class="nat-date">{{ t('status.probe_last') }}
          <time :datetime="row.last.iso">{{ row.last.label }}</time>
        </span>
        <span :title="row.observed?.label">{{ t('status.probe_' + row.outcome) }}</span>
      </template>
    </div>
    <small v-if="local">{{ t('status.probe_note') }}</small>
  </div>
</template>

<style scoped>
.nat-status { display:grid; gap:.35rem; min-width:0; font-size:.85rem; overflow-wrap:anywhere; }
.nat-line { display:flex; flex-wrap:wrap; gap:.12rem .6rem; align-items:baseline; }
.nat-line b { font-size:.78rem; min-width:2.1rem; }
.nat-status[data-nat="peer"] { min-width:8rem; }
.nat-status[data-nat="local"] { padding:.75rem; border:1px solid var(--p-content-border-color, #8885); border-radius:.6rem; }
.nat-status small { opacity:.8; line-height:1.45; }
.nat-status[data-nat="local"] { container-type:inline-size; margin-bottom:.65rem; }
@container (max-width: 26rem) {
  .nat-line { display:grid; grid-template-columns:2.1rem minmax(0, 1fr) max-content; }
  .nat-date { grid-row:2; grid-column:2/-1; opacity:.8; }
}
</style>
