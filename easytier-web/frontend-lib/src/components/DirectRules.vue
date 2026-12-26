<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import type { NetworkConfig, DirectTarget } from '../types/network'
const props = defineProps<{
  config: NetworkConfig
  targets: DirectTarget[]
  central?: boolean
  current?: DirectTarget
  supported?: boolean
}>()
const { t } = useI18n()
const modes = ['auto', 'prefer_faketcp', 'prefer_udp', 'prefer_tcp', 'only_faketcp', 'only_udp', 'only_tcp']
const locked = computed(() => !props.central && (!!props.config.direct_rules?.member_id || props.supported === false))
const rows = computed(() => {
  const targets = new Map(props.targets.map(p => [p.target, p]))
  for (const item of props.config.direct_rules?.rules ?? []) {
    if (!targets.has(item.target))
      targets.set(item.target, { target: item.target, name: item.target, ambiguous: true })
  }
  return [...targets.values()]
})
const original = new Map((props.config.direct_rules?.rules ?? []).map(r => [r.target, r.mode]))
function mode(target: string) {
  return props.config.direct_rules?.rules.find(r => r.target === target)?.mode ?? 'auto'
}
function select(target: string, event: Event) {
  const value = (event.target as HTMLSelectElement).value
  if (locked.value || !modes.includes(value)) return
  const rules = (props.config.direct_rules?.rules ?? []).filter(rule => rule.target !== target)
  if (value !== 'auto') rules.push({ target, mode: value })
  props.config.direct_rules = { ...props.config.direct_rules, rules }
}
function saved(member: DirectTarget) {
  if (member.online === false) return t('pair.offline')
  if (member.applied == null) return t('pair.unconfirmed')
  return t(member.applied ? 'pair.applied' : 'pair.pending')
}
function disabled(choice: string) {
  return (choice.endsWith('_udp') && props.config.disable_udp_hole_punching)
    || (choice.endsWith('_tcp') && props.config.disable_tcp_hole_punching)
    || (choice.endsWith('_faketcp') && props.config.disable_faketcp_hole_punching)
}
</script>

<template>
  <fieldset v-if="rows.length || locked" class="direct-rules">
    <legend>{{ t('pair.title') }}</legend>
    <p>{{ t(locked ? 'pair.readonly' : central ? 'pair.both' : 'pair.local') }}</p>
    <p>{{ t('pair.scope') }}</p>
    <div v-for="row in rows" :key="row.target" class="pair-row">
      <label :for="'pair-' + row.target">
        <b>{{ row.name }}</b>
        <small v-if="row.name !== row.target" :title="row.target">{{ row.target.slice(-8) }}</small>
      </label>
      <select :id="'pair-' + row.target" :value="mode(row.target)" :disabled="locked || (row.ambiguous && mode(row.target) === 'auto')"
        @change="select(row.target, $event)">
        <option v-for="item in modes" :key="item" :value="item" :disabled="row.ambiguous && item !== 'auto'">
          {{ t('pair.' + item) }}
        </option>
      </select>
      <small v-if="row.ambiguous">{{ t('status.punch_unmatched') }}</small>
      <small v-else-if="central && current">
        {{ mode(row.target) !== (original.get(row.target) ?? 'auto') ? t('pair.unsaved') :
          current.name + ' · ' + saved(current) + '　/　' + row.name + ' · ' + saved(row) }}
      </small>
      <small v-else-if="row.supported === false">{{ t('pair.legacy') }}</small>
      <small v-if="disabled(mode(row.target))">{{ t('pair.disabled') }}</small>
      <small v-if="config.enable_enhanced_udp_punch !== false && ['only_tcp', 'only_faketcp'].includes(mode(row.target))">
        {{ t('enhanced_udp_pair') }}
      </small>
    </div>
  </fieldset>
</template>

<style scoped>
.direct-rules { border:1px solid var(--p-content-border-color,#8885); border-radius:.65rem; padding:.6rem .9rem; min-width:0; }
.direct-rules legend { font-weight:600; padding-inline:.35rem; }
.direct-rules p { font-size:.86rem; line-height:1.45; margin:.1rem 0 .5rem; }
.pair-row { display:grid; grid-template-columns:minmax(0, 1fr) minmax(9rem, 39%); align-items:center; gap:.25rem .8rem; padding:.65rem 0; border-top:1px solid #8884; }
.pair-row label { display:grid; overflow-wrap:anywhere; }
.pair-row small { grid-column:1/-1; opacity:.84; line-height:1.45; overflow-wrap:anywhere; }
.pair-row select { min-width:0; font:inherit; color:var(--p-select-color,inherit); background-color:var(--p-select-background,Canvas); border:1px solid var(--p-select-border-color,#8888); border-radius:.4rem; padding:.42rem; }
</style>
