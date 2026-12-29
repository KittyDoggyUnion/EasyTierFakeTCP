import { mount } from '@vue/test-utils'
import { describe, expect, it, vi } from 'vitest'
import DirectRules from '../src/components/DirectRules.vue'
import { DEFAULT_NETWORK_CONFIG, normalizeNetworkConfig, toBackendNetworkConfig, standaloneTargets } from '../src/types/network'

vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))

const a = '11111111-1111-4111-8111-111111111111'
const b = '22222222-2222-4222-8222-222222222222'
const c = '33333333-3333-4333-8333-333333333333'

describe('per-peer direct protocol selector', () => {
  it('keeps both decisions in a single seven-mode selector, with explicit clear distinct from omission', async () => {
    const config = DEFAULT_NETWORK_CONFIG()
    expect(toBackendNetworkConfig(config).direct_rules).toBeUndefined()
    const view = mount(DirectRules, { props: {
      config, targets: [{ target: b, name: 'B' }, { target: c, name: 'C' }], central: true,
    } })
    expect(view.findAll('select')).toHaveLength(2)
    expect(view.get('select').findAll('option')).toHaveLength(7)
    for (const mode of ['only_faketcp', 'only_tcp', 'only_udp', 'prefer_faketcp', 'prefer_udp', 'prefer_tcp']) {
      await view.get('select').setValue(mode)
      const saved = toBackendNetworkConfig(config)
      const reload = normalizeNetworkConfig(saved)
      expect(reload.direct_rules?.rules).toEqual([{ target: b, mode }])
    }
    await view.get('select').setValue('auto')
    const saved = toBackendNetworkConfig(config)
    expect(saved.direct_rules).toBeDefined()
    expect(normalizeNetworkConfig(saved).direct_rules?.rules).toEqual([])
    view.unmount()
  })

  it('preserves default-on versus a deliberately disabled enhancement', () => {
    for (const value of [undefined, false, true]) {
      const form = normalizeNetworkConfig({ ...DEFAULT_NETWORK_CONFIG(), enable_enhanced_udp_punch: value })
      const saved = toBackendNetworkConfig(form)
      expect(saved.enable_enhanced_udp_punch).toBe(value)
      for (const key of ['enable_enhanced_tcp_punch', 'enable_enhanced_faketcp_punch'] as const) {
        expect(DEFAULT_NETWORK_CONFIG()[key]).toBe(true)
        expect(toBackendNetworkConfig(normalizeNetworkConfig({ ...form, [key]: value }))[key]).toBe(value)
      }
    }
  })

  it('never matches a duplicate instance ID, the local instance, or a machine by name', () => {
    const routes = [a,b,b,c,''].map((inst_id, peer_id) => ({ inst_id, peer_id, hostname: 'same', feature_flag: { persistent_direct_identity: true } }))
    const targets = standaloneTargets(a, routes as any)
    expect(targets.filter(m => !m.ambiguous).map(m => m.target)).toEqual([c])
    expect(targets.find(m => m.target === b)?.ambiguous).toBe(true)
    for (const persistent_direct_identity of [false, undefined]) {
      const old = standaloneTargets(a, [{ inst_id: c, feature_flag: { persistent_direct_identity } }] as any)
      expect(old[0].ambiguous).toBe(true)
    }
  })
})
