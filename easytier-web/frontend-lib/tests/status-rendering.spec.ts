import { flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import PrimeVue from 'primevue/config'
import { toRaw } from 'vue'
import { afterEach, describe, expect, it, vi } from 'vitest'
import Status from '../src/components/Status.vue'
import type { NetworkInstance } from '../src/types/network'

vi.mock('vue-i18n', () => ({ useI18n: () => ({ t: (key: string) => key }) }))

const wrappers: VueWrapper[] = []

afterEach(() => {
  wrappers.splice(0).forEach(wrapper => wrapper.unmount())
})

async function render(localStun: unknown, peerStun: unknown, lossRate?: number) {
  const instance = {
    instance_id: '12345678-9abc-def0-fedc-ba9876543210',
    running: true,
    detail: {
      my_node_info: {
        hostname: 'local-node',
        version: 'test',
        peer_id: 1,
        stun_info: localStun,
      },
      peer_route_pairs: [{
        route: {
          hostname: 'remote-node',
          version: 'test',
          cost: 1,
          stun_info: peerStun,
        },
        peer: {
          conns: [{
            conn_id: 'connection',
            ...(lossRate === undefined ? {} : { loss_rate: lossRate }),
          }],
        },
      }],
    },
  } as unknown as NetworkInstance
  const wrapper = mount(Status, {
    props: {
      curNetworkInst: instance,
      api: { get_network_config: vi.fn(async () => ({})) } as any,
    },
    global: {
      plugins: [PrimeVue],
      directives: { tooltip: () => {} },
      stubs: { HumanEvent: true, NetworkChart: true, VpnPortalDialog: true },
    },
  })
  wrappers.push(wrapper)
  await flushPromises()
  return wrapper
}

describe('status protobuf JSON rendering', () => {
  it('keeps UDP success distinct from a TCP timeout and never dates a remote classification locally', async () => {
    const wrapper = await render({
      udp_nat_type: 'PortRestricted', tcp_nat_type: 'NoPAT', last_update_time: '1700000000',
      udp_probe: { state: 'Success', observed_at: '1700000000', last_success_at: '1700000000', last_success_type: 'PortRestricted' },
      tcp_probe: { state: 'Timeout', observed_at: '1699999990', last_success_at: '1699999800', last_success_type: 'NoPAT' },
    }, { udp_nat_type: 'FullCone', tcp_nat_type: 'Symmetric' })
    const local = wrapper.get('[data-nat="local"]')
    expect(local.get('[data-protocol="UDP"]').text()).toContain('Port Restricted')
    expect(local.get('[data-protocol="TCP"]').text()).toContain('No PAT')
    expect(local.get('[data-protocol="TCP"]').text()).toContain('status.probe_timeout')
    expect(local.get('[data-protocol="TCP"] time').attributes('datetime')).toBe('2023-11-14T22:10:00.000Z')
    const peer = wrapper.findAll('tbody tr')[1]
    expect(peer.text()).toContain('Symmetric')
    expect(peer.find('time').exists()).toBe(false)
  })

  it('shows both the connection and last attempt in a single collapsed panel', async () => {
    const view = await render({}, {}, 0.35)
    const instance = structuredClone(toRaw(view.props('curNetworkInst')))
    const pair = instance.detail.peer_route_pairs[0]
    pair.route.peer_id = pair.peer.peer_id = 12
    pair.peer.conns[0].tunnel = { tunnel_type: 'udp', remote_addr: { url: 'udp://[2001:db8::1]:1234' } }
    pair.peer.conns[0].stats = { tx_bytes: '9007199254740992', rx_bytes: '8' }
    instance.detail.sampled_at_ms = '1000'
    instance.detail.punch_diagnostics = [{ peer_id: 12, protocol: 'faketcp', decision: 'retry', outcome: 'no_service' }]
    await view.setProps({ curNetworkInst: instance })
    expect(view.find('.peer-details').exists()).toBe(false)
    await view.get('button[data-p2p-peer="12"]').trigger('click')
    const panel = view.get('.peer-details')
    expect(panel.text()).toContain('IPv6')
    expect(panel.text()).toContain('35%')
    expect(panel.text()).toContain('status.punch_no_service')
    expect(panel.text()).not.toContain('status.punch_unavailable')
    const update = structuredClone(instance)
    update.detail.punch_diagnostics[0].path_unavailable = true
    update.detail.sampled_at_ms = '3000'
    update.detail.peer_route_pairs[0].peer.conns[0].stats.tx_bytes = '9007199254740993'
    await view.setProps({ curNetworkInst: update })
    expect(view.get('.peer-details').text()).toContain('status.punch_unavailable')
    expect(view.get('.peer-details').text()).toContain('↑ 1 B')
    await view.get('button[data-p2p-peer="12"]').trigger('click')
    expect(view.find('.peer-details').exists()).toBe(false)
  })

  it('separates overlay routes from devices and identifies their next hop', async () => {
    const wrapper = await render({}, {})
    const instance = structuredClone(toRaw(wrapper.props('curNetworkInst')))
    const pairs = instance.detail.peer_route_pairs
    Object.assign(pairs[0].route, { cost: 3, next_hop_peer_id: 41 })
    pairs.push({ route: { peer_id: 41, feature_flag: { overlay_owner_peer_id: 1 } } })
    await wrapper.setProps({ curNetworkInst: instance })
    const rows = wrapper.findAll('tbody tr')
    expect(rows).toHaveLength(2)
    expect(rows[1].text()).toContain('status.overlay (3)')
    expect(wrapper.get('details').text()).toContain('Peer ID 41 · status.overlay_owner 1')
  })

  it('renders enum names and leaves unconfirmed loss blank in the real peer table', async () => {
    const wrapper = await render({ udp_nat_type: 'FullCone' }, { udp_nat_type: 'PortRestricted' })
    const rows = wrapper.findAll('tbody tr')
    expect(rows[0].text()).toContain('Full Cone')
    expect(rows[0].text()).not.toContain('0%')
    expect(rows[1].text()).toContain('Port Restricted')
    expect(rows[1].text()).not.toContain('0%')
    await wrapper.findAll('button').find(button => button.text() === 'show_node_details')!.trigger('click')
    expect(wrapper.get('[data-nat="local"] [data-protocol="UDP"]').text()).toContain('Full Cone')
    expect(wrapper.get('[data-nat="local"]').text()).not.toContain('undefined')
  })

  it('renders omitted enum defaults as Unknown but leaves missing STUN data blank', async () => {
    const wrapper = await render({}, undefined, 0.25)
    const rows = wrapper.findAll('tbody tr')
    expect(rows[0].text()).toContain('Unknown')
    expect(rows[1].text()).not.toContain('Unknown')
    expect(rows[1].text()).toContain('25%')
    expect(wrapper.get('[data-nat="local"] [data-protocol="UDP"]').text()).toContain('Unknown')
  })

  it('preserves numeric NAT values from older backends', async () => {
    const wrapper = await render({ udp_nat_type: 1 }, { udp_nat_type: 6 }, 0.5)
    const rows = wrapper.findAll('tbody tr')
    expect(rows[0].text()).toContain('Open Internet')
    expect(rows[1].text()).toContain('Symmetric')
    expect(rows[1].text()).toContain('50%')
  })
})
