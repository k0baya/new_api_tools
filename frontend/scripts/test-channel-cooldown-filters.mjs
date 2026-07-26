import assert from 'node:assert/strict'
import fs from 'node:fs'
import vm from 'node:vm'
import ts from 'typescript'

const source = fs.readFileSync(new URL('../src/lib/channelCooldownFilters.ts', import.meta.url), 'utf8')
const { outputText } = ts.transpileModule(source, {
  compilerOptions: {
    module: ts.ModuleKind.CommonJS,
    target: ts.ScriptTarget.ES2020,
    strict: true,
  },
  fileName: 'channelCooldownFilters.ts',
})

const module = { exports: {} }
vm.runInNewContext(outputText, {
  exports: module.exports,
  module,
}, { filename: 'channelCooldownFilters.js' })

const {
  buildChannelCooldownFilterOptions,
  filterChannelCooldownCandidates,
  mergeSelectedChannelIDs,
  partitionManualCooldownChannels,
  selectedChannelIDsToCSV,
} = module.exports

const channels = [
  {
    id: 53,
    name: 'https://8yes.cc - Pro',
    type: 1,
    type_label: 'OpenAI',
    status: 1,
    status_label: '启用',
    tag: 'premium',
    group: 'pro',
    priority: 10,
    auto_ban: 1,
    base_url: 'https://8yes.cc',
    models: 'gpt-4o,gpt-4.1',
  },
  {
    id: 28,
    name: 'Claude backup',
    type: 14,
    type_label: 'Anthropic',
    status: 2,
    status_label: '禁止',
    tag: 'backup',
    group: 'claude',
    priority: 5,
    auto_ban: 0,
    base_url: 'https://claude.example.com',
    models: 'claude-sonnet-4',
  },
  {
    id: 12,
    name: 'OpenAI spare',
    type: 1,
    type_label: 'OpenAI',
    status: 3,
    status_label: '冷却中',
    tag: '',
    group: 'pro',
    priority: 1,
    auto_ban: 1,
    base_url: 'https://spare.example.com',
    models: 'gpt-4o-mini',
  },
]

const options = buildChannelCooldownFilterOptions(channels)
assert.deepEqual(plain(options.tags.map(option => option.value)), ['backup', 'premium'])
assert.deepEqual(plain(options.groups.map(option => option.value)), ['claude', 'pro'])
assert.deepEqual(plain(options.statuses.map(option => option.value)), ['1', '2', '3'])
assert.deepEqual(plain(options.types.map(option => option.value)), ['1', '14'])

assert.deepEqual(
  plain(filterChannelCooldownCandidates(channels, { search: '8yes' }).map(channel => channel.id)),
  [53],
  'search should match partial base_url/name fields',
)
assert.deepEqual(
  plain(filterChannelCooldownCandidates(channels, { search: 'sonnet', type: '14' }).map(channel => channel.id)),
  [28],
  'search should combine with type filter and match models',
)
assert.deepEqual(
  plain(filterChannelCooldownCandidates(channels, { group: 'pro', status: '1' }).map(channel => channel.id)),
  [53],
  'group/status filters should combine strictly',
)
assert.deepEqual(
  filterChannelCooldownCandidates([{ ...channels[0], tag: 'premium', group: 'pro', status: 1, type: 1 }], {}).length,
  1,
  'single-option datasets still return candidates',
)

assert.equal(
  selectedChannelIDsToCSV(new Set([53, 12, 28, 28])),
  '12,28,53',
  'selected channel IDs should be de-duplicated and copied in ascending order',
)
assert.deepEqual(
  plain(mergeSelectedChannelIDs(new Set([53]), [channels[1], channels[2]])),
  [12, 28, 53],
  'select all current result should merge with existing selections and sort IDs',
)
assert.deepEqual(
  plain(partitionManualCooldownChannels(channels, new Set([12, 28, 53]))),
  {
    enabled: [channels[0]],
    skipped: [channels[1], channels[2]],
  },
  'batch manual cooldown should only act on enabled channels and skip disabled/cooling candidates',
)

function plain(value) {
  return JSON.parse(JSON.stringify(value))
}
