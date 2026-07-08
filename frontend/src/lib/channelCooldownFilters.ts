export interface ChannelCooldownFilterChannel {
  id: number
  name: string
  type: number
  type_label?: string
  status: number
  status_label?: string
  tag: string
  group: string
  base_url?: string
  models?: string
  priority: number
  auto_ban: number
}

export interface ChannelCooldownCandidateFilters {
  search?: string
  tag?: string
  group?: string
  status?: string
  type?: string
}

export interface ChannelCooldownFilterOption {
  value: string
  label: string
}

export interface ChannelCooldownFilterOptions {
  tags: ChannelCooldownFilterOption[]
  groups: ChannelCooldownFilterOption[]
  statuses: ChannelCooldownFilterOption[]
  types: ChannelCooldownFilterOption[]
}

const typeLabels: Record<number, string> = {
  0: 'Unknown',
  1: 'OpenAI',
  2: 'Midjourney',
  3: 'Azure',
  4: 'Ollama',
  5: 'MidjourneyPlus',
  6: 'OpenAIMax',
  7: 'OhMyGPT',
  8: 'Custom',
  9: 'AILS',
  10: 'AIProxy',
  11: 'PaLM',
  12: 'API2GPT',
  13: 'AIGC2D',
  14: 'Anthropic',
  15: 'Baidu',
  16: 'Zhipu',
  17: 'Ali',
  18: 'Xunfei',
  19: '360',
  20: 'OpenRouter',
  21: 'AIProxyLibrary',
  22: 'FastGPT',
  23: 'Tencent',
  24: 'Gemini',
  25: 'Moonshot',
  26: 'ZhipuV4',
  27: 'Perplexity',
  31: 'LingYiWanWu',
  33: 'AWS',
  34: 'Cohere',
  35: 'MiniMax',
  36: 'SunoAPI',
  37: 'Dify',
  38: 'Jina',
  39: 'Cloudflare',
  40: 'SiliconFlow',
  41: 'VertexAI',
  42: 'Mistral',
  43: 'DeepSeek',
  44: 'MokaAI',
  45: 'VolcEngine',
  46: 'BaiduV2',
  47: 'Xinference',
  48: 'xAI',
  49: 'Coze',
  50: 'Kling',
  51: 'Jimeng',
  52: 'Vidu',
  53: 'Submodel',
  54: 'DoubaoVideo',
  55: 'Sora',
  56: 'Replicate',
  57: 'ChatGPT Subscription (Codex)',
  58: 'Advanced Custom',
}

export function channelCooldownTypeLabel(channel: Pick<ChannelCooldownFilterChannel, 'type' | 'type_label'>) {
  return channel.type_label || typeLabels[channel.type] || `类型 ${channel.type}`
}

export function channelCooldownStatusLabel(channel: Pick<ChannelCooldownFilterChannel, 'status' | 'status_label'>) {
  if (channel.status_label) return channel.status_label
  if (channel.status === 1) return '启用'
  if (channel.status === 2) return '禁止'
  if (channel.status === 3) return '冷却中'
  return `状态 ${channel.status}`
}

export function buildChannelCooldownFilterOptions(channels: ChannelCooldownFilterChannel[]): ChannelCooldownFilterOptions {
  return {
    tags: stringOptions(channels.map(channel => channel.tag)),
    groups: stringOptions(channels.map(channel => channel.group)),
    statuses: keyedOptions(channels, channel => String(channel.status), channelCooldownStatusLabel),
    types: keyedOptions(channels, channel => String(channel.type), channelCooldownTypeLabel),
  }
}

export function filterChannelCooldownCandidates(
  channels: ChannelCooldownFilterChannel[],
  filters: ChannelCooldownCandidateFilters,
) {
  const search = normalize(filters.search)
  return channels.filter(channel => {
    if (filters.tag && channel.tag !== filters.tag) return false
    if (filters.group && channel.group !== filters.group) return false
    if (filters.status && String(channel.status) !== filters.status) return false
    if (filters.type && String(channel.type) !== filters.type) return false
    if (!search) return true
    return channelSearchText(channel).includes(search)
  })
}

export function selectedChannelIDsToCSV(ids: Iterable<number>) {
  return sortedUniqueIDs(ids).join(',')
}

export function mergeSelectedChannelIDs(
  currentIDs: Iterable<number>,
  channels: Pick<ChannelCooldownFilterChannel, 'id'>[],
) {
  return sortedUniqueIDs([...currentIDs, ...channels.map(channel => channel.id)])
}

export function partitionManualCooldownChannels(
  channels: ChannelCooldownFilterChannel[],
  selectedIDs: Iterable<number>,
) {
  const selected = new Set(selectedIDs)
  const selectedChannels = channels.filter(channel => selected.has(channel.id))
  return {
    enabled: selectedChannels.filter(channel => channel.status === 1),
    skipped: selectedChannels.filter(channel => channel.status !== 1),
  }
}

function channelSearchText(channel: ChannelCooldownFilterChannel) {
  return normalize([
    channel.id,
    channel.name,
    channel.base_url,
    channel.models,
    channel.tag,
    channel.group,
    channel.type,
    channelCooldownTypeLabel(channel),
    channel.status,
    channelCooldownStatusLabel(channel),
  ].filter(value => value !== undefined && value !== null).join(' '))
}

function normalize(value: unknown) {
  return String(value || '').trim().toLowerCase()
}

function sortedUniqueIDs(ids: Iterable<number>) {
  return Array.from(new Set(Array.from(ids)
    .map(id => Number(id))
    .filter(id => Number.isFinite(id) && id > 0)))
    .sort((a, b) => a - b)
}

function stringOptions(values: string[]) {
  const unique = Array.from(new Set(values.map(value => value.trim()).filter(Boolean))).sort((a, b) => a.localeCompare(b))
  if (unique.length <= 1) return []
  return unique.map(value => ({ value, label: value }))
}

function keyedOptions<T>(
  values: T[],
  valueFor: (value: T) => string,
  labelFor: (value: T) => string,
) {
  const byValue = new Map<string, string>()
  for (const value of values) {
    const key = valueFor(value)
    if (!key) continue
    if (!byValue.has(key)) {
      byValue.set(key, labelFor(value))
    }
  }
  if (byValue.size <= 1) return []
  return Array.from(byValue.entries())
    .sort(([a], [b]) => Number(a) - Number(b))
    .map(([value, label]) => ({ value, label }))
}
