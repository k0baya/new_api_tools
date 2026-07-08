import { useCallback, useEffect, useMemo, useState } from 'react'
import { AlertTriangle, Copy, Clock, PauseCircle, Play, RefreshCw, Snowflake, TimerReset, X } from 'lucide-react'
import { useAuth } from '../contexts/AuthContext'
import { apiFetch, createAuthHeaders } from '../lib/api'
import {
  buildChannelCooldownFilterOptions,
  channelCooldownStatusLabel,
  channelCooldownTypeLabel,
  filterChannelCooldownCandidates,
  mergeSelectedChannelIDs,
  partitionManualCooldownChannels,
  selectedChannelIDsToCSV,
  type ChannelCooldownCandidateFilters,
} from '../lib/channelCooldownFilters'
import { cn } from '../lib/utils'
import { useToast } from './Toast'
import { Badge, Button, Card, CardContent, CardHeader, CardTitle, Input, Select, Tabs, TabsContent, TabsList, TabsTrigger } from './ui'

interface Settings {
  enabled: boolean
  scan_interval_seconds: number
  log_window_seconds: number
  max_logs_per_scan: number
  restore_interval_seconds: number
  require_consecutive_failures: boolean
  updated_at: number
}

interface Rule {
  id: number
  name: string
  enabled: boolean
  channel_scope: string
  channel_ids: number[]
  channel_tags: string[]
  status_codes: string
  timeout_ms: number
  empty_response_threshold: number
  cooldown_seconds: number
  consecutive_threshold: number
  within_seconds: number
  reason_template: string
  priority: number
}

interface Channel {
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

interface CooldownState {
  channel_id: number
  rule_id: number
  channel_name: string
  cooldown_until: number
  trigger_log_id: number
  trigger_status_code: number
  trigger_use_time_ms: number
  trigger_reason: string
  restore_status: string
  last_error: string
  remaining_seconds: number
}

interface EventItem {
  id: number
  event_type: string
  channel_id: number
  channel_name: string
  rule_id: number
  log_id: number
  status_code: number
  use_time_ms: number
  message: string
  created_at: number
}

interface ScanResult {
  scanned_logs: number
  matched: number
  cooldowns_started: number
  cooldowns_extended: number
  skipped: number
  last_log_id: number
}

const defaultSettings: Settings = {
  enabled: false,
  scan_interval_seconds: 30,
  log_window_seconds: 300,
  max_logs_per_scan: 1000,
  restore_interval_seconds: 30,
  require_consecutive_failures: false,
  updated_at: 0,
}

const defaultRuleForm = {
  name: '',
  enabled: true,
  channel_scope: 'selected',
  channel_ids_text: '',
  channel_tags_text: '',
  status_codes: '429,500-599',
  timeout_ms: 30000,
  empty_response_threshold: 0,
  cooldown_seconds: 600,
  consecutive_threshold: 1,
  within_seconds: 300,
  reason_template: '',
  priority: 0,
}

function formatTime(ts?: number) {
  if (!ts) return '-'
  return new Date(ts * 1000).toLocaleString('zh-CN')
}

function formatDuration(seconds: number) {
  if (seconds <= 0) return '已到期'
  if (seconds < 60) return `${seconds} 秒`
  const mins = Math.floor(seconds / 60)
  const rest = seconds % 60
  return rest ? `${mins} 分 ${rest} 秒` : `${mins} 分钟`
}

function csvToNumbers(value: string) {
  return value.split(',').map(v => Number(v.trim())).filter(v => Number.isFinite(v) && v > 0)
}

function csvToStrings(value: string) {
  return value.split(',').map(v => v.trim()).filter(Boolean)
}

export function ChannelCooldown() {
  const { token } = useAuth()
  const { showToast } = useToast()
  const apiUrl = import.meta.env.VITE_API_URL || ''
  const [tab, setTab] = useState('overview')
  const [settings, setSettings] = useState<Settings>(defaultSettings)
  const [rules, setRules] = useState<Rule[]>([])
  const [channels, setChannels] = useState<Channel[]>([])
  const [states, setStates] = useState<CooldownState[]>([])
  const [events, setEvents] = useState<EventItem[]>([])
  const [ruleForm, setRuleForm] = useState(defaultRuleForm)
  const [editingRuleID, setEditingRuleID] = useState<number | null>(null)
  const [loading, setLoading] = useState(false)
  const [saving, setSaving] = useState(false)
  const [scanning, setScanning] = useState(false)
  const [lastScan, setLastScan] = useState<ScanResult | null>(null)
  const [manualCooldownSeconds, setManualCooldownSeconds] = useState(600)
  const [manualCooldownReason, setManualCooldownReason] = useState('manual maintenance')
  const [candidateSearch, setCandidateSearch] = useState('')
  const [candidateFilters, setCandidateFilters] = useState<ChannelCooldownCandidateFilters>({})
  const [selectedChannelIDs, setSelectedChannelIDs] = useState<Set<number>>(() => new Set())
  const [bulkCooling, setBulkCooling] = useState(false)

  const authHeaders = useMemo(() => createAuthHeaders(token), [token])

  const request = useCallback(async (path: string, options: RequestInit = {}) => {
    const response = await apiFetch(`${apiUrl}${path}`, {
      ...options,
      headers: {
        ...authHeaders,
        ...(options.headers || {}),
      },
    })
    const data = await response.json()
    if (!data.success) {
      throw new Error(data.error?.message || data.message || '请求失败')
    }
    return data
  }, [apiUrl, authHeaders])

  const refreshAll = useCallback(async () => {
    setLoading(true)
    try {
      const [settingsResp, rulesResp, channelsResp, statesResp, eventsResp] = await Promise.all([
        request('/api/channel-cooldown/settings'),
        request('/api/channel-cooldown/rules?page_size=200'),
        request('/api/channel-cooldown/channels?limit=1000'),
        request('/api/channel-cooldown/state?status=pending&page_size=100'),
        request('/api/channel-cooldown/events?page_size=50'),
      ])
      setSettings(settingsResp.data)
      setRules(rulesResp.data || [])
      setChannels(channelsResp.data || [])
      setStates(statesResp.data || [])
      setEvents(eventsResp.data || [])
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '加载渠道冷却数据失败')
    } finally {
      setLoading(false)
    }
  }, [request, showToast])

  useEffect(() => {
    void refreshAll()
  }, [refreshAll])

  useEffect(() => {
    const availableIDs = new Set(channels.map(channel => channel.id))
    setSelectedChannelIDs(prev => {
      if (prev.size === 0) return prev
      const nextIDs = new Set(Array.from(prev).filter(id => availableIDs.has(id)))
      return nextIDs.size === prev.size ? prev : nextIDs
    })
  }, [channels])

  const saveSettings = async () => {
    setSaving(true)
    try {
      const resp = await request('/api/channel-cooldown/settings', {
        method: 'PUT',
        body: JSON.stringify(settings),
      })
      setSettings(resp.data)
      showToast('success', '渠道冷却配置已保存')
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '保存失败')
    } finally {
      setSaving(false)
    }
  }

  const submitRule = async () => {
    setSaving(true)
    try {
      const payload = {
        name: ruleForm.name,
        enabled: ruleForm.enabled,
        channel_scope: ruleForm.channel_scope,
        channel_ids: csvToNumbers(ruleForm.channel_ids_text),
        channel_tags: csvToStrings(ruleForm.channel_tags_text),
        status_codes: ruleForm.status_codes,
        timeout_ms: Number(ruleForm.timeout_ms || 0),
        empty_response_threshold: Number(ruleForm.empty_response_threshold || 0),
        cooldown_seconds: Number(ruleForm.cooldown_seconds || 600),
        consecutive_threshold: Number(ruleForm.consecutive_threshold || 1),
        within_seconds: Number(ruleForm.within_seconds || 300),
        reason_template: ruleForm.reason_template,
        priority: Number(ruleForm.priority || 0),
      }
      await request(editingRuleID ? `/api/channel-cooldown/rules/${editingRuleID}` : '/api/channel-cooldown/rules', {
        method: editingRuleID ? 'PUT' : 'POST',
        body: JSON.stringify(payload),
      })
      setRuleForm(defaultRuleForm)
      setEditingRuleID(null)
      showToast('success', editingRuleID ? '规则已更新' : '规则已创建')
      await refreshAll()
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '保存规则失败')
    } finally {
      setSaving(false)
    }
  }

  const editRule = (rule: Rule) => {
    setEditingRuleID(rule.id)
    setRuleForm({
      name: rule.name,
      enabled: rule.enabled,
      channel_scope: rule.channel_scope,
      channel_ids_text: rule.channel_ids.join(','),
      channel_tags_text: rule.channel_tags.join(','),
      status_codes: rule.status_codes,
      timeout_ms: rule.timeout_ms,
      empty_response_threshold: rule.empty_response_threshold || 0,
      cooldown_seconds: rule.cooldown_seconds,
      consecutive_threshold: rule.consecutive_threshold,
      within_seconds: rule.within_seconds,
      reason_template: rule.reason_template,
      priority: rule.priority,
    })
    setTab('rules')
  }

  const deleteRule = async (id: number) => {
    if (!confirm('确认删除这条冷却规则？正在冷却中的渠道不会因此自动恢复。')) return
    try {
      await request(`/api/channel-cooldown/rules/${id}`, { method: 'DELETE' })
      showToast('success', '规则已删除')
      await refreshAll()
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '删除失败')
    }
  }

  const runScan = async () => {
    setScanning(true)
    try {
      const resp = await request('/api/channel-cooldown/scan', { method: 'POST' })
      setLastScan(resp.data)
      showToast('success', `扫描完成：命中 ${resp.data.matched} 次，新增冷却 ${resp.data.cooldowns_started} 个`)
      await refreshAll()
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '扫描失败')
    } finally {
      setScanning(false)
    }
  }

  const restoreChannel = async (channelID: number) => {
    try {
      await request(`/api/channel-cooldown/channels/${channelID}/restore`, {
        method: 'POST',
        body: JSON.stringify({ force: false }),
      })
      showToast('success', '渠道已恢复')
      await refreshAll()
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '恢复失败')
    }
  }

  const cooldownChannel = async (channelID: number) => {
    try {
      await request(`/api/channel-cooldown/channels/${channelID}/cooldown`, {
        method: 'POST',
        body: JSON.stringify({
          cooldown_seconds: Number(manualCooldownSeconds || 600),
          reason: manualCooldownReason || 'manual maintenance',
        }),
      })
      showToast('success', `渠道 #${channelID} 已进入冷却`)
      await refreshAll()
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '手动冷却失败')
    }
  }

  const toggleChannelSelection = (channelID: number) => {
    setSelectedChannelIDs(prev => {
      const next = new Set(prev)
      if (next.has(channelID)) {
        next.delete(channelID)
      } else {
        next.add(channelID)
      }
      return next
    })
  }

  const selectAllFilteredChannels = () => {
    if (filteredChannels.length === 0) return
    setSelectedChannelIDs(prev => new Set(mergeSelectedChannelIDs(prev, filteredChannels)))
  }

  const clearSelectedChannels = () => {
    setSelectedChannelIDs(new Set())
  }

  const copySelectedChannelIDs = async () => {
    if (!selectedChannelIDsText) {
      showToast('info', '请先选择渠道')
      return
    }
    try {
      if (navigator.clipboard?.writeText) {
        await navigator.clipboard.writeText(selectedChannelIDsText)
      } else {
        const textarea = document.createElement('textarea')
        textarea.value = selectedChannelIDsText
        textarea.setAttribute('readonly', '')
        textarea.style.position = 'fixed'
        textarea.style.opacity = '0'
        document.body.appendChild(textarea)
        textarea.select()
        document.execCommand('copy')
        document.body.removeChild(textarea)
      }
      showToast('success', `已复制 ${selectedChannelIDs.size} 个渠道 ID`)
    } catch (error) {
      showToast('error', error instanceof Error ? error.message : '复制失败')
    }
  }

  const bulkCooldownSelectedChannels = async () => {
    if (bulkCooling) return
    if (bulkCooldownTargets.enabled.length === 0) {
      showToast('info', bulkCooldownTargets.skipped.length > 0 ? '所选渠道均非启用状态，已跳过' : '请先选择渠道')
      return
    }
    const cooldownSeconds = Number(manualCooldownSeconds || 600)
    const reason = manualCooldownReason || 'manual maintenance'
    const skippedText = bulkCooldownTargets.skipped.length > 0 ? `；将跳过 ${bulkCooldownTargets.skipped.length} 个非启用渠道` : ''
    if (!confirm(`确认将 ${bulkCooldownTargets.enabled.length} 个启用渠道手动冷却 ${cooldownSeconds} 秒${skippedText}？\n原因：${reason}`)) {
      return
    }

    setBulkCooling(true)
    const successIDs: number[] = []
    const failed: Array<{ id: number; message: string }> = []
    try {
      for (const channel of bulkCooldownTargets.enabled) {
        try {
          await request(`/api/channel-cooldown/channels/${channel.id}/cooldown`, {
            method: 'POST',
            body: JSON.stringify({
              cooldown_seconds: cooldownSeconds,
              reason,
            }),
          })
          successIDs.push(channel.id)
        } catch (error) {
          failed.push({
            id: channel.id,
            message: error instanceof Error ? error.message : '请求失败',
          })
        }
      }
      setSelectedChannelIDs(prev => {
        const next = new Set(prev)
        successIDs.forEach(id => next.delete(id))
        return next
      })
      const failText = failed.length > 0 ? `，失败 ${failed.length} 个（${failed.map(item => `#${item.id}`).join(', ')}）` : ''
      const message = `批量冷却完成：成功 ${successIDs.length} 个，跳过 ${bulkCooldownTargets.skipped.length} 个${failText}`
      showToast(failed.length > 0 ? 'error' : 'success', message)
      await refreshAll()
    } finally {
      setBulkCooling(false)
    }
  }

  const candidateFilterOptions = useMemo(() => buildChannelCooldownFilterOptions(channels), [channels])
  const filteredChannels = useMemo(
    () => filterChannelCooldownCandidates(channels, { ...candidateFilters, search: candidateSearch }),
    [candidateFilters, candidateSearch, channels],
  )
  const hasCandidateFilters = Boolean(
    candidateSearch.trim() ||
    candidateFilters.tag ||
    candidateFilters.group ||
    candidateFilters.status ||
    candidateFilters.type,
  )
  const setCandidateFilter = (key: keyof ChannelCooldownCandidateFilters, value: string) => {
    setCandidateFilters(prev => ({ ...prev, [key]: value || undefined }))
  }
  const selectedChannelIDsText = useMemo(() => selectedChannelIDsToCSV(selectedChannelIDs), [selectedChannelIDs])
  const selectedFilteredCount = useMemo(
    () => filteredChannels.filter(channel => selectedChannelIDs.has(channel.id)).length,
    [filteredChannels, selectedChannelIDs],
  )
  const bulkCooldownTargets = useMemo(
    () => partitionManualCooldownChannels(channels, selectedChannelIDs),
    [channels, selectedChannelIDs],
  )
  const allFilteredChannelsSelected = filteredChannels.length > 0 && selectedFilteredCount === filteredChannels.length

  return (
    <div className={cn('space-y-6', selectedChannelIDs.size > 0 && 'pb-28')}>
      <div className="flex flex-col sm:flex-row sm:items-center sm:justify-between gap-4">
        <div>
          <h2 className="text-2xl font-bold tracking-tight flex items-center gap-2">
            <Snowflake className="h-6 w-6 text-primary" />
            渠道冷却
          </h2>
          <p className="text-sm text-muted-foreground mt-1">基于 NewAPI 日志扫描，对异常渠道临时禁用并到期自动恢复。</p>
        </div>
        <div className="flex gap-2">
          <Button variant="outline" onClick={() => void refreshAll()} disabled={loading}>
            <RefreshCw className="h-4 w-4 mr-2" />刷新
          </Button>
          <Button onClick={runScan} disabled={scanning}>
            <Play className="h-4 w-4 mr-2" />手动扫描
          </Button>
        </div>
      </div>

      <Card className="border-amber-500/30 bg-amber-500/5">
        <CardContent className="pt-4 flex gap-3 text-sm text-amber-700 dark:text-amber-300">
          <AlertTriangle className="h-5 w-5 shrink-0 mt-0.5" />
          <div>
            渠道冷却采用旁路日志扫描模式，会有扫描间隔和 NewAPI 渠道缓存同步延迟。它不会改变 NewAPI 请求超时配置；超时阈值只匹配流式日志的首字延迟（logs.other.frt），连续空回复只支持 0-3 次严格连续判断，命中规则后临时写库禁用渠道。
          </div>
        </CardContent>
      </Card>

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList className="flex flex-wrap h-auto justify-start">
          <TabsTrigger value="overview">概览</TabsTrigger>
          <TabsTrigger value="rules">规则</TabsTrigger>
          <TabsTrigger value="state">当前冷却</TabsTrigger>
          <TabsTrigger value="events">事件日志</TabsTrigger>
        </TabsList>

        <TabsContent value="overview" className="space-y-4">
          <div className="grid gap-4 md:grid-cols-4">
            <Card><CardHeader><CardTitle className="text-sm">总开关</CardTitle></CardHeader><CardContent><Badge variant={settings.enabled ? 'success' : 'secondary'}>{settings.enabled ? '已启用' : '未启用'}</Badge></CardContent></Card>
            <Card><CardHeader><CardTitle className="text-sm">冷却中渠道</CardTitle></CardHeader><CardContent className="text-2xl font-bold">{states.length}</CardContent></Card>
            <Card><CardHeader><CardTitle className="text-sm">规则数量</CardTitle></CardHeader><CardContent className="text-2xl font-bold">{rules.length}</CardContent></Card>
            <Card><CardHeader><CardTitle className="text-sm">最近扫描</CardTitle></CardHeader><CardContent className="text-sm">{lastScan ? `扫描 ${lastScan.scanned_logs} / 命中 ${lastScan.matched}` : '尚未手动扫描'}</CardContent></Card>
          </div>

          <Card>
            <CardHeader><CardTitle>全局配置</CardTitle></CardHeader>
            <CardContent className="grid gap-4 md:grid-cols-3">
              <label className="flex items-center gap-2 text-sm">
                <input type="checkbox" checked={settings.enabled} onChange={e => setSettings({ ...settings, enabled: e.target.checked })} />
                启用后台自动扫描
              </label>
              <label className="space-y-1 text-sm">扫描间隔（秒）<Input type="number" value={settings.scan_interval_seconds} onChange={e => setSettings({ ...settings, scan_interval_seconds: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">首次回看窗口（秒）<Input type="number" value={settings.log_window_seconds} onChange={e => setSettings({ ...settings, log_window_seconds: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">单轮最大日志数<Input type="number" value={settings.max_logs_per_scan} onChange={e => setSettings({ ...settings, max_logs_per_scan: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">恢复检查间隔（秒）<Input type="number" value={settings.restore_interval_seconds} onChange={e => setSettings({ ...settings, restore_interval_seconds: Number(e.target.value) })} /></label>
              <div className="flex items-end"><Button onClick={saveSettings} disabled={saving}>保存配置</Button></div>
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="rules" className="space-y-4">
          <Card>
            <CardHeader><CardTitle>{editingRuleID ? '编辑规则' : '新建规则'}</CardTitle></CardHeader>
            <CardContent className="grid gap-4 md:grid-cols-3">
              <label className="space-y-1 text-sm">名称<Input value={ruleForm.name} onChange={e => setRuleForm({ ...ruleForm, name: e.target.value })} placeholder="OpenAI 5xx cooldown" /></label>
              <label className="space-y-1 text-sm">渠道范围<Select value={ruleForm.channel_scope} onChange={e => setRuleForm({ ...ruleForm, channel_scope: e.target.value })}><option value="selected">指定渠道</option><option value="tag">按标签</option><option value="all">全部渠道</option></Select></label>
              <label className="space-y-1 text-sm">启用<Select value={ruleForm.enabled ? 'true' : 'false'} onChange={e => setRuleForm({ ...ruleForm, enabled: e.target.value === 'true' })}><option value="true">启用</option><option value="false">停用</option></Select></label>
              <label className="space-y-1 text-sm">渠道 ID（逗号分隔）<Input value={ruleForm.channel_ids_text} onChange={e => setRuleForm({ ...ruleForm, channel_ids_text: e.target.value })} placeholder="1,2,3" /></label>
              <label className="space-y-1 text-sm">渠道标签（逗号分隔）<Input value={ruleForm.channel_tags_text} onChange={e => setRuleForm({ ...ruleForm, channel_tags_text: e.target.value })} placeholder="openai,proxy-a" /></label>
              <label className="space-y-1 text-sm">状态码表达式<Input value={ruleForm.status_codes} onChange={e => setRuleForm({ ...ruleForm, status_codes: e.target.value })} placeholder="429,500-599,524" /></label>
              <label className="space-y-1 text-sm">流式首字超时阈值（ms）<Input type="number" value={ruleForm.timeout_ms} onChange={e => setRuleForm({ ...ruleForm, timeout_ms: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">连续空回复<Select value={String(ruleForm.empty_response_threshold)} onChange={e => setRuleForm({ ...ruleForm, empty_response_threshold: Number(e.target.value) })}><option value="0">忽略空回复</option><option value="1">连续 1 次</option><option value="2">连续 2 次</option><option value="3">连续 3 次</option></Select></label>
              <label className="space-y-1 text-sm">冷却时长（秒）<Input type="number" value={ruleForm.cooldown_seconds} onChange={e => setRuleForm({ ...ruleForm, cooldown_seconds: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">连续命中阈值<Input type="number" value={ruleForm.consecutive_threshold} onChange={e => setRuleForm({ ...ruleForm, consecutive_threshold: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">统计窗口（秒）<Input type="number" value={ruleForm.within_seconds} onChange={e => setRuleForm({ ...ruleForm, within_seconds: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">优先级<Input type="number" value={ruleForm.priority} onChange={e => setRuleForm({ ...ruleForm, priority: Number(e.target.value) })} /></label>
              <label className="space-y-1 text-sm">原因模板<Input value={ruleForm.reason_template} onChange={e => setRuleForm({ ...ruleForm, reason_template: e.target.value })} placeholder="可留空" /></label>
              <div className="md:col-span-3 flex gap-2">
                <Button onClick={submitRule} disabled={saving}>{editingRuleID ? '更新规则' : '创建规则'}</Button>
                {editingRuleID && <Button variant="outline" onClick={() => { setEditingRuleID(null); setRuleForm(defaultRuleForm) }}>取消编辑</Button>}
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader><CardTitle>规则列表</CardTitle></CardHeader>
            <CardContent className="overflow-x-auto">
              <table className="w-full min-w-[820px] text-sm">
                <thead><tr className="text-left border-b"><th className="p-2">名称</th><th>范围</th><th>状态码</th><th>首字阈值</th><th>空回复</th><th>冷却</th><th>状态</th><th>操作</th></tr></thead>
                <tbody>
                  {rules.map(rule => (
                    <tr key={rule.id} className="border-b">
                      <td className="p-2 font-medium">{rule.name || `规则 #${rule.id}`}</td>
                      <td>{rule.channel_scope === 'selected' ? rule.channel_ids.join(',') : rule.channel_scope === 'tag' ? rule.channel_tags.join(',') : '全部'}</td>
                      <td>{rule.status_codes || '-'}</td>
                      <td>{rule.timeout_ms || 0} ms</td>
                      <td>{rule.empty_response_threshold ? `连续 ${rule.empty_response_threshold} 次` : '忽略'}</td>
                      <td>{rule.cooldown_seconds} 秒</td>
                      <td><Badge variant={rule.enabled ? 'success' : 'secondary'}>{rule.enabled ? '启用' : '停用'}</Badge></td>
                      <td className="space-x-2"><Button size="sm" variant="outline" onClick={() => editRule(rule)}>编辑</Button><Button size="sm" variant="destructive" onClick={() => void deleteRule(rule.id)}>删除</Button></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="state">
          <Card>
            <CardHeader><CardTitle className="flex items-center gap-2"><PauseCircle className="h-5 w-5" />当前冷却</CardTitle></CardHeader>
            <CardContent className="overflow-x-auto">
              <table className="w-full min-w-[760px] text-sm">
                <thead><tr className="text-left border-b"><th className="p-2">渠道</th><th>原因</th><th>触发日志</th><th>剩余</th><th>到期时间</th><th>操作</th></tr></thead>
                <tbody>
                  {states.map(item => (
                    <tr key={item.channel_id} className="border-b">
                      <td className="p-2 font-medium">#{item.channel_id} {item.channel_name}</td>
                      <td>{item.trigger_reason || item.last_error || '-'}</td>
                      <td>{item.trigger_log_id || '-'} / {item.trigger_status_code || '-'}</td>
                      <td><Badge variant="warning">{formatDuration(item.remaining_seconds)}</Badge></td>
                      <td>{formatTime(item.cooldown_until)}</td>
                      <td><Button size="sm" variant="outline" onClick={() => void restoreChannel(item.channel_id)}><TimerReset className="h-4 w-4 mr-1" />恢复</Button></td>
                    </tr>
                  ))}
                  {states.length === 0 && <tr><td className="p-4 text-muted-foreground" colSpan={6}>当前没有渠道处于冷却中。</td></tr>}
                </tbody>
              </table>
            </CardContent>
          </Card>
        </TabsContent>

        <TabsContent value="events">
          <Card>
            <CardHeader><CardTitle className="flex items-center gap-2"><Clock className="h-5 w-5" />事件日志</CardTitle></CardHeader>
            <CardContent className="overflow-x-auto">
              <table className="w-full min-w-[760px] text-sm">
                <thead><tr className="text-left border-b"><th className="p-2">时间</th><th>类型</th><th>渠道</th><th>状态码/总耗时</th><th>消息</th></tr></thead>
                <tbody>
                  {events.map(event => (
                    <tr key={event.id} className="border-b">
                      <td className="p-2 whitespace-nowrap">{formatTime(event.created_at)}</td>
                      <td><Badge variant="outline">{event.event_type}</Badge></td>
                      <td>{event.channel_id ? `#${event.channel_id} ${event.channel_name}` : '-'}</td>
                      <td>{event.status_code || '-'} / {event.use_time_ms || 0}ms</td>
                      <td>{event.message}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardContent>
          </Card>
        </TabsContent>
      </Tabs>

      <Card>
        <CardHeader>
          <CardTitle className="flex flex-col gap-1 sm:flex-row sm:items-center sm:justify-between">
            <span>渠道候选</span>
            <span className="text-xs font-normal text-muted-foreground">显示 {filteredChannels.length} / {channels.length}</span>
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-3 text-sm">
          <div className="grid gap-3 md:grid-cols-3">
            <label className="space-y-1">手动冷却时长（秒）<Input type="number" value={manualCooldownSeconds} onChange={e => setManualCooldownSeconds(Number(e.target.value))} /></label>
            <label className="space-y-1 md:col-span-2">手动冷却原因<Input value={manualCooldownReason} onChange={e => setManualCooldownReason(e.target.value)} /></label>
          </div>
          <div className="grid gap-2 md:grid-cols-2 xl:grid-cols-6">
            <label className="space-y-1 md:col-span-2 xl:col-span-1">
              搜索渠道
              <Input value={candidateSearch} onChange={e => setCandidateSearch(e.target.value)} placeholder="ID / 名称 / 地址 / 模型 / 标签" />
            </label>
            {candidateFilterOptions.tags.length > 0 && (
              <label className="space-y-1">
                标签
                <Select value={candidateFilters.tag || ''} onChange={e => setCandidateFilter('tag', e.target.value)}>
                  <option value="">全部标签</option>
                  {candidateFilterOptions.tags.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
                </Select>
              </label>
            )}
            {candidateFilterOptions.groups.length > 0 && (
              <label className="space-y-1">
                分组
                <Select value={candidateFilters.group || ''} onChange={e => setCandidateFilter('group', e.target.value)}>
                  <option value="">全部分组</option>
                  {candidateFilterOptions.groups.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
                </Select>
              </label>
            )}
            {candidateFilterOptions.statuses.length > 0 && (
              <label className="space-y-1">
                状态
                <Select value={candidateFilters.status || ''} onChange={e => setCandidateFilter('status', e.target.value)}>
                  <option value="">全部状态</option>
                  {candidateFilterOptions.statuses.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
                </Select>
              </label>
            )}
            {candidateFilterOptions.types.length > 0 && (
              <label className="space-y-1">
                类型
                <Select value={candidateFilters.type || ''} onChange={e => setCandidateFilter('type', e.target.value)}>
                  <option value="">全部类型</option>
                  {candidateFilterOptions.types.map(option => <option key={option.value} value={option.value}>{option.label}</option>)}
                </Select>
              </label>
            )}
            {hasCandidateFilters && (
              <div className="flex items-end">
                <Button
                  type="button"
                  variant="outline"
                  className="w-full"
                  onClick={() => {
                    setCandidateSearch('')
                    setCandidateFilters({})
                  }}
                >
                  清空筛选
                </Button>
              </div>
            )}
          </div>
          <div className="max-h-[560px] overflow-y-auto pr-1">
            <div className="grid gap-2 md:grid-cols-2 lg:grid-cols-3">
              {filteredChannels.map(channel => {
                const isSelected = selectedChannelIDs.has(channel.id)
                return (
                <div
                  key={channel.id}
                  className={cn(
                    'rounded border p-3 space-y-2 bg-card/60 transition-colors',
                    isSelected && 'border-primary/40 border-l-4 border-l-primary bg-primary/5 shadow-sm',
                  )}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="truncate font-medium">#{channel.id} {channel.name}</span>
                    <input
                      type="checkbox"
                      className="h-4 w-4 shrink-0 rounded border-input accent-primary"
                      checked={isSelected}
                      onChange={() => toggleChannelSelection(channel.id)}
                      aria-label={`选择渠道 #${channel.id} ${channel.name}`}
                    />
                  </div>
                  <div className="flex flex-wrap gap-1 text-xs text-muted-foreground">
                    <Badge variant={channel.status === 1 ? 'success' : channel.status === 2 ? 'secondary' : 'warning'}>{channelCooldownStatusLabel(channel)}</Badge>
                    <Badge variant="outline">类型：{channelCooldownTypeLabel(channel)}</Badge>
                    {channel.group && <Badge variant="outline">分组：{channel.group}</Badge>}
                    {channel.tag && <Badge variant="outline">标签：{channel.tag}</Badge>}
                  </div>
                  {(channel.base_url || channel.models) && (
                    <div className="space-y-1 text-xs text-muted-foreground">
                      {channel.base_url && <div className="truncate">地址：{channel.base_url}</div>}
                      {channel.models && <div className="truncate">模型：{channel.models}</div>}
                    </div>
                  )}
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs text-muted-foreground">优先级 {channel.priority || 0} · AutoBan {channel.auto_ban || 0}</span>
                    <Button size="sm" variant="outline" disabled={channel.status !== 1} onClick={() => void cooldownChannel(channel.id)}>
                      <Snowflake className="h-4 w-4 mr-1" />手动冷却
                    </Button>
                  </div>
                </div>
              )})}
              {filteredChannels.length === 0 && (
                <div className="rounded border border-dashed p-6 text-center text-muted-foreground md:col-span-2 lg:col-span-3">
                  没有符合筛选条件的渠道。
                </div>
              )}
            </div>
          </div>
        </CardContent>
      </Card>

      {selectedChannelIDs.size > 0 && (
        <div className="fixed inset-x-0 bottom-4 z-40 px-4">
          <div className="mx-auto flex max-w-4xl flex-col gap-3 rounded-xl border bg-background/95 p-3 shadow-lg backdrop-blur supports-[backdrop-filter]:bg-background/80 sm:flex-row sm:items-center sm:justify-between">
            <div className="min-w-0">
              <div className="text-sm font-medium">已选 {selectedChannelIDs.size} / {channels.length} 个渠道</div>
              <div className="text-xs text-muted-foreground">
                当前结果已选 {selectedFilteredCount} / {filteredChannels.length}；可冷却 {bulkCooldownTargets.enabled.length}，跳过 {bulkCooldownTargets.skipped.length}
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button size="sm" variant="outline" onClick={selectAllFilteredChannels} disabled={filteredChannels.length === 0 || allFilteredChannelsSelected}>
                全选当前结果
              </Button>
              <Button size="sm" variant="outline" onClick={clearSelectedChannels}>
                <X className="mr-1 h-4 w-4" />清空
              </Button>
              <Button size="sm" variant="outline" onClick={() => void copySelectedChannelIDs()}>
                <Copy className="mr-1 h-4 w-4" />复制 ID
              </Button>
              <Button size="sm" onClick={() => void bulkCooldownSelectedChannels()} disabled={bulkCooling || bulkCooldownTargets.enabled.length === 0}>
                <Snowflake className="mr-1 h-4 w-4" />{bulkCooling ? '冷却中...' : '批量冷却'}
              </Button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
