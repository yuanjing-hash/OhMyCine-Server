import { filterReasonRows, type ExecutionLogEntry, type ExecutionSummary } from '@/execution-logs'

// Older runs persisted only the total. Use visible events for a breakdown only
// when they account for that total, never as the source of the run's totals.
const contentFailures: Record<string, { key: string; reason: string }> = {
  resource_content_metadata_unavailable: { key: 'content_magnet_unavailable', reason: '条磁力链接未取得文件清单' },
  download_source_invalid: { key: 'content_source_unverified', reason: '个资源未能确认来源或所需文件' },
  pan115_share_expired: { key: 'content_share_expired', reason: '个分享已失效' },
  resource_content_timeout: { key: 'content_timeout', reason: '个资源读取文件清单超时' },
}

function contentReasons(counts: Record<string, number>, events: ExecutionLogEntry[]) {
  const total = counts.content_preparation_failed ?? 0
  if (!total) return []
  const visible: Record<string, number> = {}
  const causes = Object.values(contentFailures)
  const recorded = causes.some(({ key }) => counts[key])
  if (!recorded) {
    for (const { fields } of events) {
      if (fields.event_code !== 'follow.content_preparation_failed') continue
      const key = contentFailures[String(fields.error_code)]?.key
      if (key) visible[key] = (visible[key] ?? 0) + 1
    }
  }
  const source = recorded ? counts : visible
  const known = causes.reduce((sum, { key }) => sum + (source[key] ?? 0), 0)
  if (!recorded && known !== total) return [`${total} 个资源未能核实文件内容`]
  const reasons = causes.filter(({ key }) => source[key]).map(({ key, reason }) => `${source[key]} ${reason}`)
  if (known < total) reasons.push(`另有 ${total - known} 个资源未能核实文件内容`)
  return reasons
}

export function followRunExplanation(run: ExecutionSummary, events: ExecutionLogEntry[] = []) {
  const counts = run.filter_summary ?? {}
  const deferred = counts.candidate_checks_deferred ?? 0
  const budget = run.error_code === 'follow_candidate_budget'
  const noMatch = run.status === 'no_match'
  const held = run.status === 'submitted' && run.accepted_submissions === 0 && counts.active_claims
  const reasons: string[] = []
  let progress = ''
  if (budget || noMatch || run.error_code === 'follow_content_unavailable') {
    reasons.push(...contentReasons(counts, events))
    if (counts.no_missing_coverage) reasons.push(`${counts.no_missing_coverage} 个资源不符合本次缺集要求`)
    if (counts.content_rejected) reasons.push(`${counts.content_rejected} 个资源的文件信息未通过校验`)
    if (counts.cancelled_import) reasons.push(`跳过 ${counts.cancelled_import} 个曾取消入库的资源`)
    if (counts.offline_history_skipped) reasons.push(`跳过 ${counts.offline_history_skipped} 个曾离线下载超时的资源`)
    if (budget && deferred) {
      // Interrupted checks are included in both started and deferred.
      const checked = run.candidates !== undefined ? run.candidates - deferred : undefined
      const limit = counts.candidate_time_limit ? '本轮检查时间已用完。' : counts.candidate_count_limit ? '本轮已达到检查数量上限。' : ''
      progress = limit + (checked !== undefined && checked >= 0 ? `${run.candidates} 个候选中，${checked} 个已有检查结果，` : '') + `${deferred} 个尚未查完。`
    }
    if (noMatch && !reasons.length) {
      const filters = filterReasonRows(counts).filter(({ code }) => !['seeders_unknown_offline', 'seeders_zero_offline', 'coverage_unknown'].includes(code) && !code.startsWith('share_') && !code.startsWith('candidate_'))
      if (filters.length) reasons.push(...filters.slice(0, 3).map(({ label, count }) => `${label} ${count} 个`))
      else if (!run.candidates) reasons.push('本轮搜索没有返回符合订阅条件的候选资源')
      else reasons.push('没有选出可补齐缺集的资源')
    }
  }
  if (held) reasons.push(`${counts.active_claims} 集已有任务在处理，本轮未重复提交`)
  return { progress, reasons, held: !!held }
}
