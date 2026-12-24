import { api, APIError } from '@/api/client'
import type { MediaCoverage } from '@/discovery'

export interface FollowSchedule { kind: 'interval'; minutes: number }
export interface SubtitlePolicy { mode: 'ignore' | 'prefer' | 'require'; languages: string[] }
export type AcquisitionPreference = 'transfer_first' | 'existing_order'
export interface FollowPolicyDefaults { revision: number; subtitles: SubtitlePolicy; acquisition_preference: AcquisitionPreference; updated_at: string }
export interface FollowFilters {
	acquisition_preference?: AcquisitionPreference
  subtitles?: SubtitlePolicy
  resolutions: string[]; video_codecs: string[]; qualities: string[]
  include_keywords: string[]; exclude_keywords: string[]
  release_groups: string[]; exclude_release_groups: string[]
  min_seeders: number; max_age_hours: number | null; min_size_bytes: number | null; max_size_bytes: number | null
}
export interface FollowExecutionSnapshot {
  version: 2; routing_policy: 'source_priority'; seasons: number[]; site_ids: number[]; media_library_id: number
  schedule: FollowSchedule; filters: FollowFilters; max_resources_per_run: number; download_priority: number
}
export interface FollowOption { id: string; name: string; type: string; connection_id?: number }
export interface FollowSiteOption { id: number; name: string; site_type: 'pt' | 'bt' | 'bt_resource' | 'cloud_share' }
export interface FollowLibraryOption { id: number; name: string; storage_type: string; connection_id?: number }
export interface FollowDefaults {
  policy_defaults_revision?: number
  snapshot: FollowExecutionSnapshot; sites: FollowSiteOption[]; downloaders: FollowOption[]
  media_libraries: FollowLibraryOption[]; subscribed_seasons: number[]; coverage: MediaCoverage; unavailable_reason?: string
}
export interface FollowRoutePreview {
  available: boolean
  routes: Array<{
    site_id: number; site_name: string; source_kind: 'pt' | 'bt' | '115_share' | 'quark_share'
    recommended: { downloader_id: string; media_library_id: number } | null
    reason_code: string; reason_message: string
  }>
}
export type FollowStatus = 'active' | 'paused' | 'completed' | 'blocked'
export interface FollowWait { not_before: string; reason: 'provider_cooldown'; recorded_at: string; server_time: string }
export interface FollowSummary {
	 wait?: FollowWait
  id: string; owner_id: number; owner_name?: string; media_type: 'tv'; tmdb_id: number; title: string; year?: number; poster_ref?: string
  status: FollowStatus; revision: number; snapshot: FollowExecutionSnapshot
  progress_target: number; progress_present: number; progress_missing: number; caught_up?: boolean
  last_run_id?: string; last_run?: FollowRunSummary; last_run_at?: string; next_run_at?: string
  last_error_code: string; last_error_message: string; created_at: string; updated_at: string
}
export interface FollowPage { list: FollowSummary[]; total: number; page: number; page_size: number }
export interface FollowRunSummary {
	 wait?: FollowWait
  id: string; job_id: string; trigger: 'scheduled' | 'manual' | 'created'
  status: 'queued' | 'running' | 'no_match' | 'submitted' | 'completed' | 'failed' | 'cancelled' | 'stale'
  subscription_revision: number; searched_names_count: number; candidates: number; selected: number
  filter_summary: Record<string, number>; error_code: string; error_message: string
  started_at?: string; finished_at?: string; created_at: string
}

export function followDefaultsPath(tmdbID: number) { return `/api/v1/follows/defaults?media_type=tv&tmdb_id=${encodeURIComponent(String(tmdbID))}` }
export function followPath(id: string) { return `/api/v1/follows/${encodeURIComponent(id)}` }
export function splitRuleText(value: string) { return [...new Set(value.split(/[,，\n]/).map(item => item.trim()).filter(Boolean))].slice(0, 16) }
export function cloneFollowSnapshot(snapshot: FollowExecutionSnapshot): FollowExecutionSnapshot { return JSON.parse(JSON.stringify(snapshot)) as FollowExecutionSnapshot }
export function canSubmitFollow(defaults: FollowDefaults | null, snapshot: FollowExecutionSnapshot | null) {
  if (!defaults || !snapshot || snapshot.version !== 2 || snapshot.routing_policy !== 'source_priority' || !snapshot.seasons.length || !snapshot.site_ids.length || !snapshot.media_library_id) return false
  if (!defaults.media_libraries.some(item => item.id === snapshot.media_library_id)) return false
  const siteIDs = new Set(defaults.sites.map(item => item.id))
  return snapshot.site_ids.every(id => siteIDs.has(id))
}
export function followStatusLabel(status: FollowStatus) { return ({ active: '追更中', paused: '已暂停', completed: '已完成', blocked: '需要处理' } as const)[status] }
export function followRunStatusLabel(status: FollowRunSummary['status']) { return ({ queued: '等待执行', running: '正在搜索', no_match: '本轮没有可提交资源', submitted: '已提交下载', completed: '本次已补齐', failed: '执行受阻', cancelled: '已取消', stale: '已失效' } as const)[status] }
export function isFollowRevisionConflict(reason: unknown) { return reason instanceof APIError && reason.errorCode === 'follow_revision_conflict' }

export async function loadFollowDefaults(tmdbID: number) { return api<FollowDefaults>(followDefaultsPath(tmdbID)) }
export async function previewFollowRoutes(siteIDs: number[], mediaLibraryID: number, signal?: AbortSignal) {
  return api<FollowRoutePreview>('/api/v1/follows/routes/preview', {
    method: 'POST', body: JSON.stringify({ site_ids: siteIDs, media_library_id: mediaLibraryID }), signal,
  })
}
export async function createFollow(input: { tmdb_id: number; title: string; year?: number; poster_ref?: string; snapshot: FollowExecutionSnapshot }) { return api<FollowSummary>('/api/v1/follows', { method: 'POST', body: JSON.stringify(input) }) }
export async function loadFollow(id: string) { return api<FollowSummary>(followPath(id)) }
export async function updateFollow(id: string, revision: number, snapshot: FollowExecutionSnapshot) { return api<FollowSummary>(followPath(id), { method: 'PUT', body: JSON.stringify({ revision, snapshot }) }) }
export async function followAction(id: string, action: 'pause' | 'resume' | 'search') { return api<FollowSummary | { job_id: string }>(`${followPath(id)}/${action}`, { method: 'POST', body: '{}' }) }
export async function deleteFollow(id: string) { return api<{ deleted: boolean }>(followPath(id), { method: 'DELETE' }) }
