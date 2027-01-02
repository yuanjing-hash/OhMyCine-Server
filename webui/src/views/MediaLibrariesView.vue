<script setup lang="ts">
import LibraryReadiness from '@/components/LibraryReadiness.vue'
import ProviderSynchronizationStatus from '@/components/ProviderSynchronizationStatus.vue'
import QuarkIntakeSettings from '@/components/QuarkIntakeSettings.vue'
import ProviderEventReviews from '@/components/ProviderEventReviews.vue'
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { RouterLink } from 'vue-router'
import { api, APIError } from '@/api/client'
import { createLatestRequest } from '@/latest-request'
import { Permissions } from '@/auth/generated-permissions'
import DirectoryPickerDialog from '@/components/DirectoryPickerDialog.vue'
import ClearHistoryButton from '@/components/ClearHistoryButton.vue'
import MediaReorganizationDialog from '@/components/MediaReorganizationDialog.vue'
import MediaLibrarySettingsFields from '@/components/MediaLibrarySettingsFields.vue'
import StructureRecognitionEditor from '@/components/StructureRecognitionEditor.vue'
import StructurePreviewItems from '@/components/StructurePreviewItems.vue'
import { clearDefaultIngestLibrary, draftFromLibrary, emptyMediaLibraryDraft, isActiveLibraryStatus, isMediaLibraryDraftValid, mediaLibraryDeletionNotice, mediaLibraryDraftFingerprint, mediaLibrarySourceDisplayPath, payloadFromDraft, presentLibraryStatus, setDefaultIngestLibrary, supportsSidecarUpload, supportsSTRM, type MediaLibraryDraft } from '@/media-libraries'
import { mediaCatalogDetailEndpoint, mediaCatalogEndpoint, mediaCatalogPageCount, mediaCatalogPageSizes, mediaCatalogVisibleRange, type MediaCatalogMatchFilter, type MediaCatalogPageSize, type MediaCatalogTypeFilter } from '@/media-catalog'
import { structureBulkConflictCodes, structureIssueActions, structureReviewSummary } from '@/media-library-structure'
import type { MediaLibraryStructureReviewSummary } from '@/types/api'
import { useAuthStore } from '@/stores/auth'
import type { ListResponse, MediaCatalogDetail, MediaCatalogItem, MediaCatalogManagedTransfer, MediaClassificationProfileSummary, MediaLibraryDeletionResult, MediaLibraryDetail, MediaLibraryScanRun, MediaLibraryStructureBulkSelection, MediaLibraryStructureDiagnostics, MediaLibraryStructureIssue, MediaLibraryStructureIssueMemberPage, MediaLibraryStructureIssuePage, MediaLibraryStructureIssueSummary, MediaLibraryStructureRepair, MediaLibraryStructureRepairItem, MediaLibraryStructureSelection, MediaLibraryStructureSelectionPreview, MediaRecognitionSummary, PageResponse, StorageSummary, TMDBCandidate } from '@/types/api'

type DetailTab = 'status' | 'runs' | 'entries' | 'settings'
type PickerTarget = 'source' | 'strm'
type CatalogMatchView = MediaCatalogMatchFilter | 'review' | 'manual'

const auth = useAuthStore()
const libraries = ref<MediaLibraryDetail[]>([])
const storages = ref<StorageSummary[]>([])
const profiles = ref<MediaClassificationProfileSummary[]>([])
const selectedID = ref<number | null>(null)
const runs = ref<MediaLibraryScanRun[]>([])
const catalog = ref<MediaCatalogItem[]>([])
const catalogTotal = ref(0)
const catalogPage = ref(1)
const catalogPageSize = ref<MediaCatalogPageSize>(50)
const catalogSearch = ref('')
const catalogType = ref<MediaCatalogTypeFilter>('')
const catalogMatch = ref<CatalogMatchView>('')
const catalogLoading = ref(false)
const catalogError = ref('')
const recognitions = ref<MediaRecognitionSummary[]>([])
const recognitionLoading = ref(false)
const candidateToken = ref('')
const candidates = ref<TMDBCandidate[]>([])
const candidateLoading = ref(false)
const candidateSearched = ref(false)
const manualRecognitionError = ref('')
const manualRecognitionForm = ref<{ title: string; mediaType: 'movie' | 'tv'; year: string }>({ title: '', mediaType: 'movie', year: '' })
const expandedWorkIDs = ref<string[]>([])
const catalogDetails = ref<Record<string, MediaCatalogDetail>>({})
const detailLoadingIDs = ref<string[]>([])
const reorganizationTarget = ref<{ work: MediaCatalogItem; transfer: MediaCatalogManagedTransfer } | null>(null)
const createOpen = ref(false)
const createDraft = ref<MediaLibraryDraft>(emptyMediaLibraryDraft())
const editDraft = ref<MediaLibraryDraft | null>(null)
const activeTab = ref<DetailTab>('status')
const pickerOpen = ref(false)
const pickerTarget = ref<PickerTarget>('source')
const pickerMode = ref<'create' | 'edit'>('create')
const loading = ref(true)
const refreshing = ref(false)
const saving = ref(false)
const error = ref('')
const notice = ref('')
const editBaseline = ref('')
const editSaveFeedback = ref<{ state: 'idle' | 'saving' | 'success' | 'error'; message: string }>({ state: 'idle', message: '' })
const draggedLibraryID = ref<number | null>(null)
const structureOpen = ref(false)
const structureDialog = ref<HTMLElement | null>(null)
const structureStatusError = ref('')
const structureSubmitUncertain = ref(false)
const structureManualToken = ref('')
const structureManualNotice = ref('')
const structureManualSaved = ref<MediaRecognitionSummary | null>(null)
const structureDraftNeedsValidation = ref(false)
const structureDraftValidationLoading = ref(false)
const structureDraftValidationError = ref('')
const structureDraftValidationRequest = createLatestRequest()
const structureStatusRequest = createLatestRequest()
const structureIssuesRequest = createLatestRequest()
const structurePreviewRequest = createLatestRequest()
let structureSession = 0
let structureFailures = 0
let structureTrigger: HTMLElement | null = null
let structureManualTrigger: HTMLElement | null = null
const structureLoading = ref(false)
const structureDiagnostics = ref<MediaLibraryStructureDiagnostics | null>(null)
const structureIssueFilter = ref('all')
const structureReviewState = ref<'pending' | 'handled'>('pending')
const structureReviewRevision = ref(0)
const structureReview = ref<MediaLibraryStructureReviewSummary | null>(null)
const selectedStructureReview = ref<MediaLibraryStructureReviewSummary | null>(null)
const selectedStructureReviewError = ref('')
const selectedStructureReviewLoading = ref(false)
const selectedStructureReviewRequest = createLatestRequest()
const structurePendingTotal = computed(() => structureReview.value?.pending_total ?? null)
const structureHandledTotal = computed(() => structureReview.value?.handled_total ?? null)
const structureReviewSavingToken = ref('')
const structureIssues = ref<MediaLibraryStructureIssueSummary[]>([])
const structureIssueTotal = ref(0)
const structureIssuePage = ref(1)
const structureIssuePageSize = ref(50)
const structureIssuesLoading = ref(false)
const structureIssuesError = ref('')
const structureSelectionDraft = ref<Record<string, MediaLibraryStructureSelection>>({})
const structureSelectionCodes = ref<Record<string, string>>({})
const structureBulkConflictAction = ref<'' | 'keep_recommended' | 'skip'>('')
const structureSelectionLoading = ref(false)
const structureSelectionError = ref('')
const structureSelectionPreview = ref<MediaLibraryStructureSelectionPreview | null>(null)
const structurePreviewReady = ref(false)
const structureLatestRepair = ref<MediaLibraryStructureRepair | null>(null)
const structureRepairFailures = ref<MediaLibraryStructureRepairItem[]>([])
const structureRepairFailureTotal = ref(0)
const structureRepairFailurePage = ref(1)
const structureRepairFailuresLoading = ref(false)
const structureRepairFailuresError = ref('')
const structureRepairRetrying = ref(false)
let pollTimer: number | undefined
let structurePollTimer: number | undefined
let runsRequest: AbortController | null = null
let catalogRequest: AbortController | null = null
const detailRequests = new Map<string, AbortController>()

const selected = computed(() => libraries.value.find(item => item.id === selectedID.value) ?? null)
const selectedStorage = computed(() => storages.value.find(item => item.id === selected.value?.storage_id))
const activeDraft = computed(() => pickerMode.value === 'create' ? createDraft.value : editDraft.value)
const createStorage = computed(() => storages.value.find(item => item.id === createDraft.value.storage_id))
const editStorage = computed(() => storages.value.find(item => item.id === editDraft.value?.storage_id))
const editFingerprint = computed(() => editDraft.value ? mediaLibraryDraftFingerprint(editDraft.value, editStorage.value) : '')
const editDirty = computed(() => Boolean(editDraft.value && editBaseline.value && editFingerprint.value !== editBaseline.value))
const editFormValid = computed(() => Boolean(editDraft.value && isMediaLibraryDraftValid(editDraft.value, editStorage.value)))
const selectedSourceDisplay = computed(() => selected.value ? mediaLibrarySourceDisplayPath(selected.value, storages.value.find(item => item.id === selected.value?.storage_id)) : '')
const shouldPoll = computed(() => libraries.value.some(item => item.retirement) || (activeTab.value !== 'settings' && !editDirty.value && (libraries.value.some(item => isActiveLibraryStatus(item.status) || (item.enabled && (item.status === 'initialization_failed' || item.structure_status === 'pending' || item.structure_status === 'queued' || item.structure_status === 'running' || item.structure_status === 'repairing'))) || runs.value.some(run => run.status === 'running' || run.status === 'catalog_ready'))))
const catalogPages = computed(() => mediaCatalogPageCount(catalogTotal.value, catalogPageSize.value))
const catalogRange = computed(() => mediaCatalogVisibleRange(catalogPage.value, catalogPageSize.value, catalogTotal.value))
const structureAttentionCount = computed(() => structureReview.value ? structureReview.value.pending_total - structureReview.value.pending_repairable_count : null)
const structureClassifications = computed(() => structureReview.value?.[structureReviewState.value === 'pending' ? 'pending_classifications' : 'handled_classifications'])
const structureCategoryButtons = computed(() => {
  const labels = { unrecognized: '识别失败或无匹配', naming_mismatch: '命名不规范', location_mismatch: '目录位置不规范', invalid_path: '非法路径', template_unavailable: '模板问题', duplicate_target: '视频目标冲突', recognition_suspect_conflict: '识别冲突', catalog_duplicate_conflict: '目录事实重复', sidecar_target_conflict: '伴随文件冲突' }
  return Object.entries(labels).map(([key, label]) => ({ code: key === 'unrecognized' ? 'media_unrecognized' : key, label, count: structureClassifications.value?.[key as keyof typeof labels] ?? 0 })).filter(item => item.count > 0)
})
const structureReviewLabel = computed(() => !structureReview.value ? '本次处理统计尚未确认' : structureReview.value.pending_total ? '本次仍有待处理项目' : structureReview.value.handled_total ? '本次待处理已清空 · 可查看已处理记录' : '本次没有待处理项目')
const structureRecognitionInProgress = computed(() => {
  const diagnostics = structureDiagnostics.value
  if (!diagnostics || !['issues', 'healthy'].includes(diagnostics.status)) return false
  return runs.value.some(run => run.generation === diagnostics.generation && ['recognition_queued', 'recognition_running', 'recognition_failed', 'recognition_enqueue_failed'].includes(run.phase))
})
const structureIssuePages = computed(() => Math.max(1, Math.ceil(structureIssueTotal.value / structureIssuePageSize.value)))
const structureSelectedCount = computed(() => structureHandledTotal.value)

function message(reason: unknown) { return reason instanceof Error ? reason.message : '请求失败' }
function dateTime(value: string | null) { return value ? new Date(value).toLocaleString() : '尚无记录' }
function bytes(value: number) { const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']; let amount = value; let index = 0; while (amount >= 1024 && index < units.length - 1) { amount /= 1024; index++ } return `${amount.toFixed(index === 0 ? 0 : 1)} ${units[index]}` }
function episodeLabel(entry: { season: number | null; episode: number | null }) { return entry.episode === null ? '' : `${entry.season === null ? '' : `S${String(entry.season).padStart(2, '0')}`}E${String(entry.episode).padStart(2, '0')}` }
function seasonLabel(number: number) { return number === 0 ? '未分季' : `第 ${number} 季` }
function scanKind(kind: string) { return ({ initial: '首次完整扫描', catch_up: '监听交接对账', event: '文件事件', incremental: '立即/定时增量', full: '手动完整核对', manual: '手动跟进' } as Record<string, string>)[kind] ?? kind }
function scanStatus(run: MediaLibraryScanRun) { if (run.status === 'failed') return { label: '失败', className: 'status-chip status-chip--error' }; if (run.status === 'catalog_ready') return { label: '目录可用 · 识别中', className: 'status-chip status-chip--warning' }; if (run.status === 'superseded') return { label: '已被新扫描替代', className: 'status-chip' }; if (run.status === 'running') return { label: '扫描中', className: 'status-chip status-chip--warning' }; if (run.status === 'success') return { label: run.partial ? '部分完成' : '成功', className: run.partial ? 'status-chip status-chip--warning' : 'status-chip status-chip--ready' }; return { label: '状态待确认', className: 'status-chip status-chip--warning' } }
function scanPhase(phase: string) { return ({ enumerating:'正在读取数据源目录', enumeration_complete:'数据源枚举完成', processing:'128 线程处理中', staging:'分批安全落库', publishing:'正在发布目录', scope_reconciliation:'正在增量对账', scope_fallback:'增量范围不足，改用全量对账', recognition_queued:'目录已发布，等待识别', recognition_running:'目录已发布，后台识别中', recognition_enqueue_failed:'目录可用，识别待恢复', recognition_artifact_enqueue_failed:'识别完成，元数据产物待恢复', recognition_failed:'目录可用，识别正在重试', completed:'全部完成', superseded:'已由更新一代替代', failed:'失败' } as Record<string,string>)[phase] ?? (phase ? '其他处理步骤' : '等待开始') }
const scanErrorLabels:Record<string,string>={media_library_scan_failed:'扫描结果提交失败',media_library_recognition_enqueue_failed:'基础目录可用，后台识别等待恢复',artifact_refresh_schedule_failed:'识别已完成，元数据产物等待恢复'}
const persistenceStageLabels:Record<string,string>={configuration_revalidate:'配置复核',load_existing_entries:'读取已有目录',persist_source_assets:'提交伴随文件',persist_recognition:'提交识别结果',persist_entries:'提交媒体目录',prune_stale_entries:'清理已失效条目',reconcile_tmdb_collections:'更新自动合集',advance_library_generation:'发布目录代际',persist_scan_run:'保存扫描状态',record_media_change:'发布媒体变更'}
const databaseErrorLabels:Record<string,string>={configuration_changed:'扫描期间配置发生变化',foreign_key:'关联数据不完整',unique:'发现重复数据',constraint:'数据不符合约束',busy:'数据库正忙，已完成有限重试',unknown:'未知数据库错误'}
function scanError(run: MediaLibraryScanRun) { if(!run.error_code)return '—';const summary=scanErrorLabels[run.error_code]??'扫描未完成';const detail=[run.persistence_stage?(persistenceStageLabels[run.persistence_stage]??'其他提交步骤'):'',run.database_error_class?(databaseErrorLabels[run.database_error_class]??'未知数据库错误'):''].filter(Boolean).join(' · ');return `${summary}${detail?`（${detail}）`:''}` }
function recognitionErrorLabel(code: string) { return ({ recognition_input_invalid: '无法从文件名推断标题，请手动整理', tmdb_invalid_request: '无法从文件名推断标题，请手动整理', tmdb_no_match: 'TMDB 没有自动匹配结果', tmdb_low_confidence: '自动匹配置信度不足', tmdb_candidate_conflict: '存在多个相似候选', tmdb_credential_unavailable: 'TMDB 未配置' } as Record<string,string>)[code] ?? code }
function structureIssueLabel(code: string) { return ({ media_unrecognized: '自动识别失败或无匹配', missing_season_episode: '缺少季号或集号', invalid_path: '路径不符合安全规则', template_unavailable: '当前命名模板无法应用', recognition_suspect_conflict: '多个不同作品疑似被识别成同一作品', catalog_duplicate_conflict: '同一来源事实在目录中重复', duplicate_target: '多个真实文件会得到同一目标', sidecar_target_conflict: '伴随文件目标冲突', naming_mismatch: '命名不规范', location_mismatch: '目录位置不规范', path_mismatch: '旧诊断：目录或文件名不规范', cloud_transfer_root_misplaced: '历史 115 入库文件位于网盘根目录' } as Record<string,string>)[code] ?? '其他目录问题' }
function structureIssueAction(issue: MediaLibraryStructureIssue) { if (issue.repairable) return '可生成安全整理预览'; return ({ media_unrecognized: '进入媒体清单手动识别', missing_season_episode: '无需处理，保持原文件', invalid_path: '在来源侧修正文件名后重新检查', template_unavailable: '调整分类与命名规则后重新检查', recognition_suspect_conflict: '先核对并修正作品识别；不要删除来源文件', catalog_duplicate_conflict: '先执行一次完整扫描；若仍存在再检查数据源重复事实', duplicate_target: '确认确为同一作品的多个版本后，再决定保留哪一份', sidecar_target_conflict: '请在来源侧改名或清理冲突的字幕、NFO、图片' } as Record<string,string>)[issue.code] ?? '检查来源文件后重新诊断' }
const structureResultUnavailable = computed(() => structureDiagnostics.value?.error_code === 'media_library_structure_unavailable')
function structureStatusLabel(status: MediaLibraryStructureDiagnostics['status']) {
  if (status === 'failed' && structureResultUnavailable.value) return '上次诊断未生成有效结果'
  return ({ pending: '等待首次诊断', queued: '已进入后台队列', running: '后台诊断中', healthy: '目录结构健康', issues: '发现目录结构问题', repairing: '修复任务执行中', failed: '目录结构诊断系统失败' } as Record<string,string>)[status] ?? '状态待确认'
}
function structureIssueStateLabel(issue: MediaLibraryStructureIssueSummary) { return ({ manual_identity_resolved: '已人工识别 · 尚未整理文件', pending_repair: '待自动整理', unrecognized: '等待人工识别', needs_attention: '等待用户决定' } as Record<string,string>)[issue.state] ?? issue.state }
function structureSelectionLabel(action: MediaLibraryStructureSelection['action']) { return ({ repair: '整理此项', keep_recommended: '保留推荐来源', keep_member: '保留指定来源', keep_all_versions: '保留全部文件（自动区分重名）', skip: '本次跳过' } as Record<MediaLibraryStructureSelection['action'], string>)[action] }

async function persistOrder(next: MediaLibraryDetail[]) {
  const previous = libraries.value
  libraries.value = next
  try {
    const data = await api<ListResponse<MediaLibraryDetail>>('/api/v1/media-libraries/order', { method: 'PUT', body: JSON.stringify({ ids: next.map(item => item.id) }) })
    libraries.value = data.list
    notice.value = '媒体库默认选择顺序已保存。'
  } catch (reason) {
    libraries.value = previous
    error.value = message(reason)
  }
}

function moveLibrary(id: number, direction: -1 | 1) {
  const index = libraries.value.findIndex(item => item.id === id)
  const target = index + direction
  if (index < 0 || target < 0 || target >= libraries.value.length) return
  const next = [...libraries.value]
  ;[next[index], next[target]] = [next[target]!, next[index]!]
  void persistOrder(next)
}

function dropLibrary(targetID: number) {
  const sourceID = draggedLibraryID.value
  draggedLibraryID.value = null
  if (sourceID === null || sourceID === targetID) return
  const sourceIndex = libraries.value.findIndex(item => item.id === sourceID)
  const targetIndex = libraries.value.findIndex(item => item.id === targetID)
  if (sourceIndex < 0 || targetIndex < 0) return
  const next = [...libraries.value]
  const [moved] = next.splice(sourceIndex, 1)
  next.splice(targetIndex, 0, moved!)
  void persistOrder(next)
}

async function load(options: { quiet?: boolean; preferred?: number } = {}) {
  if (refreshing.value) return
  refreshing.value = true
  if (!options.quiet) error.value = ''
  try {
    const [libraryData, storageData, profileData] = await Promise.all([
      api<ListResponse<MediaLibraryDetail>>('/api/v1/media-libraries'),
      auth.can(Permissions.StoragesRead) ? api<ListResponse<StorageSummary>>('/api/v1/storages') : Promise.resolve({ list: [], total: 0 }),
      auth.can(Permissions.MediaClassificationProfilesRead) ? api<ListResponse<MediaClassificationProfileSummary>>('/api/v1/media-classification-profiles') : Promise.resolve({ list: [], total: 0 }),
    ])
    libraries.value = libraryData.list
    storages.value = storageData.list.filter(item => item.enabled)
    profiles.value = profileData.list
    const preferred = options.preferred ?? selectedID.value
    selectedID.value = libraries.value.some(item => item.id === preferred) ? preferred : libraries.value[0]?.id ?? null
    if (selected.value) await loadActivity(selected.value.id)
  } catch (reason) {
    if (!options.quiet) error.value = message(reason)
  } finally { refreshing.value = false; loading.value = false; schedulePoll() }
}

async function loadActivity(id: number) {
	if (libraries.value.find(item => item.id === id)?.retirement) { runsRequest?.abort(); runs.value = []; resetCatalog(); return }
	void loadSelectedStructureReview(id)
	await Promise.all([loadRuns(id), activeTab.value === 'entries' ? loadCatalog(id) : Promise.resolve()])
}

async function loadSelectedStructureReview(libraryID: number) {
  if (selectedID.value !== libraryID || selectedStructureReviewLoading.value || structureReviewSavingToken.value || !['issues', 'healthy'].includes(selected.value?.structure_status ?? '')) return
  const request = selectedStructureReviewRequest.begin()
  selectedStructureReviewLoading.value = true
  selectedStructureReviewError.value = ''
  try {
    const result = await api<MediaLibraryStructureIssuePage>(`/api/v1/media-libraries/${libraryID}/structure/issues?page=1&page_size=1&actionable=true&review_state=pending`, { signal: request.signal })
    if (!request.isCurrent() || selectedID.value !== libraryID) return
    const summary = structureReviewSummary(result)
    if (structureReviewSavingToken.value) return
    if (structureOpen.value && structureDiagnostics.value && summary.diagnosis_revision !== structureDiagnostics.value.revision) return
    if (selectedStructureReview.value?.diagnosis_revision === summary.diagnosis_revision && summary.review_revision < selectedStructureReview.value.review_revision) return
    if (structureOpen.value && structureDiagnostics.value?.revision === summary.diagnosis_revision && summary.review_revision < structureReviewRevision.value) return
    selectedStructureReview.value = summary
  } catch (reason) {
    if (request.isCurrent() && selectedID.value === libraryID) { selectedStructureReview.value = null; selectedStructureReviewError.value = message(reason) }
  } finally {
    if (request.isCurrent() && selectedID.value === libraryID) selectedStructureReviewLoading.value = false
    request.finish()
  }
}

function applyStructureReview(result: MediaLibraryStructureIssuePage) {
  const summary = structureReviewSummary(result)
  if (summary.diagnosis_revision !== structureDiagnostics.value?.revision) throw new Error('本次诊断已更新，请先刷新状态再查看处理列表。')
  if (structureReview.value?.diagnosis_revision === summary.diagnosis_revision && summary.review_revision < structureReviewRevision.value) throw new Error('处理记录已更新，请重新读取当前列表。')
  selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false
  structureReview.value = summary; selectedStructureReview.value = summary; selectedStructureReviewError.value = ''
  structureReviewRevision.value = summary.review_revision
}

async function loadRuns(id: number) {
  runsRequest?.abort()
  const controller = new AbortController()
  runsRequest = controller
  try {
    const data = await api<ListResponse<MediaLibraryScanRun>>(`/api/v1/media-libraries/${id}/runs?limit=30`, { signal: controller.signal })
    if (!controller.signal.aborted && selectedID.value === id) runs.value = data.list
  } catch (reason) {
    if (!controller.signal.aborted) throw reason
  } finally {
    if (runsRequest === controller) runsRequest = null
  }
}

async function loadCatalog(id = selectedID.value) {
  if (!id) return
  catalogRequest?.abort()
  const controller = new AbortController()
  catalogRequest = controller
  catalogLoading.value = true
  catalogError.value = ''
  try {
    if (catalogMatch.value === 'unrecognized' || catalogMatch.value === 'review' || catalogMatch.value === 'manual') {
      await loadRecognitions(id, controller)
      return
    }
    const data = await api<PageResponse<MediaCatalogItem>>(mediaCatalogEndpoint(id, { page: catalogPage.value, pageSize: catalogPageSize.value, query: catalogSearch.value, mediaType: catalogType.value, matchStatus: catalogMatch.value === 'matched' ? 'matched' : '' }), { signal: controller.signal })
    if (controller.signal.aborted || selectedID.value !== id) return
    catalog.value = data.list
    catalogTotal.value = data.total
    catalogPage.value = data.page
    expandedWorkIDs.value = expandedWorkIDs.value.filter(workID => data.list.some(item => item.id === workID))
  } catch (reason) {
    if (!controller.signal.aborted) catalogError.value = message(reason)
  } finally {
    if (catalogRequest === controller) { catalogRequest = null; catalogLoading.value = false }
  }
}

async function loadRecognitions(id: number, controller = new AbortController()) {
  recognitionLoading.value = true
  const params = new URLSearchParams({ status: catalogMatch.value === 'manual' || catalogMatch.value === 'review' ? 'matched' : 'unrecognized', page: String(catalogPage.value), page_size: String(catalogPageSize.value) })
  if (catalogMatch.value === 'manual') params.set('manual_only', 'true')
  if (catalogSearch.value.trim()) params.set('query', catalogSearch.value.trim())
  if (catalogType.value) params.set('media_type', catalogType.value)
  try {
    const data = await api<PageResponse<MediaRecognitionSummary>>(`/api/v1/media-libraries/${id}/recognitions?${params}`, { signal: controller.signal })
    if (!controller.signal.aborted && selectedID.value === id) { recognitions.value = data.list; catalogTotal.value = data.total; catalogPage.value = data.page }
  } finally { recognitionLoading.value = false }
}

async function retryRecognition(item: MediaRecognitionSummary) {
  if (!selectedID.value) return
  const completingMetadata = item.status === 'matched'
  await run(async () => {
    let result: MediaRecognitionSummary
    try {
      result = await api<MediaRecognitionSummary>(`/api/v1/media-libraries/${selectedID.value}/recognitions/${encodeURIComponent(item.token)}/retry`, { method: 'POST', body: '{}' })
    } catch (reason) {
      throw new Error(`${completingMetadata ? '补全资料失败' : '自动识别失败'}：${message(reason)}`)
    }
    if (completingMetadata && result.status !== 'matched') throw new Error('补全资料尚未完成，请刷新当前作品状态后重试。')
    notice.value = completingMetadata
      ? '已按当前作品身份检查并补全资料；海报等文件的后续生成进度可在任务中心查看。'
      : result.status === 'matched' ? '已重新识别该项目。' : '自动识别仍未匹配，可使用“手动整理”指定作品。'
    await loadCatalog()
  })
}

function openManualRecognition(item: MediaRecognitionSummary) {
  candidateToken.value = item.token
  candidates.value = []
  candidateSearched.value = false
  manualRecognitionError.value = ''
  const sourceTitle = item.source_directory !== '媒体库根目录' && item.source_directory !== '目录名不可显示'
    ? item.source_directory
    : item.source_summary.replace(/\.[^.]+$/, '')
  manualRecognitionForm.value = { title: (sourceTitle || item.title).trim(), mediaType: item.media_type || 'movie', year: item.release_year ? String(item.release_year) : '' }
}

function closeManualRecognition() {
  candidateToken.value = ''
  candidates.value = []
  candidateSearched.value = false
  manualRecognitionError.value = ''
}

async function findCandidates(item: MediaRecognitionSummary) {
  if (!selectedID.value) return
  const title = manualRecognitionForm.value.title.trim()
  const year = manualRecognitionForm.value.year.trim()
  manualRecognitionError.value = ''
  candidates.value = []
  candidateSearched.value = true
  if (!title) { manualRecognitionError.value = '请输入要搜索的作品标题。'; return }
  if (year && (!/^\d{4}$/.test(year) || Number(year) < 1888 || Number(year) > 2200)) { manualRecognitionError.value = '年份必须在 1888–2200 之间。'; return }
  const params = new URLSearchParams({ title, media_type: manualRecognitionForm.value.mediaType })
  if (year) params.set('year', year)
  candidateLoading.value = true
  try { const data = await api<ListResponse<TMDBCandidate>>(`/api/v1/media-libraries/${selectedID.value}/recognitions/${encodeURIComponent(item.token)}/tmdb-candidates?${params}`); candidates.value = data.list }
  catch (reason) { manualRecognitionError.value = message(reason) }
  finally { candidateLoading.value = false }
}

async function chooseCandidate(item: MediaRecognitionSummary, candidate: TMDBCandidate) {
  if (!selectedID.value) return
  await run(async () => {
    await api(`/api/v1/media-libraries/${selectedID.value}/recognitions/${encodeURIComponent(item.token)}/override`, { method: 'PUT', body: JSON.stringify({ tmdb_id: candidate.id, media_type: candidate.media_type }) })
    closeManualRecognition()
    notice.value = '作品身份已验证并保存，正在读取目录诊断结果。'
    await loadCatalog()
    await viewStructureDiagnostics()
  })
}

async function clearRecognitionOverride(item: MediaRecognitionSummary) {
  if (!selectedID.value) return
  await run(async () => { await api(`/api/v1/media-libraries/${selectedID.value}/recognitions/${encodeURIComponent(item.token)}/override`, { method: 'DELETE', body: '{}' }); closeManualRecognition(); notice.value = '人工匹配已清除并恢复自动识别。'; await loadCatalog() })
}

async function applyCatalogFilters() {
  catalogPage.value = 1
  await loadCatalog()
}

async function changeCatalogPage(page: number) {
  if (page < 1 || page > catalogPages.value || page === catalogPage.value) return
  catalogPage.value = page
  await loadCatalog()
}

async function toggleCatalog(item: MediaCatalogItem) {
  if (expandedWorkIDs.value.includes(item.id)) {
    expandedWorkIDs.value = expandedWorkIDs.value.filter(id => id !== item.id)
    return
  }
  expandedWorkIDs.value = [...expandedWorkIDs.value, item.id]
  if (catalogDetails.value[item.id] || !selectedID.value) return
  const libraryID = selectedID.value
  detailRequests.get(item.id)?.abort()
  const controller = new AbortController()
  detailRequests.set(item.id, controller)
  detailLoadingIDs.value = [...detailLoadingIDs.value, item.id]
  try {
    const detail = await api<MediaCatalogDetail>(mediaCatalogDetailEndpoint(libraryID, item.id), { signal: controller.signal })
    if (!controller.signal.aborted && selectedID.value === libraryID) catalogDetails.value[item.id] = detail
  } catch (reason) {
    if (!controller.signal.aborted) catalogError.value = message(reason)
  } finally {
    if (detailRequests.get(item.id) === controller) detailRequests.delete(item.id)
    detailLoadingIDs.value = detailLoadingIDs.value.filter(id => id !== item.id)
  }
}

function openCatalogReorganization(work: MediaCatalogItem, transfer: MediaCatalogManagedTransfer) {
  reorganizationTarget.value = { work, transfer }
}

async function catalogReorganizationQueued() {
  if (!selectedID.value) return
  catalogDetails.value = {}
  expandedWorkIDs.value = []
  await loadCatalog(selectedID.value)
}

function resetCatalog() {
  catalogRequest?.abort()
  catalogRequest = null
  for (const controller of detailRequests.values()) controller.abort()
  detailRequests.clear()
  catalog.value = []
  catalogTotal.value = 0
  catalogPage.value = 1
  catalogSearch.value = ''
  catalogType.value = ''
  catalogMatch.value = ''
  catalogError.value = ''
  recognitions.value = []; closeManualRecognition()
  expandedWorkIDs.value = []
  catalogDetails.value = {}
  detailLoadingIDs.value = []
}

function schedulePoll() {
  window.clearTimeout(pollTimer)
  if (shouldPoll.value) pollTimer = window.setTimeout(() => void load({ quiet: true }), 2000)
}

function beginCreate() {
  createDraft.value = emptyMediaLibraryDraft(storages.value[0]?.id, profiles.value[0]?.id)
  resetSourceSelection(createDraft.value, storages.value[0])
  createOpen.value = true; error.value = ''; notice.value = ''
}

function openPicker(mode: 'create' | 'edit', target: PickerTarget) {
  pickerMode.value = mode; pickerTarget.value = target; pickerOpen.value = true
}

function directorySelected(value: { path: string; token: string }) {
  const draft = activeDraft.value
  if (!draft) return
  if (pickerTarget.value === 'source') { draft.source_path = value.path; draft.relative_root_token = value.token }
  else { draft.strm_local_path = value.path; draft.strm_local_root_token = value.token }
  pickerOpen.value = false
}

function resetSourceSelection(draft: MediaLibraryDraft, storage?: StorageSummary) {
  draft.relative_root_token = ''
  draft.relative_root = '/'
  draft.source_path = ''
  if (['pan115', 'quark'].includes(storage?.type ?? '') && draft.transfer_mode === 'symlink') draft.transfer_mode = 'move'
}
function normalizeSTRM(draft: MediaLibraryDraft, storage: StorageSummary | undefined) {
  if (!supportsSTRM(storage)) { draft.strm_enabled = false; draft.strm_local_path = ''; draft.strm_local_root_token = '' }
  if (storage?.type === 'local') draft.upload_sidecars = false
  if (storage?.type !== 'pan115') draft.cloud_empty_cleanup_enabled = false
  if (draft.strm_enabled || !supportsSidecarUpload(storage)) draft.upload_sidecars = false
}

async function createLibrary() {
  await run(async () => {
    const created = await api<MediaLibraryDetail>('/api/v1/media-libraries', { method: 'POST', body: JSON.stringify(payloadFromDraft(createDraft.value, createStorage.value)) })
    createOpen.value = false
    notice.value = created.enabled ? '媒体库已创建，首次全量扫描会自动开始。' : '媒体库配置已保存；启用后会自动执行首次全量扫描。'
    await load({ preferred: created.id })
  })
}

async function saveLibrary() {
  if (!selected.value || !editDraft.value) return
  const id = selected.value.id
  saving.value = true
  error.value = ''
  notice.value = ''
  editSaveFeedback.value = { state: 'saving', message: '正在保存媒体库配置…' }
  try {
    const saved = await api<MediaLibraryDetail>(`/api/v1/media-libraries/${id}`, { method: 'PUT', body: JSON.stringify(payloadFromDraft(editDraft.value, editStorage.value)) })
    libraries.value = libraries.value.map(item => item.id === saved.id ? saved : item)
    replaceEditDraft(saved)
    editSaveFeedback.value = { state: 'success', message: '保存成功，新的媒体库配置已生效。' }
    notice.value = '媒体库配置已保存。启停、扫描计划和监听状态将按新配置生效。'
    try { await loadActivity(id) } catch (reason) { error.value = `配置已经保存，但最新状态读取失败：${message(reason)}` }
    schedulePoll()
  } catch (reason) {
    const failure = message(reason)
    error.value = failure
    editSaveFeedback.value = { state: 'error', message: `保存失败：${failure}` }
  } finally { saving.value = false }
}

async function scanNow(mode: 'incremental' | 'full') {
  if (!selected.value) return
  const id = selected.value.id
  const isFull = mode === 'full'
  if (isFull && !window.confirm('完整核对会读取整个媒体库目录，但只处理实际差异；115 大库可能需要较长时间。继续吗？')) return
  await run(async () => { const scan = await api<MediaLibraryScanRun>(`/api/v1/media-libraries/${id}/scan`, { method: 'POST', body: JSON.stringify({ mode }) }); notice.value = scan.status === 'catalog_ready' ? '基础目录已经可用，元数据正在后台识别。' : (isFull ? '完整核对已完成。' : '立即增量扫描已完成。'); await load({ preferred: id }) })
}

async function retryNow() {
  if (!selected.value) return
  const id = selected.value.id
  await run(async () => { await api(`/api/v1/media-libraries/${id}/retry`, { method: 'POST', body: '{}' }); notice.value = '已唤醒该媒体库的初始化重试。'; await load({ preferred: id }) })
}

async function removeLibrary() {
  if (!selected.value || selected.value.retirement || !window.confirm(`确认移除媒体库“${selected.value.name}”？会删除此库的配置、索引、产物清单、诊断及任务历史，但不会删除来源媒体文件、实际 NFO/JPG/STRM 文件、账号播放历史、合集本体或其他库成员。系统会在后台分批处理。`)) return
  const id = selected.value.id
  await run(async () => { const result = await api<MediaLibraryDeletionResult>(`/api/v1/media-libraries/${id}`, { method: 'DELETE', body: '{}' }); notice.value = mediaLibraryDeletionNotice(result); if (result.deleted) selectedID.value = null; await load(result.deleted ? {} : { preferred: id }) })
}

async function setAutoListenDefault() {
  if (!selected.value) return
  await run(async () => {
    const result = await setDefaultIngestLibrary(selected.value!.id)
    notice.value = `已将“${result.media_library_name}”设为该 115 账号的自动监听默认入库库。`
    await load({ preferred: selected.value!.id })
  })
}

async function clearAutoListenDefault() {
  if (!selected.value?.connection_id || !window.confirm('确认取消该 115 账号的自动监听默认入库库？\n\n如果仍有下载器开启生活事件监听，Server 会拒绝此操作。')) return
  const id = selected.value.id
  await run(async () => {
    await clearDefaultIngestLibrary(selected.value!.connection_id!)
    notice.value = '已取消自动监听默认入库库。'
    await load({ preferred: id })
  })
}

async function viewStructureDiagnostics() {
  await showStructureDiagnostics(false)
}

async function showStructureDiagnostics(enqueue: boolean) {
  if (!selected.value) return
  invalidateStructureRequests()
  const session = structureSession
  const libraryID = selected.value.id
  if (!structureOpen.value) structureTrigger = document.activeElement instanceof HTMLElement ? document.activeElement : null
  structureOpen.value = true; structureLoading.value = true; structureDiagnostics.value = null; structureIssueFilter.value = 'all'; structureReviewState.value = 'pending'; structureReviewRevision.value = 0; structureReview.value = null; structureIssuePage.value = 1; structureIssues.value = []; structureIssueTotal.value = 0; structureIssuesError.value = ''; structureSelectionDraft.value = {}; structureSelectionCodes.value = {}; structureBulkConflictAction.value = ''; structureSelectionPreview.value = null; structureSelectionError.value = ''
  structureStatusError.value = ''; structureSubmitUncertain.value = false; structureFailures = 0; structureManualToken.value = ''; structureManualNotice.value = ''
  structureDraftNeedsValidation.value = false; structureDraftValidationError.value = ''
  structureManualSaved.value = null
  structureLatestRepair.value = null; structureRepairFailures.value = []; structureRepairFailureTotal.value = 0; structureRepairFailurePage.value = 1; structureRepairFailuresError.value = ''
  void loadStructureRepairResult(libraryID)
  void nextTick(() => { if (ownsStructure(session, libraryID)) structureDialog.value?.querySelector<HTMLElement>('button')?.focus() })
  if (!enqueue) { await pollStructureDiagnostics(libraryID); return }
  const request = structureStatusRequest.begin()
  try {
    const diagnostics = await api<MediaLibraryStructureDiagnostics>(`/api/v1/media-libraries/${libraryID}/structure/diagnose`, { method: 'POST', body: '{}', signal: request.signal })
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    structureDiagnostics.value = diagnostics
    scheduleStructurePoll(libraryID)
  } catch (reason) {
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    if (reason instanceof APIError && reason.status >= 400 && reason.status < 500) {
      structureStatusError.value = `检测提交未被接受：${message(reason)}`
    } else {
      structureSubmitUncertain.value = true
      structureStatusError.value = '提交结果暂未确认，正在只读核对后台状态；不会自动重复提交检测。'
      scheduleStructurePoll(libraryID)
    }
  } finally {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureLoading.value = false
    request.finish()
  }
}

async function loadStructureRepairResult(libraryID = selected.value?.id) {
  if (!libraryID) return
  try {
    const data = await api<ListResponse<MediaLibraryStructureRepair>>(`/api/v1/media-libraries/${libraryID}/structure/repairs?limit=1`)
    if (!structureOpen.value || selectedID.value !== libraryID) return
    structureLatestRepair.value = data.list[0] ?? null
    const repair = structureLatestRepair.value
    if (repair && repair.failed_items + repair.blocked_items > 0) {
      await loadStructureRepairFailurePage(1, repair)
    } else { structureRepairFailures.value = []; structureRepairFailureTotal.value = 0 }
  } catch { /* Diagnosis remains usable when history loading is unavailable. */ }
}

async function loadStructureRepairFailurePage(pageNumber: number, repair = structureLatestRepair.value) {
  const libraryID = selected.value?.id
  if (!libraryID || !repair || structureRepairFailuresLoading.value) return
  structureRepairFailuresLoading.value = true
  structureRepairFailuresError.value = ''
  try {
    const page = await api<PageResponse<MediaLibraryStructureRepairItem>>(`/api/v1/media-libraries/${libraryID}/structure/repairs/${encodeURIComponent(repair.id)}/items?page=${pageNumber}&page_size=100`)
    if (!structureOpen.value || selectedID.value !== libraryID || structureLatestRepair.value?.id !== repair.id) return
    structureRepairFailures.value = page.list; structureRepairFailureTotal.value = page.total; structureRepairFailurePage.value = page.page
  } catch (reason) {
    if (structureOpen.value && selectedID.value === libraryID && structureLatestRepair.value?.id === repair.id) {
      structureRepairFailuresError.value = `失败项加载失败：${message(reason)}`
    }
  } finally {
    structureRepairFailuresLoading.value = false
  }
}

async function retryStructureRepair() {
  const repair = structureLatestRepair.value
  if (!repair?.job_id || !['partial_failed', 'failed'].includes(repair.phase) || structureRepairRetrying.value) return
  structureRepairRetrying.value = true
  try {
    await api(`/api/v1/jobs/${encodeURIComponent(repair.job_id)}/retry`, { method: 'POST', body: '{}' })
    notice.value = '已只重试失败、被阻断和未完成的整理项；已成功项不会重复执行。'
    structureLatestRepair.value = { ...repair, phase: 'queued' }
  } catch (reason) { structureSelectionError.value = `重试失败：${message(reason)}` }
  finally { structureRepairRetrying.value = false }
}

async function loadStructureIssues(libraryID = selected.value?.id, resetPage = false) {
  if (!libraryID || !structureOpen.value) return
  const session = structureSession
  const request = structureIssuesRequest.begin()
  if (resetPage) structureIssuePage.value = 1
  structureIssuesLoading.value = true
  structureIssuesError.value = ''
  try {
    const params = new URLSearchParams({ page: String(structureIssuePage.value), page_size: String(structureIssuePageSize.value), actionable: 'true', review_state: structureReviewState.value })
    if (structureIssueFilter.value !== 'all') params.set('code', structureIssueFilter.value)
    const result = await api<MediaLibraryStructureIssuePage>(`/api/v1/media-libraries/${libraryID}/structure/issues?${params}`, { signal: request.signal })
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    applyStructureReview(result)
    structureIssues.value = result.list
    structureIssueTotal.value = result.total
    structureIssuePage.value = result.page
    structureIssuePageSize.value = result.page_size
    for (const issue of result.list) if (issue.review_action && issue.review_action !== 'manual_recognition') {
      structureSelectionDraft.value[issue.token] = { issue_token: issue.token, action: issue.review_action, ...(issue.review_member_token ? { member_token: issue.review_member_token } : {}) }
      structureSelectionCodes.value[issue.token] = issue.code
    }
  } catch (reason) {
    if (request.isCurrent() && ownsStructure(session, libraryID)) { structureIssuesError.value = message(reason); structureReview.value = null; selectedStructureReview.value = null; selectedStructureReviewError.value = message(reason) }
  } finally {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureIssuesLoading.value = false
    request.finish()
  }
}

async function setStructureIssueFilter(code: string) {
  structureIssueFilter.value = code
  await loadStructureIssues(selected.value?.id, true)
}

async function setStructureReviewState(state: 'pending' | 'handled') {
  if (structureReviewState.value === state) return
  structureReviewState.value = state
  await loadStructureIssues(selected.value?.id, true)
}

async function changeStructureIssuePage(page: number) {
  if (page < 1 || page > structureIssuePages.value || page === structureIssuePage.value) return
  structureIssuePage.value = page
  await loadStructureIssues()
}

async function setStructureSelection(issue: MediaLibraryStructureIssueSummary, action: MediaLibraryStructureSelection['action'], memberToken = '') {
  if (!structureIssueActions(issue).includes(action)) return
  if (action === 'keep_member' && !issue.members.some(member => member.token === memberToken)) return
  if (!selected.value || !structureDiagnostics.value || structureReviewSavingToken.value) return
  if (!structureReview.value) return
  const session = structureSession, libraryID = selected.value.id
  selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false
  structureIssuesRequest.cancel(); structureIssuesLoading.value = false
  structureReviewSavingToken.value = issue.token; structureSelectionError.value = ''
  try {
    const result = await api<{ review_revision: number }>(`/api/v1/media-libraries/${selected.value.id}/structure/review/issues/${encodeURIComponent(issue.token)}`, { method: 'PUT', body: JSON.stringify({ diagnosis_revision: structureDiagnostics.value.revision, review_revision: structureReviewRevision.value, action, ...(memberToken ? { member_token: memberToken } : {}) }) })
    if (!ownsStructure(session, libraryID)) return
    structureReviewRevision.value = result.review_revision
  } catch (reason) {
    if (!ownsStructure(session, libraryID)) return
    structureSelectionError.value = message(reason)
    if (reason instanceof APIError && reason.status === 409) await pollStructureDiagnostics(selected.value.id)
    return
  } finally { if (ownsStructure(session, libraryID)) structureReviewSavingToken.value = '' }
  if (!ownsStructure(session, libraryID)) return
  const next = { ...structureSelectionDraft.value }
  next[issue.token] = { issue_token: issue.token, action, ...(memberToken ? { member_token: memberToken } : {}) }
  structureSelectionDraft.value = next
  structureSelectionCodes.value = { ...structureSelectionCodes.value, [issue.token]: issue.code }
  structurePreviewRequest.cancel(); structureSelectionLoading.value = false
  structureSelectionPreview.value = null
  structureSelectionError.value = ''
  await loadStructureIssues(libraryID)
}

async function undoStructureSelection(issue: MediaLibraryStructureIssueSummary) {
  if (!selected.value || !structureDiagnostics.value || structureReviewSavingToken.value || issue.review_state === 'submitted') return
  const session = structureSession, libraryID = selected.value.id
  selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false
  structureIssuesRequest.cancel(); structureIssuesLoading.value = false
  structureReviewSavingToken.value = issue.token; structureSelectionError.value = ''
  try {
    const result = await api<{ review_revision: number }>(`/api/v1/media-libraries/${selected.value.id}/structure/review/issues/${encodeURIComponent(issue.token)}`, { method: 'DELETE', body: JSON.stringify({ diagnosis_revision: structureDiagnostics.value.revision, review_revision: structureReviewRevision.value }) })
    if (!ownsStructure(session, libraryID)) return
    structureReviewRevision.value = result.review_revision
    const draft = { ...structureSelectionDraft.value }, codes = { ...structureSelectionCodes.value }; delete draft[issue.token]; delete codes[issue.token]; structureSelectionDraft.value = draft; structureSelectionCodes.value = codes
    structureSelectionPreview.value = null
    await loadStructureIssues(libraryID)
  } catch (reason) { if (ownsStructure(session, libraryID)) { structureSelectionError.value = message(reason); if (reason instanceof APIError && reason.status === 409) await pollStructureDiagnostics(libraryID) } }
  finally { if (ownsStructure(session, libraryID)) structureReviewSavingToken.value = '' }
}

async function loadMoreStructureMembers(issue: MediaLibraryStructureIssueSummary) {
  if (!selected.value) return
  try {
    const page = Math.floor(issue.members.length / 200) + 1
    const result = await api<MediaLibraryStructureIssueMemberPage>(`/api/v1/media-libraries/${selected.value.id}/structure/issues/${encodeURIComponent(issue.token)}/members?page=${page}&page_size=200`)
    const known = new Set(issue.members.map(member => member.token)); issue.members.push(...result.list.filter(member => !known.has(member.token)))
  } catch (reason) { structureIssuesError.value = message(reason) }
}

async function setStructureBulkConflictAction(action: 'keep_recommended' | 'skip') {
  const codes = structureBulkConflictCodes(action)
  await saveStructureBulkReview(action, codes, '冲突')
}

async function skipCurrentStructureCategory() {
  if (structureIssueFilter.value === 'all') return
  const codes = structureBulkConflictCodes('skip', structureIssueFilter.value)
  await saveStructureBulkReview('skip', codes, '本类问题')
}

async function saveStructureBulkReview(action: 'keep_recommended' | 'skip', codes: string[], description: string) {
  if (!selected.value || !structureDiagnostics.value || structureReviewSavingToken.value) return
  if (!codes.length) return
  const session = structureSession, libraryID = selected.value.id
  selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false
  structureIssuesRequest.cancel(); structureIssuesLoading.value = false
  structurePreviewRequest.cancel()
  structureSelectionLoading.value = false
  structureSelectionPreview.value = null
  structureReviewSavingToken.value = 'bulk'; structureSelectionError.value = ''
  try {
    const result = await api<{ review_revision: number; updated: number }>(`/api/v1/media-libraries/${selected.value.id}/structure/review/bulk`, { method: 'POST', body: JSON.stringify({ diagnosis_revision: structureDiagnostics.value.revision, review_revision: structureReviewRevision.value, codes, action }) })
    if (!ownsStructure(session, libraryID)) return
    structureReviewRevision.value = result.review_revision
    structureBulkConflictAction.value = ''
    structureSelectionPreview.value = null
    structureManualNotice.value = action === 'skip' ? `已将 ${result.updated} 个${description}保存为本次跳过。` : `已将 ${result.updated} 个${description}按推荐来源保存到本次已处理。`
    await loadStructureIssues(libraryID)
  } catch (reason) { if (ownsStructure(session, libraryID)) { structureSelectionError.value = message(reason); if (reason instanceof APIError && reason.status === 409) await pollStructureDiagnostics(libraryID) } }
  finally { if (ownsStructure(session, libraryID)) structureReviewSavingToken.value = '' }
}

async function previewStructureSelections(currentTypeOnly = false) {
  if (!selected.value || !structureDiagnostics.value || !structureReview.value || structureIssuesError.value || structureDraftNeedsValidation.value) return
  const code = currentTypeOnly && structureIssueFilter.value !== 'all' ? structureIssueFilter.value : ''
  // The Server workspace is authoritative across refreshes, tabs and devices.
  // Local mirrors are presentation/reconciliation state only and must never
  // reintroduce a choice that another client already changed or removed.
  const selections: MediaLibraryStructureSelection[] = []
  const bulkActions: MediaLibraryStructureBulkSelection[] = []
  structureSelectionLoading.value = true
  structureSelectionError.value = ''
  const session = structureSession
  const libraryID = selected.value.id
  const request = structurePreviewRequest.begin()
  try {
    const preview = await api<MediaLibraryStructureSelectionPreview>(`/api/v1/media-libraries/${libraryID}/structure/selection-preview`, { method: 'POST', body: JSON.stringify({ revision: structureDiagnostics.value.revision, review_revision: structureReviewRevision.value, review_code: code, include_automatic_repairs: true, selections, bulk_actions: bulkActions }), signal: request.signal })
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureSelectionPreview.value = preview
  } catch (reason) {
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    structureSelectionPreview.value = null
    structureSelectionError.value = `生成冻结预览失败：${message(reason)}。没有移动任何文件。`
    if (reason instanceof APIError && reason.status === 409) await pollStructureDiagnostics(libraryID)
  } finally {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureSelectionLoading.value = false
    request.finish()
  }
}

async function repairStructureSelections() {
  if (!selected.value || !structureSelectionPreview.value || !structurePreviewReady.value) return
  const preview = structureSelectionPreview.value
  if (!window.confirm(`确认执行 ${preview.move_count} 个整理动作，并将 ${preview.recycle_count} 个落选文件移入可恢复回收站？本次还会跳过 ${preview.skipped_count} 项。`)) return
  const id = selected.value.id
  const session = structureSession
  await run(async () => {
    let repair: MediaLibraryStructureRepair
    try {
      repair = await api<MediaLibraryStructureRepair>(`/api/v1/media-libraries/${id}/structure/selection-repair`, { method: 'POST', body: JSON.stringify({ confirmation_token: preview.confirmation_token }) })
    } catch (reason) {
      if (ownsStructure(session, id)) {
        const definitelyRejected = reason instanceof APIError && reason.status >= 400 && reason.status < 500
        structureSelectionError.value = definitelyRejected ? `开始整理未提交：${message(reason)}` : `执行结果未确认，请先核对后台任务：${message(reason)}`
        structureSelectionPreview.value = null
      }
      return
    }
    if (!ownsStructure(session, id)) return
    notice.value = `已提交 ${repair.total_items} 个目录处理动作；完成后会自动重新扫描。`
    structureOpen.value = false
    structureDiagnostics.value = null
    structureSelectionPreview.value = null
    await load({ quiet: true, preferred: id })
  })
}

function openStructureRecognition(issue: MediaLibraryStructureIssueSummary) {
  if (!issue.recognition_token) { structureIssuesError.value = '当前问题没有可直接定位的识别记录，请重新检查后再试；不会按标题猜测作品。'; return }
  structureManualTrigger = document.activeElement instanceof HTMLElement ? document.activeElement : null
  structureManualToken.value = issue.recognition_token
  structureManualNotice.value = ''
}

async function returnFromStructureRecognition(saved?: MediaRecognitionSummary, restored = false) {
  const recognitionToken = structureManualToken.value
  structureManualToken.value = ''
  void nextTick(() => structureManualTrigger?.focus())
  if (saved && selectedID.value) {
    structureManualSaved.value = saved
    structureManualNotice.value = restored ? '已恢复自动识别，正在刷新本次检测结果。' : '作品身份已保存，文件尚未整理。正在保存到本次已处理。'
    structurePreviewRequest.cancel()
    structureSelectionLoading.value = false
    structureSelectionPreview.value = null
    try {
      const diagnostics = await api<MediaLibraryStructureDiagnostics>(`/api/v1/media-libraries/${selectedID.value}/structure`)
      structureDiagnostics.value = diagnostics
      const reviewParams = new URLSearchParams({ page: '1', page_size: '1', actionable: 'true', review_state: structureReviewState.value })
      if (structureIssueFilter.value !== 'all') reviewParams.set('code', structureIssueFilter.value)
      const review = await api<MediaLibraryStructureIssuePage>(`/api/v1/media-libraries/${selectedID.value}/structure/issues?${reviewParams}`)
      applyStructureReview(review)
      const endpoint = `/api/v1/media-libraries/${selectedID.value}/structure/review/recognitions/${encodeURIComponent(recognitionToken || saved.token)}`
      const result = await api<{ review_revision: number }>(endpoint, { method: restored ? 'DELETE' : 'PUT', body: JSON.stringify({ diagnosis_revision: diagnostics.revision, review_revision: structureReviewRevision.value }) })
      structureReviewRevision.value = result.review_revision
      structureManualNotice.value = restored ? '已恢复自动识别；本次处理标记已撤销。' : '作品身份已保存到本次已处理，文件尚未整理。'
    } catch (reason) { structureManualNotice.value = `身份结果已更新，但本次处理状态需要刷新核对：${message(reason)}` }
    structureDraftNeedsValidation.value = true
    await validateStructureDraft()
    await pollStructureDiagnostics(selectedID.value)
  }
}

async function validateStructureDraft() {
  const libraryID = selectedID.value
  if (!libraryID || !structureOpen.value) return
  const session = structureSession
  const request = structureDraftValidationRequest.begin()
  structureDraftValidationLoading.value = true; structureDraftValidationError.value = ''
  try {
    const result = await api<{ revision: string; invalid_issue_tokens: string[] }>(`/api/v1/media-libraries/${libraryID}/structure/selection-status`, { method: 'POST', body: JSON.stringify({ issue_tokens: Object.keys(structureSelectionDraft.value) }), signal: request.signal })
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    const draft = { ...structureSelectionDraft.value }, codes = { ...structureSelectionCodes.value }
    let removed = 0
    for (const token of result.invalid_issue_tokens) {
      if (draft[token]) { delete draft[token]; delete codes[token]; removed++ }
    }
    structureSelectionDraft.value = draft; structureSelectionCodes.value = codes
    structureDraftNeedsValidation.value = false
    structureManualNotice.value = `作品身份已保存，文件尚未整理。分页、筛选和未受影响的草稿已保留；${removed ? `${removed} 项旧问题已变化，对应选择已清除，请为新结果重新选择。` : '已选问题仍然有效。'}执行前必须重新预览。`
  } catch (reason) {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureDraftValidationError.value = `身份已保存，但草稿核对暂未完成：${message(reason)}。重新核对只读取状态，不会再次保存识别或移动文件。`
  } finally {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureDraftValidationLoading.value = false
    request.finish()
  }
}

async function pollStructureDiagnostics(libraryID: number) {
  if (!structureOpen.value || selected.value?.id !== libraryID || document.hidden) return
  window.clearTimeout(structurePollTimer)
  const session = structureSession
  const request = structureStatusRequest.begin()
  try {
    const diagnostics = await api<MediaLibraryStructureDiagnostics>(`/api/v1/media-libraries/${libraryID}/structure`, { signal: request.signal })
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    structureDiagnostics.value = diagnostics
    if (structureReview.value?.diagnosis_revision !== diagnostics.revision) {
      structureReview.value = null
      selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false
      selectedStructureReview.value = null
    }
    structureStatusError.value = ''; structureFailures = 0
    if (diagnostics.status === 'pending') {
      scheduleStructurePoll(libraryID, 5000)
    } else if (diagnostics.status === 'queued' || diagnostics.status === 'running') {
      structureSubmitUncertain.value = false
      scheduleStructurePoll(libraryID)
    } else {
      if (structureSubmitUncertain.value) structureStatusError.value = '已读取现有诊断，但无法确认刚才的检测是否受理；没有重复提交。可核对结果后手动重新检查。'
      if (diagnostics.status === 'healthy' || diagnostics.status === 'issues') await loadStructureIssues(libraryID)
    }
  } catch (reason) {
    if (!request.isCurrent() || !ownsStructure(session, libraryID)) return
    structureStatusError.value = `状态暂时读取失败，保留上次进度并自动重试：${message(reason)}`
    structureFailures++
    const terminal = reason instanceof APIError && ((reason.status === 401 && reason.errorCode === 'NOT_AUTHENTICATED') || reason.status === 403 || reason.status === 404)
    if (!terminal) scheduleStructurePoll(libraryID, Math.min(15000, 750 * 2 ** Math.min(structureFailures, 5)))
    else { structureDiagnostics.value = null; structureReview.value = null; selectedStructureReview.value = null; selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false; selectedStructureReviewError.value = message(reason); structureIssues.value = []; structureSelectionPreview.value = null; structureSelectionDraft.value = {}; structureSelectionCodes.value = {} }
  } finally {
    if (request.isCurrent() && ownsStructure(session, libraryID)) structureLoading.value = false
    request.finish()
  }
}

function ownsStructure(session: number, libraryID: number) { return structureSession === session && structureOpen.value && selectedID.value === libraryID }
function scheduleStructurePoll(libraryID: number, delay = 750) {
  window.clearTimeout(structurePollTimer)
  if (!document.hidden && structureOpen.value) structurePollTimer = window.setTimeout(() => void pollStructureDiagnostics(libraryID), delay)
}
function invalidateStructureRequests() {
  structureSession++; window.clearTimeout(structurePollTimer)
  structureStatusRequest.cancel(); structureIssuesRequest.cancel(); structurePreviewRequest.cancel(); structureDraftValidationRequest.cancel()
  structureLoading.value = false; structureIssuesLoading.value = false; structureSelectionLoading.value = false
  structureDraftValidationLoading.value = false
  structureReviewSavingToken.value = ''
}
function structureVisibilityChanged() {
  if (document.hidden) {
    // A large frozen preview is an explicit user action. Keep that POST alive
    // across a tab/window switch; cancelling it here used to reset the button
    // silently while the Server could still finish and persist an orphan draft.
    window.clearTimeout(structurePollTimer)
    structureStatusRequest.cancel(); structureIssuesRequest.cancel(); structureDraftValidationRequest.cancel()
    structureLoading.value = false; structureIssuesLoading.value = false; structureDraftValidationLoading.value = false
  }
  else if (structureOpen.value && selectedID.value) { void pollStructureDiagnostics(selectedID.value); if (structureDraftNeedsValidation.value) void validateStructureDraft() }
}
function structureKeydown(event: KeyboardEvent) {
  if (!structureOpen.value) return
  if (event.key === 'Escape' && !saving.value) { event.preventDefault(); if (structureManualToken.value) returnFromStructureRecognition(); else structureOpen.value = false }
  if (event.key !== 'Tab') return
  const controls = Array.from(structureDialog.value?.querySelectorAll<HTMLElement>('button:not(:disabled),input:not(:disabled),select:not(:disabled),a[href]') ?? []).filter(item => !item.closest('[hidden]'))
  const first = controls[0], last = controls.at(-1)
  if (!first || !last) return
  if (!structureDialog.value?.contains(document.activeElement) || (!event.shiftKey && document.activeElement === last)) { event.preventDefault(); first.focus() }
  else if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus() }
}

async function repairStructure(workID: string) {
  if (!selected.value) return
  const id = selected.value.id
  await run(async () => {
    await api<MediaLibraryStructureRepair>(`/api/v1/media-libraries/${id}/structure/repair`, { method: 'POST', body: JSON.stringify({ work_id: workID }) })
    notice.value = '该作品的目录修复已进入队列；完成后会自动重新扫描。'
    await load({ quiet: true, preferred: id })
  })
}

async function run(action: () => Promise<void>) { saving.value = true; error.value = ''; notice.value = ''; try { await action() } catch (reason) { error.value = message(reason) } finally { saving.value = false } }

watch(selectedID, async id => {
	selectedStructureReviewRequest.cancel(); selectedStructureReviewLoading.value = false; selectedStructureReview.value = null; selectedStructureReviewError.value = ''
	structureOpen.value = false; invalidateStructureRequests(); structureManualToken.value = ''
	runs.value = []; resetCatalog(); activeTab.value = 'status'
  editSaveFeedback.value = { state: 'idle', message: '' }
  if (id) { const library = libraries.value.find(item => item.id === id); if (library) replaceEditDraft(library); else clearEditDraft(); try { await loadActivity(id) } catch (reason) { error.value = message(reason) } }
  else clearEditDraft()
})
watch(selected, library => { if (library && !editDirty.value && !saving.value) replaceEditDraft(library) })
watch(() => selected.value?.retirement, retirement => {
  if (!retirement) return
  structureOpen.value = false; invalidateStructureRequests(); structureManualToken.value = ''
  pickerOpen.value = false; reorganizationTarget.value = null; runsRequest?.abort(); runs.value = []; resetCatalog(); activeTab.value = 'status'
}, { flush: 'sync' })
watch(editFingerprint, fingerprint => {
  if (fingerprint !== editBaseline.value && editSaveFeedback.value.state !== 'saving') editSaveFeedback.value = { state: 'idle', message: '' }
})
watch(activeTab, tab => { if (tab === 'entries' && selectedID.value && !selected.value?.retirement) void loadCatalog(selectedID.value) })
watch(() => createDraft.value.storage_id, () => { resetSourceSelection(createDraft.value, createStorage.value); normalizeSTRM(createDraft.value, createStorage.value) })
watch(() => editDraft.value?.storage_id, () => { if (editDraft.value && editDraft.value.storage_id !== selected.value?.storage_id) resetSourceSelection(editDraft.value, editStorage.value); if (editDraft.value) normalizeSTRM(editDraft.value, editStorage.value) })
watch(structureOpen, open => { if (!open) { invalidateStructureRequests(); structureManualToken.value = ''; void nextTick(() => structureTrigger?.focus()) } }, { flush: 'sync' })
watch(structureSelectionPreview, () => { structurePreviewReady.value = false }, { flush: 'sync' })
onMounted(() => { void load(); document.addEventListener('visibilitychange', structureVisibilityChanged); window.addEventListener('keydown', structureKeydown) })
onBeforeUnmount(() => { window.clearTimeout(pollTimer); selectedStructureReviewRequest.cancel(); invalidateStructureRequests(); runsRequest?.abort(); resetCatalog(); document.removeEventListener('visibilitychange', structureVisibilityChanged); window.removeEventListener('keydown', structureKeydown) })

function replaceEditDraft(library: MediaLibraryDetail) {
  const draft = draftFromLibrary(library, storages.value.find(item => item.id === library.storage_id))
  editDraft.value = draft
  editBaseline.value = mediaLibraryDraftFingerprint(draft, storages.value.find(item => item.id === library.storage_id))
}

function clearEditDraft() {
  editDraft.value = null
  editBaseline.value = ''
}
</script>

<template>
  <section class="mx-auto max-w-7xl">
    <div class="flex flex-wrap items-end justify-between gap-4">
      <div><h1 class="m-0 text-3xl font-800">媒体库</h1><p class="page-description mt-2 max-w-3xl">从已注册 Storage 选择受控相对根，建立只读扫描索引，并配置下载完成后的分类、命名和入库策略。</p></div>
      <div class="flex flex-wrap gap-2"><button class="btn-secondary" :disabled="refreshing" @click="load()">刷新</button><button v-if="auth.can(Permissions.MediaLibrariesCreate)" class="btn-primary" :disabled="!storages.length || !profiles.length || !auth.can(Permissions.StoragesBrowse)" @click="beginCreate">创建媒体库</button></div>
    </div>
    <p v-if="error" role="alert" class="semantic-error mt-5 p-3 text-sm">{{ error }}</p><p v-if="notice" role="status" class="semantic-success mt-5 p-3 text-sm">{{ notice }}</p>
    <p v-if="auth.can(Permissions.MediaLibrariesCreate) && (!auth.can(Permissions.StoragesRead) || !auth.can(Permissions.StoragesBrowse) || !auth.can(Permissions.MediaClassificationProfilesRead))" class="semantic-warning mt-5 p-3 text-sm">创建媒体库还需要 storages.read、storages.browse 与 media_classification_profiles.read，以安全选择来源和分类 Profile。</p>

    <form v-if="createOpen" class="panel mt-6" @submit.prevent="createLibrary">
      <div class="flex items-start justify-between gap-4"><div><h2 class="m-0 text-xl">创建媒体库</h2><p class="text-subtle mb-0 mt-1 text-sm">启用后自动进入首次全量扫描；无需额外点击扫描。</p></div><button type="button" class="btn-secondary" @click="createOpen = false">取消</button></div>
      <div class="mt-5 grid gap-4 md:grid-cols-2 xl:grid-cols-3">
        <div><label class="label" for="library-create-name">名称</label><input id="library-create-name" v-model="createDraft.name" class="input" required maxlength="128" placeholder="本地媒体库" /></div>
        <div><label class="label" for="library-create-storage">来源 Storage</label><select id="library-create-storage" v-model.number="createDraft.storage_id" class="input" required><option v-for="storage in storages" :key="storage.id" :value="storage.id">{{ storage.name }}（{{ storage.type }}）</option></select></div>
        <div><label class="label" for="library-create-profile">分类 Profile</label><select id="library-create-profile" v-model.number="createDraft.profile_id" class="input" required><option v-for="profile in profiles" :key="profile.id" :value="profile.id">{{ profile.name }} · r{{ profile.revision }}</option></select></div>
        <div class="md:col-span-2 xl:col-span-3"><label class="label">来源相对根</label><div class="flex gap-2"><input class="input min-w-0 font-mono" :value="createDraft.source_path" readonly required placeholder="请从来源 Storage 内选择目录；Storage 根会保存为 /" /><button v-if="createStorage && auth.can(Permissions.StoragesBrowse)" type="button" class="btn-secondary shrink-0" @click="openPicker('create', 'source')">选择目录</button></div><p class="text-subtle mb-0 mt-2 text-xs">目录选择令牌绑定当前用户和来源 Storage；网盘来源还会绑定账号连接和 Storage 根，扫描从所选目录开始。</p></div>
        <label class="text-muted flex items-center gap-3 text-sm"><input v-model="createDraft.enabled" type="checkbox" />创建后启用并自动初始化</label><label class="text-muted flex items-center gap-3 text-sm"><input v-model="createDraft.recursive" type="checkbox" />递归扫描子目录</label>
        <label class="text-muted flex items-center gap-3 text-sm"><input v-model="createDraft.metadata_artifacts_enabled" type="checkbox" />生成 NFO / 图片元数据</label>
        <template v-if="supportsSTRM(createStorage)"><label class="text-muted flex items-center gap-3 text-sm"><input v-model="createDraft.strm_enabled" type="checkbox" @change="normalizeSTRM(createDraft, createStorage)" />启用 signed 302 / STRM</label><div v-if="createDraft.strm_enabled" class="md:col-span-2 xl:col-span-3"><label class="label">本地 STRM 输出目录</label><div class="flex gap-2"><input class="input" :value="createDraft.strm_local_path" readonly required /><button type="button" class="btn-secondary" @click="openPicker('create', 'strm')">选择目录</button></div><p class="text-subtle mb-0 mt-2 text-xs">视频生成 STRM；NFO、海报、字幕和图片按同一目录结构生成在这里，不上传到网盘。</p></div></template>
        <label v-if="supportsSidecarUpload(createStorage) && !createDraft.strm_enabled" class="text-muted flex items-center gap-3 text-sm"><input v-model="createDraft.upload_sidecars" type="checkbox" :disabled="!createDraft.metadata_artifacts_enabled" />将 NFO / JPG 上传到云端媒体旁</label>
      </div>
      <details class="semantic-inset mt-5 p-4"><summary class="cursor-pointer font-650">扫描、限速与匹配配置</summary><MediaLibrarySettingsFields v-model="createDraft" class="mt-4" :storage-type="createStorage?.type" /></details>
      <button class="btn-primary mt-5" :disabled="saving || !createStorage || !createDraft.relative_root_token || (createDraft.strm_enabled && !createDraft.strm_local_path)">创建媒体库</button>
    </form>

    <div v-if="loading" class="panel mt-7">正在加载媒体库…</div>
    <div v-else-if="libraries.length === 0" class="panel mt-7"><h2 class="m-0 text-lg">尚未创建媒体库</h2><p class="page-description mb-0 mt-2 text-sm">先注册可读 Storage 并准备分类 Profile，再选择来源相对根。扫描和监听始终只读；只有已确认目标的独立入库任务会按这里的策略写入。</p></div>
    <div v-else class="mt-7 grid gap-5 xl:grid-cols-[minmax(18rem,.68fr)_minmax(0,1.7fr)]">
      <aside class="panel p-2">
        <div
          v-for="(library, index) in libraries"
          :key="library.id"
          class="semantic-list-item mb-1 flex items-stretch gap-1 p-1"
          :class="{ 'semantic-list-item--selected': selectedID === library.id }"
          draggable="true"
          @dragstart="draggedLibraryID = library.id"
          @dragend="draggedLibraryID = null"
          @dragover.prevent
          @drop.prevent="dropLibrary(library.id)"
        >
          <button class="btn-quiet shrink-0 cursor-grab px-2" type="button" aria-label="拖动媒体库排序" title="拖动排序">⋮⋮</button>
          <button type="button" class="min-w-0 flex-1 p-2 text-left" @click="selectedID = library.id">
            <div class="flex items-center justify-between gap-3"><strong class="truncate">{{ library.name }}</strong><span :class="presentLibraryStatus(library.status, library.retirement).className">{{ presentLibraryStatus(library.status, library.retirement).label }}</span></div>
            <LibraryReadiness :library="library" />
            <div class="text-subtle mt-2 text-xs">第 {{ index + 1 }} 顺位 · {{ library.storage_name }} · {{ mediaLibrarySourceDisplayPath(library, storages.find(item => item.id === library.storage_id)) }}（相对根 {{ library.relative_root }}） · {{ library.retirement ? '索引移除中' : `${library.entry_count} 条目` }}</div>
            <div class="text-subtle mt-1 text-xs">{{ library.transfer_mode === 'move' ? '移动' : library.transfer_mode === 'copy' ? '复制' : '软链接' }} · {{ library.profile_name }}</div>
            <div v-if="library.reclassification_due" class="semantic-warning-text mt-2 text-xs">分类规则已更新，待重分类</div>
          </button>
          <div v-if="auth.can(Permissions.MediaLibrariesUpdate)" class="flex shrink-0 flex-col justify-center gap-1">
            <button class="btn-quiet px-2" type="button" :disabled="index === 0 || saving" aria-label="上移媒体库" @click="moveLibrary(library.id, -1)">↑</button>
            <button class="btn-quiet px-2" type="button" :disabled="index === libraries.length - 1 || saving" aria-label="下移媒体库" @click="moveLibrary(library.id, 1)">↓</button>
          </div>
        </div>
      </aside>
      <main v-if="selected?.retirement" class="panel min-w-0" aria-live="polite">
        <h2 class="m-0">{{ selected.name }} · {{ selected.retirement.error_code ? '索引移除需要处理' : '正在移除索引' }}</h2>
        <p>删除尚未完成：媒体库已停用，正在等待本库文件操作退出并分批移除配置、索引、产物清单、诊断及任务历史。来源媒体、实际 NFO/JPG/STRM 文件、账号播放历史和其他媒体库数据都会保留。</p>
        <p v-if="selected.retirement.error_code" class="semantic-warning p-3">任务已暂停，已处理的批次会保留。请在任务中心检查原因并重试；不会重新启用已开始清理的媒体库。</p>
        <RouterLink class="btn-secondary" :to="{ name: 'tasks', query: { job_id: selected.retirement.job_id } }">查看移除任务</RouterLink>
      </main>
      <main v-else-if="selected" class="min-w-0">
        <section class="panel">
          <LibraryReadiness :library="selected" />
          <div class="flex flex-wrap items-start justify-between gap-4"><div><div class="flex flex-wrap items-center gap-2"><h2 class="m-0">{{ selected.name }}</h2><span :class="presentLibraryStatus(selected.status).className">{{ presentLibraryStatus(selected.status).label }}</span></div><p class="text-subtle mb-0 mt-2 text-sm">{{ selected.storage_name }} · {{ selectedSourceDisplay }}（相对根 {{ selected.relative_root }}） · Profile {{ selected.profile_name }} r{{ selected.profile_revision }}</p></div><div class="flex flex-wrap gap-2"><button v-if="auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving || structureLoading" @click="viewStructureDiagnostics">查看目录诊断</button><button v-if="selected.status === 'initialization_failed' && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-primary" :disabled="saving" @click="retryNow">立即重试</button><button v-if="selected.enabled && selected.status !== 'initializing' && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving" @click="scanNow('incremental')">{{ selectedStorage?.type === 'quark' ? '立即同步' : '立即增量' }}</button><button v-if="selected.enabled && selected.status !== 'initializing' && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving" @click="scanNow('full')">完整核对</button><button v-if="auth.can(Permissions.MediaLibrariesDelete)" type="button" class="btn-danger" :disabled="saving" @click="removeLibrary">删除配置</button></div></div>
          <p v-if="selected.status === 'initialization_failed'" class="semantic-error mt-4 p-3 text-sm">初始化失败：{{ selected.status_error_code || 'media_library_scan_failed' }}。失败库不会启动监听；下次自动重试：{{ dateTime(selected.next_retry_at) }}。</p>
          <div v-if="selected.readiness_status === 'busy'" class="semantic-warning mt-4 flex flex-wrap items-center justify-between gap-3 p-3 text-sm"><span>媒体库正在处理文件，或系统正在自动核验文件结果，无需手动确认。目录诊断可同时读取已发布的目录，文件整理需等待当前操作结束。</span><RouterLink class="btn-secondary" :to="{ name: 'tasks' }">在任务中心查看</RouterLink></div>
          <p v-if="selected.reclassification_due" class="semantic-warning mt-4 p-3 text-sm">所选 Profile 已更新。下一次扫描会重新应用分类，但不会移动、重命名或写回来源文件。<RouterLink class="semantic-link ml-1" to="/system/media-rules">打开规则管理</RouterLink></p>
          <div v-if="selected.structure_status === 'queued' || selected.structure_status === 'running'" class="semantic-inset mt-4 flex flex-wrap items-center justify-between gap-3 p-3 text-sm"><span>目录结构诊断正在后台{{ selected.structure_status === 'queued' ? '排队' : '计算' }}；媒体目录已经可用，诊断不会移动任何文件。</span><button class="btn-secondary" type="button" @click="viewStructureDiagnostics">查看诊断进度</button></div>
          <div v-else-if="selected.structure_status === 'issues' || selected.structure_status === 'healthy'" class="mt-4 flex flex-wrap items-center justify-between gap-3 p-3 text-sm" :class="selectedStructureReview && selectedStructureReview.pending_total > 0 ? 'semantic-warning' : 'semantic-inset'" aria-label="本次诊断处理摘要"><span v-if="selectedStructureReview">{{ selectedStructureReview.pending_total > 0 ? `本次还有 ${selectedStructureReview.pending_total} 项待处理。` : '本次没有待处理项目。' }} 本次已处理 {{ selectedStructureReview.handled_total }} 项，可查看或撤销选择；诊断与跳过不会移动文件。</span><span v-else>{{ selectedStructureReviewError ? `处理统计读取失败：${selectedStructureReviewError}` : '正在读取本次处理统计，尚不能判断是否有待处理项目。' }}</span><button v-if="selectedStructureReviewError" class="btn-secondary" type="button" :disabled="selectedStructureReviewLoading" @click="loadSelectedStructureReview(selected.id)">重试读取统计</button><button class="btn-secondary" type="button" @click="viewStructureDiagnostics">查看诊断与处理入口</button></div>
          <div v-else-if="selected.structure_status === 'repairing'" class="semantic-inset mt-4 p-3 text-sm">正在按当前 Profile 修复电影 / 电视剧目录，完成后会自动重新扫描并更新页面。</div>
          <div v-else-if="selected.structure_status === 'failed'" class="semantic-error mt-4 flex flex-wrap items-center justify-between gap-3 p-3 text-sm"><span>目录结构诊断发生系统错误，但没有移动任何文件。可重新诊断。</span><button class="btn-secondary" type="button" @click="showStructureDiagnostics(true)">重新诊断</button></div>
        </section>

        <section v-if="selectedStorage?.type === 'pan115'" class="semantic-inset mt-4 p-4">
          <div class="flex flex-wrap items-start justify-between gap-3">
            <div><div class="flex flex-wrap items-center gap-2"><strong>自动监听默认入库库</strong><span v-if="selected.auto_listen_default" class="status-chip status-chip--ready">当前默认</span></div><p class="text-subtle mb-0 mt-1 text-xs">同一 115 账号只能有一个。它只接收 115 App 手工放入下载目录的内容；离线下载、转存、站点下载和追更仍使用各自任务的目标。</p></div>
            <div v-if="auth.can(Permissions.MediaLibrariesUpdate)" class="flex gap-2"><button v-if="!selected.auto_listen_default" type="button" class="btn-secondary" :disabled="saving || !selected.enabled" @click="setAutoListenDefault">设为默认</button><button v-else type="button" class="btn-danger" :disabled="saving" @click="clearAutoListenDefault">取消默认</button></div>
          </div>
        </section>

        <div class="flex flex-wrap items-center justify-between gap-3"><div class="management-tabs mt-4" role="tablist" aria-label="媒体库详情"><button v-for="tab in ([['status','状态'],['runs','扫描记录'],['entries','媒体清单'],['settings','配置']] as const)" :id="`library-tab-${tab[0]}`" :key="tab[0]" type="button" class="management-tab" :class="activeTab === tab[0] ? 'management-tab--active' : ''" role="tab" :aria-selected="activeTab === tab[0]" :aria-controls="`library-panel-${tab[0]}`" @click="activeTab = tab[0]">{{ tab[1] }}</button></div><ClearHistoryButton v-if="activeTab === 'runs' && auth.can(Permissions.MediaLibrariesScan)" class="mt-4" scope="library_scans" :resource-id="String(selected.id)" label="清除扫描记录" @cleared="loadRuns(selected.id)" /></div>

        <section v-if="activeTab === 'status'" id="library-panel-status" class="panel mt-4" role="tabpanel" aria-labelledby="library-tab-status"><div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4"><div class="semantic-inset p-3"><span class="text-subtle text-xs">媒体条目</span><strong class="mt-1 block">{{ selected.entry_count }}</strong></div><div class="semantic-inset p-3"><span class="text-subtle text-xs">基线 / dirty generation</span><strong class="mt-1 block">{{ selected.baseline_generation }} / {{ selected.dirty_generation }}</strong></div><div class="semantic-inset p-3"><span class="text-subtle text-xs">最近成功扫描</span><strong class="mt-1 block text-sm">{{ dateTime(selected.last_successful_scan_at) }}</strong></div><div class="semantic-inset p-3"><span class="text-subtle text-xs">监听方式</span><strong class="mt-1 block">{{ selected.enabled ? selectedStorage?.type === 'quark' ? '目录变化巡检' : 'Storage driver 自动选择' : '未运行' }}</strong></div></div><ProviderSynchronizationStatus v-if="selectedStorage?.type === 'quark'" :synchronization="selected.synchronization" :enabled="selected.enabled" /><QuarkIntakeSettings v-if="selectedStorage?.type === 'quark'" :library-id="selected.id" /><p v-else class="text-subtle mb-0 mt-4 text-sm">首次全量建立基线后，Server 才挂接监听并立即执行交接增量对账。每个媒体库独立运行，不占用下载、传输或持久任务队列。</p></section>
        <section v-else-if="activeTab === 'runs'" id="library-panel-runs" class="panel mt-4 overflow-x-auto" role="tabpanel" aria-labelledby="library-tab-runs"><table class="semantic-table min-w-260 w-full text-left text-sm"><thead><tr><th>开始时间</th><th>类型</th><th>状态 / 当前步骤</th><th>枚举 / 处理 / 落库 / 去重</th><th>识别进度</th><th>新增 / 更新 / 删除</th><th>Generation</th><th>错误 / 日志</th></tr></thead><tbody><tr v-for="runItem in runs" :key="runItem.id"><td>{{ dateTime(runItem.started_at) }}</td><td>{{ scanKind(runItem.kind) }}</td><td><span :class="scanStatus(runItem).className">{{ scanStatus(runItem).label }}</span><small class="text-subtle mt-1 block">{{ scanPhase(runItem.phase) }}</small></td><td>{{ runItem.enumerated }} / {{ runItem.processed }} / {{ runItem.persisted }} / {{ runItem.deduplicated }}</td><td>{{ runItem.recognition_completed }} / {{ runItem.recognition_total }}<small class="text-subtle mt-1 block">成功 {{ runItem.matched }} · 未识别 {{ runItem.unrecognized }} · 缓存 {{ runItem.cache_hits }}<span v-if="runItem.recognition_failed" class="semantic-danger-text"> · 失败 {{ runItem.recognition_failed }}</span></small></td><td>{{ runItem.added }} / {{ runItem.updated }} / {{ runItem.removed }}</td><td>{{ runItem.generation }}</td><td><span class="semantic-danger-text">{{ scanError(runItem) }}</span><RouterLink class="semantic-link mt-1 block text-xs" :to="{ name: 'runtime-logs', query: { library_id: String(runItem.library_id), scan_run_id: String(runItem.id) } }">查看本次详细日志</RouterLink></td></tr><tr v-if="runs.length === 0"><td colspan="8" class="text-subtle py-8 text-center">尚无扫描记录</td></tr></tbody></table></section>
        <section v-else-if="activeTab === 'entries'" id="library-panel-entries" class="panel mt-4" role="tabpanel" aria-labelledby="library-tab-entries">
          <div class="management-tabs mb-4" role="tablist" aria-label="媒体识别状态">
            <button v-for="filter in ([['','全部'],['matched','已识别'],['unrecognized','未识别'],['review','核对识别'],['manual','人工匹配']] as const)" :key="filter[0]" type="button" class="management-tab" :class="catalogMatch === filter[0] ? 'management-tab--active' : ''" @click="catalogMatch = filter[0]; applyCatalogFilters()">{{ filter[1] }}</button>
          </div>
          <form class="flex flex-wrap items-end gap-3" @submit.prevent="applyCatalogFilters">
            <div class="min-w-52 flex-1"><label class="label" for="media-catalog-search">搜索标题</label><input id="media-catalog-search" v-model="catalogSearch" class="input" maxlength="200" placeholder="输入电影或剧集标题" /></div>
            <div><label class="label" for="media-catalog-type">类型</label><select id="media-catalog-type" v-model="catalogType" class="input" @change="applyCatalogFilters"><option value="">全部</option><option value="movie">电影</option><option value="series">剧集</option></select></div>
            <div><label class="label" for="media-catalog-page-size">每页</label><select id="media-catalog-page-size" v-model.number="catalogPageSize" class="input" @change="applyCatalogFilters"><option v-for="size in mediaCatalogPageSizes" :key="size" :value="size">{{ size }}</option></select></div>
            <button type="submit" class="btn-secondary" :disabled="catalogLoading">搜索</button>
          </form>
          <p v-if="catalogError" role="alert" class="semantic-error mt-4 p-3 text-sm">{{ catalogError }}</p>
          <div v-if="catalogMatch !== 'unrecognized' && catalogMatch !== 'review' && catalogMatch !== 'manual'" class="mt-4 overflow-x-auto">
            <table class="semantic-table min-w-180 w-full text-left text-sm">
              <thead><tr><th class="w-12"></th><th>作品</th><th>类型</th><th>季 / 集 / 文件</th><th>分类 / 匹配</th><th>大小</th><th>修改时间</th></tr></thead>
              <tbody>
                <template v-for="work in catalog" :key="work.id">
                  <tr>
                    <td><button type="button" class="btn-quiet px-2" :aria-label="expandedWorkIDs.includes(work.id) ? `收起${work.title}` : `展开${work.title}`" @click="toggleCatalog(work)">{{ expandedWorkIDs.includes(work.id) ? '−' : '+' }}</button></td>
                    <td><strong>{{ work.title }}</strong></td><td>{{ work.kind === 'movie' ? '电影' : '剧集' }}</td>
                    <td>{{ work.kind === 'series' ? `${work.season_count} 季 / ${work.episode_count} 集 / ${work.file_count} 文件` : `${work.file_count} 文件` }}</td>
                    <td>{{ work.category_name || '未分类' }} · {{ work.match_status }}</td><td>{{ bytes(work.size) }}</td><td>{{ dateTime(work.modified_at) }}</td>
                  </tr>
                  <tr v-if="expandedWorkIDs.includes(work.id)"><td colspan="7" class="p-0">
                    <div class="semantic-inset m-2 p-3">
                      <p v-if="detailLoadingIDs.includes(work.id)" class="text-subtle m-0 text-sm">正在读取季度与分集…</p>
                      <div class="mb-4 flex flex-wrap items-center gap-2"><button v-if="work.match_status === 'matched' && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving" @click="repairStructure(work.id)">检查并修复此作品目录</button><template v-if="catalogDetails[work.id]?.reorganizable_transfers.length"><span class="text-subtle text-xs">OhMyCine 托管入库记录：</span><button v-for="transfer in catalogDetails[work.id].reorganizable_transfers" :key="transfer.transfer_task_id" type="button" class="btn-secondary" @click="openCatalogReorganization(work, transfer)">修正并整理 {{ transfer.file_count }} 个文件</button></template></div>
                      <div v-for="season in catalogDetails[work.id]?.seasons ?? []" :key="season.number" class="mb-3 last:mb-0">
                        <strong class="text-sm">{{ seasonLabel(season.number) }}</strong>
                        <div class="mt-2 grid gap-1">
                          <div v-for="episode in season.episodes" :key="episode.id" class="grid gap-2 rounded-1 px-2 py-1.5 text-xs md:grid-cols-[7rem_minmax(0,1fr)_auto]">
                            <span>{{ episodeLabel(episode) || '未识别集号' }}</span><span class="truncate font-mono" :title="episode.relative_path">{{ episode.relative_path }}</span><span>{{ bytes(episode.size) }}</span>
                          </div>
                        </div>
                      </div>
                      <div v-if="catalogDetails[work.id]?.files.length" class="grid gap-1"><div v-for="file in catalogDetails[work.id].files" :key="file.id" class="grid gap-2 rounded-1 px-2 py-1.5 text-xs md:grid-cols-[minmax(0,1fr)_auto]"><span class="truncate font-mono" :title="file.relative_path">{{ file.relative_path }}</span><span>{{ bytes(file.size) }}</span></div></div>
                    </div>
                  </td></tr>
                </template>
                <tr v-if="catalogLoading && catalog.length === 0"><td colspan="7" class="text-subtle py-8 text-center">正在加载作品目录…</td></tr>
                <tr v-else-if="catalog.length === 0"><td colspan="7" class="text-subtle py-8 text-center">当前筛选下没有作品</td></tr>
              </tbody>
            </table>
          </div>
          <div v-else class="mt-4 overflow-x-auto">
            <table class="semantic-table min-w-220 w-full text-left text-sm">
              <thead><tr><th>识别标题 / 来源</th><th>所在目录</th><th>类型</th><th>原因</th><th>文件</th><th>更新时间</th><th>操作</th></tr></thead>
              <tbody>
                <template v-for="item in recognitions" :key="item.token">
                  <tr><td><strong>{{ item.title || '标题未解析' }}</strong><small class="text-subtle mt-1 block font-mono">{{ item.source_summary }}</small></td><td><span class="font-mono">{{ item.source_directory }}</span></td><td>{{ item.media_type === 'tv' ? '剧集' : item.media_type === 'movie' ? '电影' : '未知' }}</td><td :class="item.status === 'unrecognized' ? 'semantic-warning-text' : ''">{{ item.status === 'matched' ? `TMDB ${item.tmdb_id}` : recognitionErrorLabel(item.error_code || 'tmdb_no_match') }}</td><td>{{ item.file_count }}</td><td>{{ dateTime(item.updated_at) }}</td><td><div class="flex flex-wrap gap-2"><button v-if="item.status === 'unrecognized' && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving" @click="retryRecognition(item)">重试自动识别</button><button v-if="item.status === 'matched' && (item.tmdb_id ?? 0) > 0 && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-secondary" :disabled="saving" title="按当前 TMDB 身份补齐缺失资料，不重新识别或扫描媒体库" @click="retryRecognition(item)">补全资料</button><button v-if="!item.manual_override && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-primary" :disabled="saving" @click="openManualRecognition(item)">{{ item.status === 'matched' ? '修正识别' : '手动整理' }}</button><button v-if="item.manual_override && auth.can(Permissions.MediaLibrariesScan)" type="button" class="btn-danger" :disabled="saving" @click="clearRecognitionOverride(item)">清除人工匹配</button></div></td></tr>
                  <tr v-if="candidateToken === item.token"><td colspan="7"><form class="semantic-inset grid gap-3 p-4" @submit.prevent="findCandidates(item)"><div><strong>手动整理作品身份</strong><p class="text-subtle mb-0 mt-1 text-xs">先修改搜索条件并选择经 Server 复验的 TMDB 作品；保存后只生成目录移动预览，不会直接移动文件。</p></div><div class="grid gap-3 md:grid-cols-[minmax(14rem,1fr)_10rem_9rem_auto_auto]"><div><label class="label" :for="`manual-title-${item.token}`">搜索标题</label><input :id="`manual-title-${item.token}`" v-model="manualRecognitionForm.title" class="input" required maxlength="256" autocomplete="off" /></div><div><label class="label" :for="`manual-type-${item.token}`">作品类型</label><select :id="`manual-type-${item.token}`" v-model="manualRecognitionForm.mediaType" class="input"><option value="movie">电影</option><option value="tv">剧集</option></select></div><div><label class="label" :for="`manual-year-${item.token}`">年份（可选）</label><input :id="`manual-year-${item.token}`" v-model="manualRecognitionForm.year" class="input" inputmode="numeric" maxlength="4" placeholder="例如 2024" /></div><button type="submit" class="btn-primary self-end" :disabled="candidateLoading || saving || !manualRecognitionForm.title.trim()">{{ candidateLoading ? '搜索中…' : '搜索 TMDB' }}</button><button type="button" class="btn-secondary self-end" :disabled="candidateLoading || saving" @click="closeManualRecognition">取消</button></div><p v-if="manualRecognitionError" role="alert" class="semantic-error m-0 p-3 text-sm">{{ manualRecognitionError }}</p><p v-else-if="candidateLoading" class="text-subtle m-0">正在搜索有限 TMDB 候选…</p><p v-else-if="candidateSearched && candidates.length === 0" class="text-subtle m-0">没有找到候选，请调整标题、类型或年份后重试。</p><div v-else-if="candidates.length" class="grid gap-2"><button v-for="candidate in candidates" :key="`${candidate.media_type}-${candidate.id}`" type="button" class="semantic-list-item flex items-center justify-between gap-3 p-3 text-left" :disabled="saving" @click="chooseCandidate(item, candidate)"><span><strong>{{ candidate.title }}</strong><small class="text-subtle ml-2">{{ candidate.media_type === 'tv' ? '剧集' : '电影' }} · {{ candidate.release_year || '年份未知' }} · TMDB {{ candidate.id }}</small></span><span>{{ Math.round(candidate.confidence * 100) }}%</span></button></div></form></td></tr>
                </template>
                <tr v-if="recognitionLoading && recognitions.length === 0"><td colspan="7" class="text-subtle py-8 text-center">正在加载识别项目…</td></tr><tr v-else-if="recognitions.length === 0"><td colspan="7" class="text-subtle py-8 text-center">当前筛选下没有项目</td></tr>
              </tbody>
            </table>
          </div>
          <footer class="semantic-divider mt-4 flex flex-wrap items-center justify-between gap-3 border-t pt-4 text-sm">
            <span class="text-subtle">显示 {{ catalogRange.start }}–{{ catalogRange.end }}，共 {{ catalogTotal }} 个作品</span>
            <div class="flex items-center gap-2"><button type="button" class="btn-secondary" :disabled="catalogLoading || catalogPage <= 1" @click="changeCatalogPage(catalogPage - 1)">上一页</button><span>第 {{ catalogPage }} / {{ catalogPages }} 页</span><button type="button" class="btn-secondary" :disabled="catalogLoading || catalogPage >= catalogPages" @click="changeCatalogPage(catalogPage + 1)">下一页</button></div>
          </footer>
        </section>
        <form v-else-if="editDraft" id="library-panel-settings" class="panel mt-4" role="tabpanel" aria-labelledby="library-tab-settings" @submit.prevent="saveLibrary"><div class="grid gap-4 md:grid-cols-2 xl:grid-cols-3"><div><label class="label">名称</label><input v-model="editDraft.name" class="input" required maxlength="128" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" /></div><div><label class="label">来源 Storage</label><select v-model.number="editDraft.storage_id" class="input" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)"><option v-for="storage in storages" :key="storage.id" :value="storage.id">{{ storage.name }}</option></select></div><div><label class="label">分类 Profile</label><select v-model.number="editDraft.profile_id" class="input" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)"><option v-for="profile in profiles" :key="profile.id" :value="profile.id">{{ profile.name }} · r{{ profile.revision }}</option></select></div><div class="md:col-span-2 xl:col-span-3"><label class="label">来源目录</label><div class="flex gap-2"><input class="input font-mono" :value="editDraft.source_path" readonly /><button v-if="editStorage && auth.can(Permissions.MediaLibrariesUpdate) && auth.can(Permissions.StoragesBrowse)" type="button" class="btn-secondary" @click="openPicker('edit', 'source')">重新选择</button></div><p v-if="editDraft.source_path" class="text-subtle mb-0 mt-2 text-xs">实际可读位置如上；数据库保存 Storage 相对根 {{ editDraft.relative_root || '/' }}，其中 / 表示该 Storage 根目录。</p><p v-else class="semantic-warning-text mb-0 mt-2 text-xs">更换 Storage 后必须通过目录选择器重新选择其范围内的来源根。</p></div><label class="text-muted flex items-center gap-3 text-sm"><input v-model="editDraft.enabled" type="checkbox" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" />启用媒体库</label><label class="text-muted flex items-center gap-3 text-sm"><input v-model="editDraft.recursive" type="checkbox" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" />递归扫描</label><label class="text-muted flex items-center gap-3 text-sm"><input v-model="editDraft.metadata_artifacts_enabled" type="checkbox" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" />生成 NFO / 图片元数据</label><template v-if="supportsSTRM(editStorage)"><label class="text-muted flex items-center gap-3 text-sm"><input v-model="editDraft.strm_enabled" type="checkbox" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" @change="normalizeSTRM(editDraft!, editStorage)" />启用 signed 302 / STRM</label><div v-if="editDraft.strm_enabled" class="md:col-span-2 xl:col-span-3"><label class="label">本地 STRM 输出目录</label><div class="flex gap-2"><input class="input" :value="editDraft.strm_local_path" readonly required /><button type="button" class="btn-secondary" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" @click="openPicker('edit', 'strm')">重新选择</button></div></div></template><label v-if="supportsSidecarUpload(editStorage) && !editDraft.strm_enabled" class="text-muted flex items-center gap-3 text-sm"><input v-model="editDraft.upload_sidecars" type="checkbox" :disabled="!auth.can(Permissions.MediaLibrariesUpdate) || !editDraft.metadata_artifacts_enabled" />将 NFO / JPG 上传到云端媒体旁</label></div><MediaLibrarySettingsFields v-model="editDraft" class="mt-5" :disabled="!auth.can(Permissions.MediaLibrariesUpdate)" :storage-type="editStorage?.type" /><div class="mt-5 flex flex-wrap items-center gap-2"><button v-if="auth.can(Permissions.MediaLibrariesUpdate)" class="btn-primary" :disabled="saving || !editDirty || !editFormValid">{{ saving ? '正在保存…' : '保存配置' }}</button><RouterLink class="btn-secondary" to="/system/media-rules">管理分类规则</RouterLink><p v-if="editSaveFeedback.message" class="mb-0 basis-full text-sm" :class="editSaveFeedback.state === 'error' ? 'text-[var(--danger)]' : editSaveFeedback.state === 'success' ? 'semantic-success-text' : 'text-muted'" aria-live="polite">{{ editSaveFeedback.message }}</p></div></form>
        <ProviderEventReviews v-if="activeTab === 'status' && !selected.retirement" :library-id="selected.id" />
      </main>
    </div>

    <DirectoryPickerDialog :open="pickerOpen" :storage-id="pickerTarget === 'source' ? activeDraft?.storage_id : null" :restrict-to-storage="pickerTarget === 'source'" @close="pickerOpen = false" @select="directorySelected" />
    <MediaReorganizationDialog v-if="reorganizationTarget" :open="true" :transfer-task-id="reorganizationTarget.transfer.transfer_task_id" :download-task-id="reorganizationTarget.transfer.download_task_id" :display-name="reorganizationTarget.work.title" :current-title="reorganizationTarget.work.title" :current-media-type="reorganizationTarget.work.kind === 'movie' ? 'movie' : 'tv'" @close="reorganizationTarget = null" @queued="catalogReorganizationQueued" />
    <div v-if="structureOpen" class="fixed inset-0 z-80 grid place-items-center bg-black/65 p-4" @click.self="!saving && (structureOpen = false)">
      <section ref="structureDialog" class="panel max-h-[90vh] w-full max-w-6xl overflow-y-auto" role="dialog" aria-modal="true" aria-labelledby="structure-dialog-title">
        <header class="flex items-start justify-between gap-4"><div><h2 id="structure-dialog-title" class="m-0 text-xl">目录诊断与整理</h2><p class="page-description mt-1 text-sm">诊断全程只读，不会移动文件。这里只显示需要决定或可以整理的问题；正常文件和缺集提示不会混进列表。任何移动或回收都要预览后再次确认。</p></div><button class="btn-secondary" type="button" :disabled="saving" @click="structureOpen = false">关闭</button></header>
        <StructureRecognitionEditor v-if="structureManualToken && selectedID" :library-id="selectedID" :recognition-token="structureManualToken" :allow-restore="structureReviewState === 'handled'" @close="returnFromStructureRecognition()" @saved="returnFromStructureRecognition($event)" @restored="returnFromStructureRecognition($event, true)" />
        <div :hidden="Boolean(structureManualToken)">
          <p v-if="structureStatusError" class="semantic-warning mt-3 p-3 text-sm" role="status">{{ structureStatusError }} <button type="button" class="btn-secondary" @click="selectedID && pollStructureDiagnostics(selectedID)">只刷新状态</button></p>
          <p v-if="structureManualNotice" class="semantic-success mt-3 p-3 text-sm" role="status">{{ structureManualNotice }}</p>
          <section v-if="structureManualSaved" class="semantic-inset mt-3 p-3 text-sm" aria-label="刚保存的识别结果"><strong>刚保存的识别：{{ structureManualSaved.title }}</strong><span class="ml-2">{{ structureManualSaved.media_type === 'tv' ? '剧集' : '电影' }}<template v-if="structureManualSaved.release_year"> · {{ structureManualSaved.release_year }}</template><template v-if="structureManualSaved.tmdb_id"> · TMDB {{ structureManualSaved.tmdb_id }}</template></span><p class="mb-0 mt-1 text-xs">这是 Server 复验后保存的作品身份，文件尚未整理。该项可能已经转入目录命名或其他问题类型，因此不再出现在“未识别”筛选中。</p><button v-if="structureIssueFilter !== 'all'" class="btn-secondary mt-2" type="button" @click="setStructureIssueFilter('all')">查看全部问题</button></section>
          <p v-if="structureDraftNeedsValidation" class="semantic-warning mt-3 p-3 text-sm" role="status">{{ structureDraftValidationError || '正在核对保存识别后哪些已选问题仍然有效；完成前不能生成执行预览。' }} <button class="btn-secondary" type="button" :disabled="structureDraftValidationLoading" @click="validateStructureDraft">{{ structureDraftValidationLoading ? '正在核对…' : '重新核对草稿' }}</button></p>
          <div v-if="structureLoading && !structureDiagnostics" class="py-12 text-center text-muted">正在读取后台目录结构诊断…</div>
          <template v-else-if="structureDiagnostics">
            <section v-if="structureLatestRepair && (structureLatestRepair.phase === 'partial_failed' || structureLatestRepair.failed_items || structureLatestRepair.blocked_items)" class="semantic-warning mt-4 p-3 text-sm" aria-label="目录整理失败项">
              <div class="flex flex-wrap items-center justify-between gap-3"><div><strong>上次整理已完成 {{ structureLatestRepair.succeeded_items }} 项</strong><p class="mb-0 mt-1 text-xs">失败 {{ structureLatestRepair.failed_items }} 项 · 依赖阻断 {{ structureLatestRepair.blocked_items }} 项。成功项已保存，重试不会重复执行。</p></div><button v-if="['partial_failed', 'failed'].includes(structureLatestRepair.phase) && structureLatestRepair.job_id" class="btn-primary" type="button" :disabled="structureRepairRetrying" @click="retryStructureRepair">{{ structureRepairRetrying ? '正在提交重试…' : '只重试失败项' }}</button></div>
              <p v-if="structureRepairFailuresError" class="semantic-error mb-0 mt-3 p-2 text-xs" role="alert">{{ structureRepairFailuresError }} <button class="btn-secondary" type="button" :disabled="structureRepairFailuresLoading" @click="loadStructureRepairFailurePage(structureRepairFailurePage)">重试加载</button></p>
              <div v-if="structureRepairFailures.length" class="mt-3 max-h-40 overflow-auto"><div v-for="item in structureRepairFailures" :key="item.ordinal" class="semantic-inset mb-2 p-2"><strong>{{ item.status === 'blocked' ? '等待依赖项' : item.error_message }}</strong><div class="mt-1 break-all font-mono text-xs">{{ item.source_path }}<template v-if="item.target_path"> → {{ item.target_path }}</template></div><small class="text-subtle">{{ item.error_code }} · 已尝试 {{ item.attempt_count }} 次</small></div></div>
              <div v-if="structureRepairFailureTotal > 100" class="mt-2 flex items-center justify-end gap-2 text-xs"><button class="btn-secondary" type="button" :disabled="structureRepairFailuresLoading || structureRepairFailurePage <= 1" @click="loadStructureRepairFailurePage(structureRepairFailurePage - 1)">上一页失败项</button><span>第 {{ structureRepairFailurePage }} / {{ Math.ceil(structureRepairFailureTotal / 100) }} 页</span><button class="btn-secondary" type="button" :disabled="structureRepairFailuresLoading || structureRepairFailurePage * 100 >= structureRepairFailureTotal" @click="loadStructureRepairFailurePage(structureRepairFailurePage + 1)">下一页失败项</button></div>
            </section>
            <div class="semantic-inset mt-4 flex flex-wrap items-center justify-between gap-3 p-3 text-sm"><div><strong>{{ structureRecognitionInProgress ? '目录结构初步检查完成 · 等待识别结果' : (['issues', 'healthy'].includes(structureDiagnostics.status) ? structureReviewLabel : structureStatusLabel(structureDiagnostics.status)) }}</strong><span v-if="structureDiagnostics.status === 'queued' || structureDiagnostics.status === 'running'" class="text-subtle ml-2">{{ structureDiagnostics.processed_items }} / {{ structureDiagnostics.total_items }} 已检查</span><span v-if="structureDiagnostics.scan_run_id" class="text-subtle ml-2">扫描 #{{ structureDiagnostics.scan_run_id }} · Generation {{ structureDiagnostics.generation }}</span></div><button v-if="['healthy', 'issues', 'failed'].includes(structureDiagnostics.status)" type="button" class="btn-secondary" :disabled="saving || structureLoading" @click="showStructureDiagnostics(true)">重新检查</button></div>

            <p v-if="structureDiagnostics.status === 'pending'" class="semantic-inset mt-3 p-3 text-sm">首次完整扫描和识别完成后，系统会自动诊断目录结构。</p>
            <p v-else-if="structureRecognitionInProgress" class="semantic-inset mt-3 p-3 text-sm">后台元数据识别尚未完成；等待中的媒体不会计入“需要处理”，识别完成后会执行本次来源版本的收敛检查。</p>

            <div class="mt-4 grid gap-3 sm:grid-cols-3">
              <div class="semantic-inset p-3"><span class="text-subtle text-xs">待整理</span><strong class="mt-1 block">{{ structureReview?.pending_repairable_count ?? '—' }}</strong><small class="text-subtle">当前尚未处理的确定项</small></div>
              <div class="semantic-inset p-3"><span class="text-subtle text-xs">需要决定</span><strong class="mt-1 block">{{ structureAttentionCount ?? '—' }}</strong><small class="text-subtle">尚未处理的识别、规则或冲突</small></div>
              <div class="semantic-inset p-3"><span class="text-subtle text-xs">已检查</span><strong class="mt-1 block">{{ structureDiagnostics.processed_items }} / {{ structureDiagnostics.total_items }}</strong><small class="text-subtle">诊断没有移动文件</small></div>
            </div>

            <p class="text-subtle mt-3 text-sm" aria-live="polite">{{ structureReviewLabel }}。本次检测原始发现 {{ structureDiagnostics.issue_count }} 项；已处理不等于文件已经整理。</p>
            <div v-if="structureReview" class="mt-4 flex flex-wrap items-center gap-2" aria-label="当前处理分类">
              <button type="button" class="btn-secondary" @click="setStructureIssueFilter('all')">全部问题</button>
              <button v-for="category in structureCategoryButtons" :key="category.code" type="button" class="btn-secondary" @click="setStructureIssueFilter(category.code)">{{ category.label }} {{ category.count }}</button>
            </div>

            <div v-if="structureDiagnostics.status === 'issues' && auth.can(Permissions.MediaLibrariesScan)" class="semantic-success mt-4 p-3 text-sm">
              <div class="flex flex-wrap items-center justify-between gap-3"><div><strong>处理草稿不会立即改文件</strong><p class="mb-0 mt-1 text-xs">跨页选择会一直保留；仅对本次检测有效，重新检测后不会继承。</p></div><div class="flex flex-wrap gap-2"><button class="btn-secondary" type="button" @click="setStructureBulkConflictAction('keep_recommended')">真实文件冲突按推荐保留</button><button class="btn-secondary" type="button" @click="setStructureBulkConflictAction('skip')">全部冲突跳过</button></div></div>
              <p v-if="structureBulkConflictAction" class="mb-0 mt-2 text-xs">跨页批量草稿：{{ structureBulkConflictAction === 'keep_recommended' ? '仅视频及伴随文件目标冲突按唯一推荐来源保留；识别冲突与目录事实重复不参与，无法唯一推荐的自动跳过' : '全部冲突跳过' }}。批量操作会覆盖范围内尚未提交的单项草稿。</p>
              <p class="mb-0 mt-2 text-xs">目录和文件名不符合规则的确定项（包括视频、图片、字幕等伴随文件）会自动纳入，不需要逐项选择；只有冲突、识别失败等不确定项才等待你的决定。</p>
              <div class="mt-3 flex flex-wrap items-center gap-2"><button class="btn-primary" type="button" :disabled="structureSelectionLoading || saving || structureDraftNeedsValidation || !structureReview || Boolean(structureIssuesError) || Boolean(structureReviewSavingToken)" @click="previewStructureSelections(false)">{{ structureSelectionLoading ? '正在生成预览…' : '预览' }}</button><button v-if="structureIssueFilter !== 'all'" class="btn-secondary" type="button" :disabled="structureSelectionLoading || saving || structureDraftNeedsValidation || !structureReview || Boolean(structureIssuesError) || Boolean(structureReviewSavingToken)" @click="previewStructureSelections(true)">仅预览当前类型</button><button v-if="structureIssueFilter !== 'all' && structureReviewState === 'pending' && auth.can(Permissions.MediaLibrariesScan)" class="btn-secondary" type="button" :disabled="Boolean(structureReviewSavingToken) || structureIssueTotal === 0" @click="skipCurrentStructureCategory">本类全部跳过</button><button v-if="structureSelectionPreview" class="btn-primary" type="button" :disabled="saving || !structurePreviewReady" @click="repairStructureSelections">开始整理</button></div>
              <p v-if="structureSelectionLoading" class="mb-0 mt-2 text-xs" role="status">正在核对当前诊断并生成冻结预览；切换窗口不会中断，完成前不会移动文件。</p>
              <p v-if="structureSelectionError" role="alert" class="semantic-error mb-0 mt-3 p-3 text-sm">{{ structureSelectionError }}</p>
              <p v-if="structureSelectionPreview" class="mb-0 mt-3 text-xs">预览已冻结：{{ structureSelectionPreview.issue_count }} 项，{{ structureSelectionPreview.move_count }} 个整理动作，{{ structureSelectionPreview.recycle_count }} 个文件进入回收站，{{ structureSelectionPreview.skipped_count }} 项跳过。若目录或来源版本变化，Server 会拒绝执行。</p>
            </div>
            <StructurePreviewItems v-if="structureSelectionPreview && selectedID" :key="structureSelectionPreview.confirmation_token" :library-id="selectedID" :preview="structureSelectionPreview" @ready="structurePreviewReady = $event" />
            <p v-if="structureAttentionCount" class="semantic-warning mt-4 p-3 text-sm">冲突项不会自动执行。选择“保留推荐/指定来源”时，落选文件只会进入可恢复回收站或受管回收目录：115 使用网盘回收站并沿用该连接的定时清空配置，本地文件保留在媒体库内的受管回收目录；不支持可恢复回收的来源会被 Server 拒绝，绝不会永久删除。</p>
            <p v-if="structureResultUnavailable" class="semantic-warning mt-4 p-3 text-sm">上次任务已经结束，没有可用的诊断结果。点击“重新检查”可读取当前目录。</p>
            <p v-else-if="structureDiagnostics.status === 'failed'" class="semantic-error mt-4 p-3 text-sm">目录结构诊断发生系统错误。媒体目录仍然可用，并且没有移动任何文件。</p>

            <div v-if="structureDiagnostics.status === 'healthy' || structureDiagnostics.status === 'issues'" class="mt-4">
              <div class="mb-2 flex flex-wrap items-center justify-between gap-2 text-xs"><div><strong>本次检测处理工作区</strong><span class="text-subtle ml-2">当前列表 {{ structureIssueTotal }} 项 · 本次已处理 {{ structureSelectedCount ?? '—' }} 项</span></div><label class="flex items-center gap-2">筛选<select class="input py-1" :value="structureIssueFilter" @change="setStructureIssueFilter(($event.target as HTMLSelectElement).value)"><option value="all">全部</option><option value="naming_mismatch">命名不规范</option><option value="location_mismatch">目录位置不规范</option><option value="path_mismatch">旧诊断：路径不规范</option><option value="cloud_transfer_root_misplaced">网盘根目录错位</option><option value="media_unrecognized">未识别</option><option value="recognition_suspect_conflict">识别冲突</option><option value="catalog_duplicate_conflict">目录事实重复</option><option value="duplicate_target">视频目标冲突</option><option value="sidecar_target_conflict">伴随文件冲突</option><option value="invalid_path">非法路径</option><option value="template_unavailable">模板问题</option></select></label></div>
              <div class="mb-3 flex gap-2" role="tablist" aria-label="本次检测处理状态"><button class="btn-secondary" type="button" :aria-selected="structureReviewState === 'pending'" @click="setStructureReviewState('pending')">待处理 {{ structurePendingTotal ?? '—' }}</button><button class="btn-secondary" type="button" :aria-selected="structureReviewState === 'handled'" @click="setStructureReviewState('handled')">本次已处理 {{ structureHandledTotal ?? '—' }}</button></div>
              <p v-if="structureIssuesError" role="alert" class="semantic-error p-3 text-sm">问题列表加载失败：{{ structureIssuesError }} <button type="button" class="btn-secondary" :disabled="structureIssuesLoading" @click="loadStructureIssues()">重试读取列表</button></p>
              <div class="max-h-[32rem] overflow-auto"><table class="semantic-table w-full text-left text-xs"><thead><tr><th>类型 / 状态</th><th>作品身份</th><th>问题</th><th>当前路径 / 冲突来源</th><th>期望路径</th><th>本次操作</th></tr></thead><tbody><tr v-for="issue in structureIssues" :key="issue.token"><td><div>{{ issue.kind === 'video' ? '视频' : '伴随文件' }}</div><small class="text-subtle">{{ structureIssueStateLabel(issue) }}</small><span v-if="issue.review_state === 'submitted'" class="status-chip mt-1">已提交执行</span></td><td><strong>{{ issue.title || '尚未识别' }}</strong><div v-if="issue.state === 'manual_identity_resolved'" class="mt-1 space-y-1"><span class="status-chip status-chip--ready">已人工识别</span><div>{{ issue.media_type === 'tv' ? '剧集' : '电影' }}<template v-if="issue.release_year"> · {{ issue.release_year }}</template><template v-if="issue.tmdb_id"> · TMDB {{ issue.tmdb_id }}</template></div><small v-if="issue.poster_path" class="text-subtle">已保存 TMDB 海报</small><small class="semantic-warning-text block">身份已保存，文件尚未整理</small></div></td><td>{{ structureIssueLabel(issue.code) }}</td><td class="min-w-64 break-all"><div v-if="issue.current_path" class="font-mono">{{ issue.current_path }}</div><div v-if="issue.affected_file_count && issue.affected_file_count > 1" class="text-subtle mt-1">关联 {{ issue.affected_file_count }} 个文件</div><div v-if="issue.members.length" class="semantic-inset mt-2 space-y-2 p-2"><strong class="font-sans">同一目标的全部来源预览（{{ issue.members.length }} / {{ issue.affected_file_count || issue.conflict_source_count || issue.members.length }}）</strong><div v-for="member in issue.members" :key="member.token" class="flex items-center justify-between gap-2"><span class="font-mono">{{ member.source_path }}</span><button v-if="structureIssueActions(issue).includes('keep_member') && auth.can(Permissions.MediaLibrariesScan)" class="btn-secondary shrink-0" type="button" :disabled="issue.review_state === 'submitted'" @click="setStructureSelection(issue, 'keep_member', member.token)">保留这一份</button><span v-if="member.recommended && structureIssueActions(issue).includes('keep_recommended')" class="status-chip status-chip--ready">推荐</span></div><button v-if="issue.members.length < (issue.affected_file_count || issue.conflict_source_count || 0)" class="btn-secondary" type="button" @click="loadMoreStructureMembers(issue)">继续加载来源</button></div></td><td class="min-w-56 break-all font-mono">{{ issue.expected_path || '—' }}</td><td><fieldset v-if="auth.can(Permissions.MediaLibrariesScan)" class="flex min-w-40 flex-col gap-2 border-0 p-0" :disabled="issue.review_state === 'submitted'">
                <div v-if="issue.review_action" class="semantic-success p-2"><strong>当前选择：{{ issue.review_action === 'manual_recognition' ? '人工识别' : structureSelectionLabel(issue.review_action) }}</strong></div>
                <div v-if="structureReviewState === 'pending' && issue.repairable" class="semantic-success p-2"><strong>将自动整理</strong><small class="mt-1 block">无需逐项选择，点击上方“预览”即可统一核对。</small></div>
                <template v-else>
                  <button v-if="structureReviewState === 'handled' && issue.recognition_token" type="button" class="btn-secondary" @click="openStructureRecognition(issue)">重新选择识别</button>
                  <button v-if="structureReviewState === 'handled' && issue.review_action !== 'manual_recognition'" class="btn-secondary" type="button" :disabled="structureReviewSavingToken === issue.token || issue.review_state === 'submitted'" @click="undoStructureSelection(issue)">撤销本次选择</button>
                  <button v-if="structureIssueActions(issue).includes('review_recognition')" type="button" class="btn-secondary" @click="openStructureRecognition(issue)">核对并修正识别</button>
                  <template v-if="structureIssueActions(issue).includes('rescan_catalog')">
                    <button type="button" class="btn-secondary" :disabled="saving || !selected?.enabled || selected?.status === 'initializing'" @click="scanNow('full')">完整扫描核对目录</button>
                    <small class="text-subtle">扫描完成后点“重新检查”更新目录事实；不会回收来源文件。</small>
                  </template>
                  <button v-if="structureIssueActions(issue).includes('keep_recommended')" class="btn-secondary" type="button" @click="setStructureSelection(issue, 'keep_recommended')">按推荐保留</button>
                  <button v-if="structureIssueActions(issue).includes('keep_all_versions')" class="btn-secondary" type="button" @click="setStructureSelection(issue, 'keep_all_versions')">保留全部文件（自动区分重名）</button>
                  <small v-if="structureIssueActions(issue).includes('keep_all_versions')" class="text-subtle">每份都保留，不回收文件；这不代表已证明编码或内容不同。先预览各文件最终名称，确认后才执行。</small>
                  <button v-if="structureIssueActions(issue).includes('repair')" class="btn-secondary" type="button" @click="setStructureSelection(issue, 'repair')">选择整理</button>
                  <button v-if="structureIssueActions(issue).includes('manual_recognition')" type="button" class="btn-secondary" @click="openStructureRecognition(issue)">手动识别此项</button>
                  <RouterLink v-if="structureIssueActions(issue).includes('edit_rules')" class="btn-secondary" to="/system/media-rules" @click="structureOpen = false">去规则管理</RouterLink>
                  <button v-if="structureIssueActions(issue).includes('skip')" class="btn-secondary" type="button" @click="setStructureSelection(issue, 'skip')">本次跳过</button>
                </template>
              </fieldset><span v-else>{{ structureIssueAction(issue) }}</span><small v-if="structureSelectionDraft[issue.token]" class="semantic-success-text mt-2 block">已保存到本次工作区：{{ structureSelectionLabel(structureSelectionDraft[issue.token]!.action) }}</small></td></tr><tr v-if="!structureIssuesLoading && !structureIssuesError && structureReview && structureIssues.length === 0"><td colspan="6" class="py-8 text-center text-muted">{{ structureReviewState === 'handled' ? '当前筛选没有已处理项目' : '当前筛选没有待处理问题' }}</td></tr><tr v-if="structureIssuesLoading"><td colspan="6" class="py-8 text-center text-muted">正在加载完整问题列表…</td></tr></tbody></table></div>
              <footer class="mt-3 flex flex-wrap items-center justify-between gap-3 text-xs"><label>每页 <select v-model.number="structureIssuePageSize" class="input py-1" @change="loadStructureIssues(selected?.id, true)"><option :value="50">50</option><option :value="100">100</option><option :value="200">200</option></select> 项</label><div class="flex items-center gap-2"><button type="button" class="btn-secondary" :disabled="structureIssuesLoading || structureIssuePage <= 1" @click="changeStructureIssuePage(structureIssuePage - 1)">上一页</button><span>第 {{ structureIssuePage }} / {{ structureIssuePages }} 页</span><button type="button" class="btn-secondary" :disabled="structureIssuesLoading || structureIssuePage >= structureIssuePages" @click="changeStructureIssuePage(structureIssuePage + 1)">下一页</button></div></footer>
            </div>
            <footer class="semantic-divider mt-4 flex flex-wrap justify-end gap-3 border-t pt-4"><button class="btn-secondary" type="button" :disabled="saving" @click="structureOpen = false">关闭</button><button v-if="structureSelectionPreview && auth.can(Permissions.MediaLibrariesScan)" class="btn-primary" type="button" :disabled="saving || !structurePreviewReady" @click="repairStructureSelections">开始整理 · {{ structureSelectionPreview.move_count }} 项 · 回收 {{ structureSelectionPreview.recycle_count }} 项</button></footer>
          </template>
        </div>
      </section>
    </div>
  </section>
</template>
