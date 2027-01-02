<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import { api, APIError } from '@/api/client'
import { Permissions } from '@/auth/generated-permissions'
import ClearHistoryButton from '@/components/ClearHistoryButton.vue'
import DirectoryPickerDialog from '@/components/DirectoryPickerDialog.vue'
import DownloadRouteTargetPicker from '@/components/DownloadRouteTargetPicker.vue'
import MediaReorganizationDialog from '@/components/MediaReorganizationDialog.vue'
import SecretInput from '@/components/SecretInput.vue'
import TransferNodesPanel from '@/components/TransferNodesPanel.vue'
import OfflineFailureConfirmation from '@/components/OfflineFailureConfirmation.vue'
import { offlineConfirmationCode, parseOfflineFailureWarning } from '@/offline-failure'
import { credentialLoader } from '@/credentials'
import { beginDownloadRetry, isSourceCleanupTask, isCloudDownloader, isDownloadSubmissionPending, downloadSourceKind, canCancelDownloadPipeline, downloadErrorMessage, downloadProviderStatusLabel, downloadStatusClass, downloadStatusLabel, offlineTimingLabel, formatBytes, formatETA, formatProgress, formatSampleTime, isDownloadHistoryTask, nodeSupportsDownloader, nodePan115UnsupportedSource, parseDownloadSourceLines, reconcileDownloadRetries, summarizeDownloaderTasks, torrentToBase64, type DownloadManagementSection, type DownloadRetryPresentations, type DownloadSourceMode } from '@/downloads'
import { previewDownloadRoutes, routeTargetByID, type DownloadRoutePreview } from '@/download-routes'
import { useAuthStore } from '@/stores/auth'
import { notify } from '@/toast'
import { retargetCompletedImport, transferIdentityLabel, transferRouteLabel } from '@/transfers'
import type { DownloaderOption, DownloaderSummary, DownloadSettings, DownloadTaskSummary, ListResponse, MediaLibraryDetail, SeedingTaskSummary, StorageSummary, TMDBCandidate, TransferNodeSummary } from '@/types/api'

const auth = useAuthStore()
const actorAccessKey = computed(() => JSON.stringify([auth.user?.id, [...(auth.user?.permissions ?? [])].sort()]))
const route = useRoute()
const router = useRouter()
const downloaders = ref<DownloaderSummary[]>([])
const downloaderOptions = ref<DownloaderOption[]>([])
let downloaderOptionsRequest: AbortController | null = null
const tasks = ref<DownloadTaskSummary[]>([])
const seedingTasks = ref<SeedingTaskSummary[]>([])
const postImportGroups = computed(() => [
  { title: '源文件清理', tasks: seedingTasks.value.filter(isSourceCleanupTask) },
  { title: '做种任务', tasks: seedingTasks.value.filter(task => !isSourceCleanupTask(task)) },
])
const downloadSettings = ref<DownloadSettings | null>(null)
const mediaLibraries = ref<MediaLibraryDetail[]>([])
const storages = ref<StorageSummary[]>([])
const transferNodes = ref<TransferNodeSummary[]>([])
const loading = ref(true)
const saving = ref(false)
const reorderingDownloaders = ref(false)
const createOpen = ref(false)
const editingID = ref<string | null>(null)
const fileInput = ref<HTMLInputElement | null>(null)
const createForm = ref({ name: '', type: 'qbittorrent' as 'qbittorrent' | 'fake' | 'pan115_offline' | 'quark_share', executionLocation: 'server' as 'server' | 'node', nodeID: '', baseURL: '', username: '', password: '', downloaderSaveRoot: '', nodeMountRoot: '', storageID: 0, directoryToken: '', directoryPath: '', autoListenLifeEvents: false, maxConcurrentDownloads: 2, enabled: true })
const editForm = ref({ name: '', executionLocation: 'server' as 'server' | 'node', nodeID: '', baseURL: '', username: '', password: '', downloaderSaveRoot: '', nodeMountRoot: '', storageID: 0, directoryToken: '', directoryPath: '', autoListenLifeEvents: false, maxConcurrentDownloads: 2, enabled: true, clearUsername: false, clearPassword: false })
const downloaderPickerOpen = ref(false)
const downloaderPickerTarget = ref<'create' | 'edit'>('create')
const sourceMode = ref<DownloadSourceMode>('url')
const submitForm = ref({ downloaderID: '', mediaLibraryID: 0, displayName: '', priority: 0, sourceURL: '', torrent: null as File | null })
const routePreview = ref<DownloadRoutePreview | null>(null)
const routePreviewLoading = ref(false)
const routePreviewKey = ref('')
let routePreviewRequest: AbortController | null = null
const activeSection = ref<DownloadManagementSection>(readSection())
type IntakeRequest = { kind: 'single'; payload: Record<string, unknown> } | { kind: 'batch'; payload: Record<string, unknown>; sources: string[]; overrides?: Array<{ index: number; confirmation_token: string }> }
const offlineIntake = ref<{ key: string; request: IntakeRequest; count: number; sourceIndexes?: number[] } | null>(null)
const intakeSubmitting = ref(false)
let intakeRequestSequence = 0
const intakeContext = computed(() => JSON.stringify([actorAccessKey.value, activeSection.value, sourceMode.value, submitForm.value.downloaderID, submitForm.value.mediaLibraryID, submitForm.value.displayName, submitForm.value.priority, submitForm.value.sourceURL, submitForm.value.torrent && [submitForm.value.torrent.name, submitForm.value.torrent.size, submitForm.value.torrent.lastModified]]))
watch([intakeContext, () => submitForm.value.torrent], () => { offlineIntake.value = null; intakeSubmitting.value = false; intakeRequestSequence++ }, { flush: 'sync' })
const activeTotal = ref(0)
const historyTotal = ref(0)
const recognitionTaskID = ref('')
const recognitionCandidates = ref<TMDBCandidate[]>([])
const recognitionSearching = ref(false)
type OptionalNumberInput = number | '' | null
const recognitionForm = ref({ keyword: '', mediaType: '' as '' | 'movie' | 'tv', tmdbID: null as number | null, season: null as OptionalNumberInput, episode: null as OptionalNumberInput })
const retryingTasks = ref<DownloadRetryPresentations>({})
const retargetTask = ref<DownloadTaskSummary | null>(null)
const reorganizingTask = ref<DownloadTaskSummary | null>(null)
const deletingTask = ref<DownloadTaskSummary | null>(null)
const deleteSourceData = ref(false)
const retargetLibraryID = ref(0)
const editing = computed(() => downloaders.value.find(item => item.id === editingID.value) ?? null)
const enabledDownloaders = computed(() => downloaderOptions.value)
const selectedDownloader = computed(() => enabledDownloaders.value.find(item => item.id === submitForm.value.downloaderID) ?? null)
const unsupportedNodePan115Source = computed(() => selectedDownloader.value?.type === 'pan115_offline' && selectedDownloader.value.execution_location === 'node' && sourceMode.value === 'url' ? nodePan115UnsupportedSource(submitForm.value.sourceURL) : '')
const selectedRoute = computed(() => routeTargetByID(routePreview.value, submitForm.value.mediaLibraryID))
const selectedTarget = computed(() => mediaLibraries.value.find(item => item.id === selectedRoute.value?.media_library_id) ?? null)
function providerStorages(type?: string) { return storages.value.filter(item => item.enabled && (type === 'quark_share' ? item.type === 'quark' && item.capabilities.directory_list : item.type === 'pan115' && item.capabilities.native_offline_download)) }
const createProviderStorages = computed(() => providerStorages(createForm.value.type))
const editProviderStorages = computed(() => providerStorages(editing.value?.type))
const selectedSourceKind = computed(() => downloadSourceKind(sourceMode.value, selectedDownloader.value?.type))
const createTransferNodes = computed(() => transferNodes.value.filter(item => nodeSupportsDownloader(item, createForm.value.type)))
const editTransferNodes = computed(() => transferNodes.value.filter(item => nodeSupportsDownloader(item, editing.value?.type ?? 'fake')))
const createNodeValid = computed(() => createForm.value.executionLocation !== 'node' || createTransferNodes.value.some(node => node.id === createForm.value.nodeID))
const editNodeValid = computed(() => editForm.value.executionLocation !== 'node' || editTransferNodes.value.some(node => node.id === editForm.value.nodeID))
function defaultLibraryForStorage(storageID: number) { const connectionID = storages.value.find(item => item.id === storageID)?.connection_id; return connectionID == null ? null : mediaLibraries.value.find(item => item.auto_listen_default && item.connection_id === connectionID) ?? null }
const createLifeEventDefault = computed(() => defaultLibraryForStorage(createForm.value.storageID))
const editLifeEventDefault = computed(() => editing.value?.life_event_default_library_id ? { id: editing.value.life_event_default_library_id, name: editing.value.life_event_default_library_name } : defaultLibraryForStorage(editForm.value.storageID))
const downloaderPickerStorageID = computed(() => downloaderPickerTarget.value === 'create' ? createForm.value.storageID : editForm.value.storageID)
const providerOptions = computed(() => import.meta.env.DEV ? [{ value: 'qbittorrent', label: 'qBittorrent（支持做种）' }, { value: 'pan115_offline', label: '115 网盘原生离线下载（不支持做种）' }, { value: 'quark_share', label: '夸克网盘分享转存（不支持离线下载和做种）' }, { value: 'fake', label: 'Fake（开发测试）' }] : [{ value: 'qbittorrent', label: 'qBittorrent（支持做种）' }, { value: 'pan115_offline', label: '115 网盘原生离线下载（不支持做种）' }, { value: 'quark_share', label: '夸克网盘分享转存（不支持离线下载和做种）' }])
const canReadDownloaders = computed(() => auth.can(Permissions.DownloadersRead))
const canReadTransferNodes = computed(() => auth.can(Permissions.TransferNodesRead))
const canReadDownloads = computed(() => auth.canAny([Permissions.DownloadsReadOwn, Permissions.DownloadsReadAll]))
const canReadTransfers = computed(() => auth.canAny([Permissions.TransfersReadOwn, Permissions.TransfersReadAll]))
const canClearSeedingHistory = computed(() => auth.canAny([Permissions.JobsControlOwn, Permissions.JobsControlAll, Permissions.DownloadsManageAll]))
const activeTasks = computed(() => tasks.value.filter(task => !isDownloadHistoryTask(task)))
const historyTasks = computed(() => tasks.value.filter(isDownloadHistoryTask))
const visibleTasks = computed(() => activeSection.value === 'history' ? historyTasks.value : activeTasks.value)
const visibleSections = computed(() => ([
  { id: 'active', label: '进行中', count: activeTotal.value, visible: canReadDownloads.value },
  { id: 'history', label: '历史记录', count: historyTotal.value, visible: canReadDownloads.value },
  { id: 'create', label: '新建下载', visible: auth.can(Permissions.DownloadsCreate) },
  { id: 'seeding', label: '源清理 / 做种', count: seedingTasks.value.filter(item => item.phase !== 'completed').length, visible: canReadDownloads.value },
  { id: 'downloaders', label: '下载器管理', count: downloaders.value.length, visible: canReadDownloaders.value },
  { id: 'nodes', label: '传输节点', visible: canReadTransferNodes.value },
] as Array<{ id: DownloadManagementSection; label: string; count?: number; visible: boolean }>).filter(item => item.visible))

function readSection(): DownloadManagementSection {
  const value = route.query.section
  return typeof value === 'string' && ['active', 'history', 'create', 'seeding', 'downloaders', 'nodes'].includes(value) ? value as DownloadManagementSection : 'active'
}

async function selectSection(section: DownloadManagementSection) {
  activeSection.value = section
  await router.replace({ query: { ...route.query, section } })
}

watch(() => route.query.section, () => { activeSection.value = readSection() })
watch(visibleSections, sections => {
  if (!sections.some(item => item.id === activeSection.value)) activeSection.value = sections[0]?.id ?? 'active'
}, { immediate: true })

watch(enabledDownloaders, items => {
  if (!items.some(item => item.id === submitForm.value.downloaderID)) submitForm.value.downloaderID = items[0]?.id ?? ''
}, { immediate: true })
watch(selectedDownloader, item => {
  if (item?.type === 'pan115_offline' && sourceMode.value === 'torrent') sourceMode.value = 'url'
  if ((!isCloudDownloader(item?.type) || !item?.capabilities.share_receive) && sourceMode.value === 'share') sourceMode.value = 'url'
  if (item?.type === 'quark_share') sourceMode.value = 'share'
})
watch([() => submitForm.value.downloaderID, sourceMode], () => void loadRoutePreview())
watch(() => createForm.value.storageID, () => { if (!createLifeEventDefault.value) createForm.value.autoListenLifeEvents = false })
watch(() => editForm.value.storageID, () => { if (!editLifeEventDefault.value) editForm.value.autoListenLifeEvents = false })
watch(() => recognitionForm.value.mediaType, mediaType => {
  if (mediaType === 'movie') {
    recognitionForm.value.season = null
    recognitionForm.value.episode = null
  }
})

async function loadDownloaderOptions() {
  downloaderOptionsRequest?.abort()
  const controller = new AbortController()
  downloaderOptionsRequest = controller
  if (!auth.can(Permissions.DownloadsCreate)) { downloaderOptions.value = []; downloaderOptionsRequest = null; return }
  try {
    const data = await api<ListResponse<DownloaderOption>>('/api/v1/downloaders/options', { signal: controller.signal })
    if (!controller.signal.aborted && downloaderOptionsRequest === controller) downloaderOptions.value = data.list
  } catch (reason) { if (!controller.signal.aborted && downloaderOptionsRequest === controller) throw reason }
  finally { if (downloaderOptionsRequest === controller) downloaderOptionsRequest = null }
}

watch([actorAccessKey, () => auth.can(Permissions.DownloadsCreate)], () => {
  downloaderOptionsRequest?.abort(); routePreviewRequest?.abort()
  downloaderOptions.value = []; routePreview.value = null; routePreviewKey.value = ''; routePreviewLoading.value = false
  submitForm.value.downloaderID = ''; submitForm.value.mediaLibraryID = 0
  editingID.value = null; createOpen.value = false; downloaderPickerOpen.value = false
  downloaders.value = []; tasks.value = []; seedingTasks.value = []; mediaLibraries.value = []; storages.value = []; transferNodes.value = []; downloadSettings.value = null
  void load(false, true)
}, { flush: 'sync' })

async function load(showLoading = true, quiet = false) {
  const loadActor = actorAccessKey.value
  if (showLoading) loading.value = true
  try {
    const requests: Promise<void>[] = [loadDownloaderOptions()]
    if (canReadDownloaders.value && !reorderingDownloaders.value) requests.push(api<ListResponse<DownloaderSummary>>('/api/v1/downloaders').then(data => { if (loadActor === actorAccessKey.value && !reorderingDownloaders.value) downloaders.value = data.list }))
    if (canReadDownloads.value) requests.push(Promise.all([
      api<ListResponse<DownloadTaskSummary>>('/api/v1/downloads?scope=active&limit=200'),
      api<ListResponse<DownloadTaskSummary>>('/api/v1/downloads?scope=history&limit=200'),
    ]).then(([active, history]) => {
      if (loadActor !== actorAccessKey.value) return
      const nextTasks = [...active.list, ...history.list]
      reconcileRetryingTasks(nextTasks)
      tasks.value = nextTasks
      activeTotal.value = active.total
      historyTotal.value = history.total
    }))
    if (canReadDownloads.value) requests.push(api<ListResponse<SeedingTaskSummary>>('/api/v1/seeding-tasks?limit=100').then(data => { if (loadActor !== actorAccessKey.value) return; seedingTasks.value = data.list }))
    if (auth.can(Permissions.SettingsRead)) requests.push(api<DownloadSettings>('/api/v1/settings/downloads').then(data => { if (loadActor !== actorAccessKey.value) return; downloadSettings.value = data }))
    if (auth.can(Permissions.StoragesRead)) requests.push(api<ListResponse<StorageSummary>>('/api/v1/storages').then(data => { if (loadActor !== actorAccessKey.value) return; storages.value = data.list }))
    if (canReadTransferNodes.value) requests.push(api<ListResponse<TransferNodeSummary>>('/api/v1/transfer-nodes').then(data => { if (loadActor !== actorAccessKey.value) return; transferNodes.value = data.list }))
    if (auth.can(Permissions.MediaLibrariesRead)) requests.push(api<ListResponse<MediaLibraryDetail>>('/api/v1/media-libraries').then(data => { if (loadActor !== actorAccessKey.value) return; mediaLibraries.value = data.list; if (submitForm.value.mediaLibraryID !== 0 && !mediaLibraries.value.some(item => item.id === submitForm.value.mediaLibraryID)) submitForm.value.mediaLibraryID = 0 }))
    await Promise.all(requests)
    if (loadActor !== actorAccessKey.value) return
    await loadRoutePreview()
    if (editingID.value && !downloaders.value.some(item => item.id === editingID.value)) editingID.value = null
  } catch (reason) { if (loadActor === actorAccessKey.value && !quiet) notify(message(reason), 'error') } finally { if (loadActor === actorAccessKey.value && showLoading) loading.value = false }
}

async function moveDownloader(index: number, direction: -1 | 1) {
  const nextIndex = index + direction
  if (reorderingDownloaders.value || nextIndex < 0 || nextIndex >= downloaders.value.length) return
  const previous = downloaders.value
  const next = [...previous]
  ;[next[index], next[nextIndex]] = [next[nextIndex]!, next[index]!]
  reorderingDownloaders.value = true
  downloaders.value = next
  try {
    const response = await api<ListResponse<DownloaderSummary>>('/api/v1/downloaders/order', {
      method: 'PUT', body: JSON.stringify({ ids: next.map(item => item.id) }),
    })
    downloaders.value = response.list
    notify('下载器优先顺序已保存', 'success')
  } catch (reason) {
    downloaders.value = previous
    notify(message(reason), 'error')
  } finally { reorderingDownloaders.value = false }
}

async function loadRoutePreview(force = false) {
  const key = `${submitForm.value.downloaderID}\u0000${selectedSourceKind.value}`
  if (!force && routePreview.value && routePreviewKey.value === key) {
    if (submitForm.value.mediaLibraryID !== 0 && !routeTargetByID(routePreview.value, submitForm.value.mediaLibraryID)?.enabled) submitForm.value.mediaLibraryID = 0
    return
  }
  routePreviewRequest?.abort()
  routePreviewRequest = null
  const selectedLibraryID = submitForm.value.mediaLibraryID
  if (!submitForm.value.downloaderID) {
    routePreview.value = null
    routePreviewKey.value = ''
    submitForm.value.mediaLibraryID = 0
    return
  }
  const controller = new AbortController()
  routePreviewRequest = controller
  routePreviewLoading.value = true
  try {
    const preview = await previewDownloadRoutes({
      downloader_id: submitForm.value.downloaderID,
      source_kind: selectedSourceKind.value,
    }, controller.signal)
    if (!controller.signal.aborted) {
      routePreview.value = preview
      routePreviewKey.value = key
      submitForm.value.mediaLibraryID = routeTargetByID(preview, selectedLibraryID)?.enabled ? selectedLibraryID : 0
    }
  } catch (reason) {
    if (!controller.signal.aborted) notify(message(reason), 'error')
  } finally {
    if (routePreviewRequest === controller) { routePreviewRequest = null; routePreviewLoading.value = false }
  }
}

function validConcurrentLimit(value: number) { return Number.isInteger(value) && value >= 1 && value <= 64 }

async function createDownloader() {
  if (!validConcurrentLimit(createForm.value.maxConcurrentDownloads)) { notify('同时获取任务数须为 1 至 64 的整数', 'warning'); return }
  if (!createNodeValid.value) { notify('请选择能力完整的在线节点；旧版 Node 请先升级并重新测试', 'warning'); return }
  saving.value = true
  try {
    await api<DownloaderSummary>('/api/v1/downloaders', { method: 'POST', body: JSON.stringify({ name: createForm.value.name, type: createForm.value.type, execution_location: createForm.value.type === 'fake' ? 'server' : createForm.value.executionLocation, node_id: createForm.value.executionLocation === 'node' ? createForm.value.nodeID : undefined, base_url: createForm.value.type === 'qbittorrent' ? createForm.value.baseURL : '', username: createForm.value.type === 'qbittorrent' ? createForm.value.username : '', password: createForm.value.type === 'qbittorrent' ? createForm.value.password : '', downloader_save_root: createForm.value.type === 'qbittorrent' && createForm.value.executionLocation === 'node' ? createForm.value.downloaderSaveRoot : undefined, node_mount_root: createForm.value.type === 'qbittorrent' && createForm.value.executionLocation === 'node' ? createForm.value.nodeMountRoot : undefined, storage_id: isCloudDownloader(createForm.value.type) ? createForm.value.storageID : undefined, provider_directory_token: isCloudDownloader(createForm.value.type) ? createForm.value.directoryToken : undefined, auto_listen_life_events: createForm.value.type === 'pan115_offline' && createForm.value.executionLocation === 'server' && createForm.value.autoListenLifeEvents, enabled: createForm.value.enabled, max_concurrent_downloads: createForm.value.maxConcurrentDownloads }) })
    createForm.value = { name: '', type: 'qbittorrent', executionLocation: 'server', nodeID: '', baseURL: '', username: '', password: '', downloaderSaveRoot: '', nodeMountRoot: '', storageID: 0, directoryToken: '', directoryPath: '', autoListenLifeEvents: false, maxConcurrentDownloads: 2, enabled: true }
    createOpen.value = false
    notify('下载器连接信息已加密保存，请在卡片上测试连接', 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function startEdit(item: DownloaderSummary) {
  editingID.value = item.id
  editForm.value = { name: item.name, executionLocation: item.execution_location, nodeID: item.node_id ?? '', baseURL: item.base_url, username: '', password: '', downloaderSaveRoot: item.downloader_save_root || '', nodeMountRoot: item.node_mount_root || '', storageID: item.storage_id ?? 0, directoryToken: '', directoryPath: item.provider_directory_path || '/', autoListenLifeEvents: item.auto_listen_life_events, maxConcurrentDownloads: item.max_concurrent_downloads ?? 2, enabled: item.enabled, clearUsername: false, clearPassword: false }
}

function resetCreateDirectory() { createForm.value.directoryToken = ''; createForm.value.directoryPath = '' }
function resetEditDirectory() { editForm.value.directoryToken = ''; editForm.value.directoryPath = '' }
function openDownloaderPicker(target: 'create' | 'edit') {
  const storageID = target === 'create' ? createForm.value.storageID : editForm.value.storageID
  if (!storageID) { notify('请先选择一个网盘数据源', 'warning'); return }
  downloaderPickerTarget.value = target
  downloaderPickerOpen.value = true
}
function chooseDownloaderDirectory(value: { path: string; token: string }) {
  if (downloaderPickerTarget.value === 'create') {
    createForm.value.directoryPath = value.path; createForm.value.directoryToken = value.token
  } else {
    editForm.value.directoryPath = value.path; editForm.value.directoryToken = value.token
  }
}

async function saveDownloader() {
  if (!editing.value) return
  const id = editing.value.id
  saving.value = true
  try {
    await updateDownloader(id)
    editForm.value.username = ''; editForm.value.password = ''
    editingID.value = null
    notify('下载器连接配置已保存', 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function updateDownloader(id: string) {
  if (!validConcurrentLimit(editForm.value.maxConcurrentDownloads)) throw new Error('同时获取任务数须为 1 至 64 的整数')
  if (!editNodeValid.value) throw new Error('请选择能力完整的在线节点；旧版 Node 请先升级并重新测试')
  const providerDirectory = isCloudDownloader(editing.value?.type) && editForm.value.directoryToken
    ? { storage_id: editForm.value.storageID, provider_directory_token: editForm.value.directoryToken }
    : {}
  return api<DownloaderSummary>(`/api/v1/downloaders/${id}`, { method: 'PATCH', body: JSON.stringify({ name: editForm.value.name, execution_location: editForm.value.executionLocation, node_id: editForm.value.executionLocation === 'node' ? editForm.value.nodeID : undefined, base_url: editForm.value.baseURL, username: editForm.value.username || undefined, password: editForm.value.password || undefined, downloader_save_root: editForm.value.executionLocation === 'node' ? editForm.value.downloaderSaveRoot : undefined, node_mount_root: editForm.value.executionLocation === 'node' ? editForm.value.nodeMountRoot : undefined, clear_username: editForm.value.clearUsername, clear_password: editForm.value.clearPassword, auto_listen_life_events: editing.value?.type === 'pan115_offline' && editForm.value.autoListenLifeEvents, enabled: editForm.value.enabled, max_concurrent_downloads: editForm.value.maxConcurrentDownloads, ...providerDirectory }) })
}

async function saveAndTestDownloader() {
  if (!editing.value) return
  const id = editing.value.id
  saving.value = true
  try {
    const saved = await updateDownloader(id)
    const tested = await api<DownloaderSummary>(`/api/v1/downloaders/${id}/test`, { method: 'POST', body: '{}' })
    editForm.value.username = ''; editForm.value.password = ''
    editingID.value = null
    notify(`已保存并连接 ${saved.name}${tested.health.version ? ` · ${tested.health.version}` : ''}`, 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

async function testDownloader(item: DownloaderSummary) {
  saving.value = true
  try {
    const tested = await api<DownloaderSummary>(`/api/v1/downloaders/${item.id}/test`, { method: 'POST', body: '{}' })
    notify(`已连接 ${item.name}${tested.health.version ? ` · ${tested.health.version}` : ''}`, 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

async function deleteDownloader() {
  if (!editing.value || !window.confirm(`确认删除下载器“${editing.value.name}”？不会删除下载文件；存在活跃任务时 Server 会拒绝。`)) return
  const id = editing.value.id
  saving.value = true
  try {
    await api(`/api/v1/downloaders/${id}`, { method: 'DELETE', body: '{}' })
    editingID.value = null
    notify('下载器配置已删除，真实文件未改变', 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function selectTorrent(event: Event) { submitForm.value.torrent = (event.target as HTMLInputElement).files?.[0] ?? null }

async function submitDownload() {
  if (intakeSubmitting.value || offlineIntake.value) return
  if (!submitForm.value.downloaderID) { notify('请先添加并启用一个下载器', 'warning'); return }
  if (unsupportedNodePan115Source.value) { notify('传输节点首版只支持 115 磁力离线和 115 分享，普通 HTTP(S) 离线链接请改用主 Server 下载器', 'warning'); return }
  if (!selectedRoute.value?.enabled || !selectedTarget.value) { notify('请选择一条 Server 已确认可执行的入库路线', 'warning'); return }
  const payload: Record<string, unknown> = { downloader_id: submitForm.value.downloaderID, media_library_id: submitForm.value.mediaLibraryID, display_name: submitForm.value.displayName, priority: submitForm.value.priority }
  if (sourceMode.value === 'url' || sourceMode.value === 'share') {
    try {
      const parsed = parseDownloadSourceLines(submitForm.value.sourceURL)
      if (!parsed.sources.length) throw new Error('请粘贴磁力链接或 HTTP(S) URL')
      await sendIntake({ kind: 'batch', payload: { ...payload, source_kind: selectedSourceKind.value }, sources: parsed.sources })
    } catch (reason) { notify(message(reason), 'error') }
    return
  }
  const file = submitForm.value.torrent
  if (!file || !file.name.toLowerCase().endsWith('.torrent') || file.size < 1 || file.size > 4 * 1024 * 1024) { notify('请选择 4 MiB 以内的 .torrent 文件', 'warning'); return }
  const key = intakeContext.value
  const sequence = ++intakeRequestSequence
  intakeSubmitting.value = true
  try {
    const bytes = new Uint8Array(await file.arrayBuffer())
    if (sequence !== intakeRequestSequence || key !== intakeContext.value) return
    intakeSubmitting.value = false
    await sendIntake({ kind: 'single', payload: { ...payload, source_kind: 'torrent', torrent_filename: file.name, torrent_base64: torrentToBase64(bytes) } })
  } catch (reason) { if (sequence === intakeRequestSequence && key === intakeContext.value) notify(message(reason), 'error') }
  finally { if (sequence === intakeRequestSequence) intakeSubmitting.value = false }
}

async function continueOfflineIntake() {
  const pending = offlineIntake.value
  if (!pending || pending.key !== intakeContext.value || intakeSubmitting.value) return
  await sendIntake(pending.request)
}

async function sendIntake(request: IntakeRequest) {
  const key = intakeContext.value
  const sequence = ++intakeRequestSequence
  const current = () => sequence === intakeRequestSequence && key === intakeContext.value
  intakeSubmitting.value = true
  try {
    if (request.kind === 'batch') {
      const response = await api<{ submitted: number; failed: number; results: Array<{ index: number; task?: DownloadTaskSummary; error_code?: string; message?: string; offline_failure_warning?: unknown }> }>('/api/v1/downloads/batch', { method: 'POST', body: JSON.stringify({ ...request.payload, sources: request.sources, ...(request.overrides ? { offline_failure_overrides: request.overrides } : {}) }) })
      if (!current()) return
      const accepted = new Set(response.results.filter(item => item.task && Number.isInteger(item.index) && item.index >= 0 && item.index < request.sources.length).map(item => request.sources[item.index]!))
      const warnings = response.results.flatMap(item => {
        const warning = item.error_code === offlineConfirmationCode && !item.task ? parseOfflineFailureWarning(item.offline_failure_warning) : undefined
        const source = Number.isInteger(item.index) && item.index >= 0 ? request.sources[item.index] : undefined
        return warning && source && !accepted.has(source) ? [{ source, warning }] : []
      })
      const failureDetails = response.results.filter(item => !item.task && item.error_code !== offlineConfirmationCode).map(item => `第 ${item.index + 1} 个链接：${item.message || '提交失败'}`).join('；')
      const failureSuffix = failureDetails ? `。${failureDetails}` : ''
      // Keep failed input, and never submit accepted items again while confirming a partial batch.
      const remaining = parseDownloadSourceLines(submitForm.value.sourceURL).sources.filter(source => !accepted.has(source))
      submitForm.value.sourceURL = remaining.join('\n')
      offlineIntake.value = warnings.length ? { key: intakeContext.value, count: warnings.length, sourceIndexes: warnings.map(item => remaining.indexOf(item.source) + 1), request: { kind: 'batch', payload: request.payload, sources: warnings.map(item => item.source), overrides: warnings.map((item, index) => ({ index, confirmation_token: item.warning.confirmation_token })) } } : null
      if (warnings.length) {
        notify(`已入队 ${response.submitted} 个，${warnings.length} 个资源需要确认；未入队链接已保留${failureSuffix}`, 'warning')
        await load(false, true)
        return
      }
      if (response.failed > 0) { notify(`已入队 ${response.submitted} 个，失败 ${response.failed} 个；失败链接已保留${failureSuffix}`, response.submitted > 0 ? 'warning' : 'error'); await load(false, true); return }
      notify(`已入队 ${response.submitted} 个下载任务`, 'success')
    } else {
      await api<DownloadTaskSummary>('/api/v1/downloads', { method: 'POST', body: JSON.stringify(request.payload) })
      if (!current()) return
      offlineIntake.value = null
      notify('种子下载任务已进入统一暂存队列', 'success')
    }
    submitForm.value.displayName = ''; submitForm.value.torrent = null
    if (fileInput.value) fileInput.value.value = ''
    await selectSection('active')
    await load(false, true)
  } catch (reason) {
    if (!current()) return
    if (request.kind === 'single' && reason instanceof APIError && reason.errorCode === offlineConfirmationCode && reason.offlineFailureWarning) {
      offlineIntake.value = { key, count: 1, request: { kind: 'single', payload: { ...request.payload, offline_failure_override_token: reason.offlineFailureWarning.confirmation_token } } }
      return
    }
    // Keep the exact one-use request on an unknown response; Server replay returns its accepted task.
    notify(message(reason), 'error')
  } finally { if (sequence === intakeRequestSequence) intakeSubmitting.value = false }
}

function canControl(task: DownloadTaskSummary) { return auth.can(Permissions.JobsControlAll) || (task.owner_id === auth.user?.id && auth.can(Permissions.JobsControlOwn)) }
function canDelete(task: DownloadTaskSummary) { return auth.can(Permissions.DownloadsManageAll) || (task.owner_id === auth.user?.id && auth.can(Permissions.JobsControlOwn)) }
function canReorganize(task: DownloadTaskSummary) { return canControl(task) && task.transfer_task_id !== '' && task.transfer_phase === 'completed' && task.transfer_job_status === 'completed' && task.identity_revision > 0 }
function openReorganization(task: DownloadTaskSummary) { reorganizingTask.value = task }
async function reorganizationQueued() { await load(false, true) }
function isTaskRetrying(task: DownloadTaskSummary) { return retryingTasks.value[task.id] !== undefined }
function markTaskRetrying(task: DownloadTaskSummary) {
  if (isTaskRetrying(task)) return false
  retryingTasks.value = { ...retryingTasks.value, [task.id]: beginDownloadRetry(task) }
  return true
}
function clearTaskRetrying(taskID: string) {
  if (!retryingTasks.value[taskID]) return
  const next = { ...retryingTasks.value }
  delete next[taskID]
  retryingTasks.value = next
}
function reconcileRetryingTasks(nextTasks: DownloadTaskSummary[]) {
  retryingTasks.value = reconcileDownloadRetries(retryingTasks.value, nextTasks)
}
async function control(task: DownloadTaskSummary, action: 'pause' | 'resume' | 'cancel' | 'retry') {
  if (action === 'retry' && !markTaskRetrying(task)) return
  saving.value = true
  try {
    await api(`/api/v1/jobs/${task.job_id}/${action}`, { method: 'POST', body: '{}' })
    notify('任务控制请求已提交', 'success')
  } catch (reason) {
    if (action === 'retry') clearTaskRetrying(task.id)
    notify(message(reason), 'error')
  } finally { saving.value = false; await load(false, true) }
}

function isCompletedRecognitionFailure(task: DownloadTaskSummary) {
  return task.job_status === 'failed' && (task.scrape_status === 'completed_unrecognized' || task.last_error_code === 'transfer_episode_unrecognized')
}

async function cancelDownloadPipeline(task: DownloadTaskSummary) {
  if (!window.confirm(`确认取消“${task.display_name}”的后续处理？\n\n取消后停止识别、整理和入库，并保留文件。原云端任务需要核对时，会继续完成收尾。`)) return
  saving.value = true
  try {
    await api(`/api/v1/downloads/${task.id}/cancel`, { method: 'POST', body: '{}' })
    notify('后续入库已取消，任务已移到历史记录。', 'success')
    await selectSection('history')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function downloadIdentityLabel(task: DownloadTaskSummary) {
  return task.identity_revision > 0 || task.identity_source ? transferIdentityLabel(task) : ''
}

async function retryRecognitionImport(task: DownloadTaskSummary) {
  if (!markTaskRetrying(task)) return
  saving.value = true
  try {
    await api(`/api/v1/jobs/${task.job_id}/retry`, { method: 'POST', body: '{}' })
    notify('已请求使用原下载文件重新识别并入库，不会重新提交下载', 'success')
  } catch (reason) {
    clearTaskRetrying(task.id)
    notify(message(reason), 'error')
  } finally { saving.value = false; await load(false, true) }
}

function openRecognitionRecovery(task: DownloadTaskSummary) {
  if (recognitionTaskID.value === task.id) {
    recognitionTaskID.value = ''
    recognitionCandidates.value = []
    return
  }
  recognitionTaskID.value = task.id
  recognitionCandidates.value = []
  recognitionForm.value = {
    keyword: task.scrape_title || task.display_name,
    mediaType: task.scrape_media_type === 'movie' || task.scrape_media_type === 'tv' ? task.scrape_media_type : '',
    tmdbID: null,
    season: task.scrape_season,
    episode: task.scrape_episode,
  }
}

async function searchRecognitionCandidates(task: DownloadTaskSummary) {
  const keyword = recognitionForm.value.keyword.trim()
  if (!keyword) { notify('请输入要搜索的影视名称', 'warning'); return }
  recognitionSearching.value = true
  recognitionCandidates.value = []
  try {
    const params = new URLSearchParams({ title: keyword })
    if (recognitionForm.value.mediaType) params.set('media_type', recognitionForm.value.mediaType)
    const data = await api<ListResponse<TMDBCandidate>>(`/api/v1/downloads/${task.id}/tmdb-candidates?${params}`)
    recognitionCandidates.value = data.list
  } catch (reason) { notify(message(reason), 'error') } finally { recognitionSearching.value = false }
}

function selectRecognitionCandidate(candidate: TMDBCandidate) {
  recognitionForm.value.mediaType = candidate.media_type
  recognitionForm.value.tmdbID = candidate.id
}

function optionalPositiveInteger(value: OptionalNumberInput): number | null | undefined {
  if (value === '' || value === null) return null
  return Number.isSafeInteger(value) && value > 0 && value <= 100000 ? value : undefined
}

function optionalSeasonInteger(value: OptionalNumberInput): number | null | undefined {
  if (value === '' || value === null) return null
  return Number.isSafeInteger(value) && value >= 0 && value <= 200 ? value : undefined
}

async function submitRecognitionOverride(task: DownloadTaskSummary) {
  if (!recognitionForm.value.tmdbID || !recognitionForm.value.mediaType) { notify('请选择搜索结果，或填写 TMDB ID 并选择媒体类型', 'warning'); return }
  const payload: Record<string, unknown> = { tmdb_id: recognitionForm.value.tmdbID, media_type: recognitionForm.value.mediaType }
  if (recognitionForm.value.mediaType === 'tv') {
    const season = optionalSeasonInteger(recognitionForm.value.season)
    const episode = optionalPositiveInteger(recognitionForm.value.episode)
    if (season === undefined || episode === undefined) { notify('季号必须是 0 到 200 的整数，集号必须是正整数，也可留空由 Server 自动检测', 'warning'); return }
    if (season !== null) payload.season = season
    if (episode !== null) payload.episode = episode
  }
  if (!markTaskRetrying(task)) return
  saving.value = true
  try {
    await api(`/api/v1/downloads/${task.id}/recognition-override`, { method: 'PUT', body: JSON.stringify(payload) })
    recognitionTaskID.value = ''
    recognitionCandidates.value = []
    notify('TMDB 身份已由 Server 验证，正在使用现有文件继续入库', 'success')
  } catch (reason) {
    clearTaskRetrying(task.id)
    notify(message(reason), 'error')
  } finally { saving.value = false; await load(false, true) }
}

async function retryImport(task: DownloadTaskSummary) {
  if (task.transfer_job_status === 'cancelled' && !window.confirm(`确认将“${task.display_name}”重新入库？\n将按原计划${transferModeLabel(task.transfer_mode)}到“${task.target_library_name}”，不会重新下载。`)) return
  await retryStage(task.transfer_job_id, '入库任务')
}

async function retryStage(jobID: string, label: string) {
  if (!jobID) return
  saving.value = true
  try {
    await api(`/api/v1/jobs/${jobID}/retry`, { method: 'POST', body: '{}' })
    notify(`${label}已重新入队`, 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function deleteDownload(task: DownloadTaskSummary) {
  deletingTask.value = task
  deleteSourceData.value = false
}

async function confirmDeleteDownload() {
  const task = deletingTask.value
  if (!task || saving.value) return
  saving.value = true
  try {
    const deleteData = deleteSourceData.value
    await api(`/api/v1/downloads/${task.id}?delete_data=${deleteData}`, { method: 'DELETE', body: '{}' })
    tasks.value = tasks.value.filter(item => item.id !== task.id)
    notify(deleteData ? '记录已移除，源文件清理请求已提交。' : '记录已移除，后续入库已停止，源文件保留。', 'success')
    deletingTask.value = null
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

async function stopSeeding(task: SeedingTaskSummary) {
  const consequence = task.delete_data ? '移除原下载器任务并清理本任务受管源文件' : '只移除原下载器任务，保留源文件'
  const purpose = isSourceCleanupTask(task) ? '执行源文件清理' : '立即停止做种'
  if (!window.confirm(`确认${purpose}？将${consequence}；其他共享引用仍受保护。`)) return
  saving.value = true
  try {
    await api(`/api/v1/seeding-tasks/${task.id}/stop`, { method: 'POST', body: '{}' })
    notify(isSourceCleanupTask(task) ? '源文件收尾已完成' : '做种清理已完成', 'success')
  } catch (reason) { notify(message(reason), 'error') } finally { saving.value = false; await load(false, true) }
}

function openRetarget(task: DownloadTaskSummary) {
  retargetTask.value = task
  retargetLibraryID.value = mediaLibraries.value.find(library => library.enabled && library.id !== task.target_library_id)?.id ?? 0
}

async function confirmRetarget() {
  if (!retargetTask.value || !retargetLibraryID.value) return
  saving.value = true
  try {
    await retargetCompletedImport(retargetTask.value.id, retargetLibraryID.value)
    notify('已更新入库目标，下载不会重新执行', 'success')
    retargetTask.value = null
  } catch (reason) { notify(message(reason), 'error') }
  finally { saving.value = false; await load(false, true) }
}

function seededTime(seconds: number | null) {
  if (seconds == null) return '未知'
  const hours = Math.floor(seconds / 3600), minutes = Math.floor((seconds % 3600) / 60)
  return hours > 0 ? `${hours} 小时 ${minutes} 分钟` : `${minutes} 分钟`
}
function seedingPhaseLabel(task: SeedingTaskSummary) {
  if (isSourceCleanupTask(task)) {
    if (task.last_error_code === 'shared_source_retained' && task.phase !== 'completed') return '共享清理延期'
    return ({ queued: '等待源清理', seeding: '核对原任务', cleanup: '正在清理', retained: '等待源清理', completed: '收尾完成', failed: '清理受阻' } as const)[task.phase]
  }
  return ({ queued: '等待采样', seeding: '正在做种', cleanup: '正在清理', retained: '保留做种', completed: '已停止', failed: '异常' } as const)[task.phase]
}
function canStopSeeding(task: SeedingTaskSummary) { return task.phase !== 'completed' && (auth.can(Permissions.DownloadsManageAll) || (task.owner_id === auth.user?.id && auth.can(Permissions.JobsControlOwn))) }

function stats(item: DownloaderSummary) { return summarizeDownloaderTasks(tasks.value, item.id) }
function message(reason: unknown) { return reason instanceof Error ? reason.message : '操作失败' }
function downloaderLocation(item: Pick<DownloaderOption, 'execution_location'> & { node_name?: string }) { return item.execution_location === 'node' ? `传输节点${item.node_name ? ` · ${item.node_name}` : ''}` : '主 Server' }
function downloaderOption(item: DownloaderOption) { return `${item.name} · ${item.type === 'pan115_offline' ? '115 离线' : item.type === 'quark_share' ? '夸克分享转存' : item.type} · ${downloaderLocation(item)}` }
function healthClass(item: DownloaderSummary) { return item.health.status === 'online' ? 'status-chip status-chip--ready' : item.health.status === 'offline' ? 'status-chip status-chip--error' : 'status-chip' }
function healthLabel(item: DownloaderSummary) { return item.health.status === 'online' ? '在线' : item.health.status === 'offline' ? '离线' : '未测试' }
function healthDetail(item: DownloaderSummary) {
  const labels: Record<string, string> = { downloader_auth_failed: '认证失败', downloader_unavailable: '地址不可达', downloader_response_invalid: '响应不兼容', downloader_request_failed: 'API 请求被拒绝', node_path_mapping_invalid: '节点下载目录映射不可用' }
  return labels[item.health.error_code] ?? (item.health.error_code ? '连接异常' : '等待连接测试')
}
function transferModeLabel(mode: string) { return ({ move: '移动', copy: '复制', symlink: '软链接' } as Record<string, string>)[mode] ?? '未配置' }
function transferPhaseLabel(phase: string) {
  return ({ queued: '等待入库', routing: '确认入库路线', reserving_space: '检查暂存空间', materializing: '拉取到 Server 暂存', verifying: '校验完整性', recognizing: '识别与刮削', planning: '规划目录', checking_directories: '检查目标目录', creating_directories: '创建目标目录', checking_conflicts: '检查文件冲突', moving: '移动 / 复制文件', renaming: '重命名文件', uploading: '上传到目标网盘', placing: '写入目标媒体库', risk_backoff: '115 风控退避', transferring: '正在入库', reconciling: '媒体库对账', generating_artifacts: '生成 STRM / 元数据', notifying: '刷新媒体服务器', completed: '入库完成', failed: '入库失败' } as Record<string, string>)[phase] ?? '下载完成后入库'
}

let refreshTimer: number | undefined
onMounted(async () => { await load(); refreshTimer = window.setInterval(() => { void load(false, true) }, 3000) })
onBeforeUnmount(() => { intakeRequestSequence++; offlineIntake.value = null; if (refreshTimer !== undefined) window.clearInterval(refreshTimer); routePreviewRequest?.abort(); downloaderOptionsRequest?.abort() })
</script>

<template>
  <section class="mx-auto max-w-7xl">
    <div class="flex flex-wrap items-end justify-between gap-4"><div><h1 class="m-0 text-3xl font-800">下载管理</h1><p class="page-description mt-2 max-w-3xl">上传种子、粘贴磁力或 URL；本地下载进入统一暂存目录，115 原生离线任务进入绑定的云端目录，并统一由任务队列跟踪。</p></div><RouterLink class="btn-secondary" to="/automation/tasks">打开全局任务中心</RouterLink></div>
    <div v-if="downloadSettings && !downloadSettings.configured && !isCloudDownloader(selectedDownloader?.type)" class="semantic-warning mt-5 flex flex-wrap items-center justify-between gap-3 p-3 text-sm"><span>尚未配置统一下载暂存目录，qBittorrent 任务暂时不能入队。</span><RouterLink class="btn-secondary" to="/system/settings">前往设置</RouterLink></div>

    <nav class="management-tabs mt-6" role="tablist" aria-label="下载管理页面">
      <button v-for="section in visibleSections" :id="`download-tab-${section.id}`" :key="section.id" class="management-tab" :class="activeSection === section.id ? 'management-tab--active' : ''" type="button" role="tab" :aria-selected="activeSection === section.id" :aria-controls="`download-panel-${section.id}`" :tabindex="activeSection === section.id ? 0 : -1" @click="selectSection(section.id)">{{ section.label }}<span v-if="section.count !== undefined" class="ml-2 text-xs">{{ section.count }}</span></button>
    </nav>

    <form v-if="activeSection === 'create' && auth.can(Permissions.DownloadsCreate)" id="download-panel-create" class="panel mt-6" role="tabpanel" aria-labelledby="download-tab-create" @submit.prevent="submitDownload">
      <div class="flex flex-wrap items-start justify-between gap-3"><div><h2 class="m-0 text-lg">新建下载任务</h2><p class="text-subtle mb-0 mt-1 text-xs">115 支持离线下载与分享转存，夸克支持分享转存。任务写入独立目录，核实输出后自动整理入库。</p></div><div class="flex flex-wrap gap-2" role="radiogroup" aria-label="下载来源"><label v-if="selectedDownloader?.type !== 'quark_share'" class="btn-secondary" :class="{ 'semantic-list-item--selected': sourceMode === 'url' }"><input v-model="sourceMode" class="sr-only" type="radio" value="url" />{{ selectedDownloader?.type === 'pan115_offline' ? '离线下载' : '磁力 / URL' }}</label><label v-if="!isCloudDownloader(selectedDownloader?.type)" class="btn-secondary" :class="{ 'semantic-list-item--selected': sourceMode === 'torrent' }"><input v-model="sourceMode" class="sr-only" type="radio" value="torrent" />上传种子</label><label v-if="isCloudDownloader(selectedDownloader?.type) && selectedDownloader?.capabilities.share_receive" class="btn-secondary" :class="{ 'semantic-list-item--selected': sourceMode === 'share' }"><input v-model="sourceMode" class="sr-only" type="radio" value="share" />分享转存</label></div></div>
      <div class="mt-5 grid gap-4 md:grid-cols-2"><div><label class="label">下载器</label><select v-model="submitForm.downloaderID" class="input" required><option value="" disabled>请选择</option><option v-for="item in enabledDownloaders" :key="item.id" :value="item.id">{{ downloaderOption(item) }}</option></select><p v-if="selectedDownloader" class="text-subtle mb-0 mt-2 text-xs">实际执行位置：{{ downloaderLocation(selectedDownloader) }}。任务创建后不会自动换节点或回退主 Server。</p></div><DownloadRouteTargetPicker v-model="submitForm.mediaLibraryID" :preview="routePreview" :loading="routePreviewLoading" /><div v-if="isCloudDownloader(selectedDownloader?.type)" class="semantic-inset p-3 text-sm md:col-span-2"><span class="text-subtle block text-xs">网盘下载目录</span><strong>使用下载器已配置的网盘目录</strong><span class="text-subtle mt-1 block text-xs">{{ sourceMode === 'share' ? '分享内容会转存到独立 omc-* 任务子目录，完成后自动识别整理。' : '离线任务会写入独立 omc-* 任务子目录，完成后按媒体库规则自动整理。' }}</span></div><div><label class="label">任务名称（可选）</label><input v-model="submitForm.displayName" class="input" maxlength="256" placeholder="留空时使用安全的通用名称" /></div><div><label class="label">队列优先级</label><input v-model.number="submitForm.priority" class="input" type="number" min="-100" max="100" /></div><div v-if="sourceMode === 'url' || sourceMode === 'share'" class="md:col-span-2"><label class="label">{{ sourceMode === 'share' ? '网盘分享链接（每行一个，按需包含提取码）' : '磁力链接或 HTTP(S) URL（每行一个）' }}</label><textarea v-model="submitForm.sourceURL" class="input min-h-24 font-mono text-xs" required autocomplete="off" spellcheck="false" :placeholder="sourceMode === 'share' ? (selectedDownloader?.type === 'quark_share' ? 'https://pan.quark.cn/s/...?pwd=...' : 'https://115.com/s/...?password=...') : '每行一个，最多 50 个：\nmagnet:?xt=...\nhttps://...'" /><p class="text-subtle mb-0 mt-2 text-xs">空行会忽略，完全相同的链接只提交一次；部分失败时仅保留失败行。</p><p v-if="unsupportedNodePan115Source" class="semantic-warning mb-0 mt-2 p-3 text-xs">传输节点首版只支持 115 磁力离线和 115 分享；当前内容包含普通 HTTP(S) 离线链接，请改用运行在主 Server 的 115 下载器。</p></div><div v-else class="md:col-span-2"><label class="label">种子文件</label><input ref="fileInput" class="input" type="file" accept=".torrent,application/x-bittorrent" required @change="selectTorrent" /></div></div>
      <div v-if="selectedTarget" class="semantic-inset mt-4 grid gap-3 p-4 text-sm sm:grid-cols-2 lg:grid-cols-4">
        <div><span class="text-subtle block text-xs">最终媒体库</span><strong>{{ selectedTarget.name }}</strong></div>
        <div><span class="text-subtle block text-xs">分类规则</span><strong>{{ selectedTarget.profile_name }} · r{{ selectedTarget.profile_revision }}</strong></div>
        <div><span class="text-subtle block text-xs">入库方式</span><strong>{{ selectedRoute?.route_label }} · {{ selectedTarget.transfer_mode }}</strong></div>
        <div><span class="text-subtle block text-xs">冲突策略</span><strong>{{ selectedTarget.conflict_policy === 'ask' ? '询问' : selectedTarget.conflict_policy === 'overwrite' ? '覆盖' : selectedTarget.conflict_policy === 'skip' ? '跳过' : '自动改名' }}</strong></div>
      </div>
      <OfflineFailureConfirmation v-if="offlineIntake" :busy="intakeSubmitting" :count="offlineIntake.count" :source-indexes="offlineIntake.sourceIndexes" @continue="continueOfflineIntake" @choose-other="offlineIntake = null" />
      <button v-else class="btn-primary mt-5" :disabled="intakeSubmitting || saving || routePreviewLoading || enabledDownloaders.length === 0 || !!unsupportedNodePan115Source || !selectedRoute?.enabled || !selectedTarget || ((!isCloudDownloader(selectedDownloader?.type) || selectedRoute?.requires_managed_staging) && downloadSettings?.configured === false)">确认并入队</button>
    </form>

    <section v-if="activeSection === 'active' || activeSection === 'history'" :id="`download-panel-${activeSection}`" class="mt-6" role="tabpanel" :aria-labelledby="`download-tab-${activeSection}`"><div class="flex flex-wrap items-end justify-between gap-3"><div><h2 class="m-0 text-xl">{{ activeSection === 'history' ? '下载历史' : '进行中的下载流水线' }}</h2><p class="text-subtle mb-0 mt-1 text-xs">{{ activeSection === 'history' ? '展示已结束的下载和整理记录。入库已取消时，可用原文件重新入库的任务会显示“重新入库”。' : '下载失败或后续整理、做种仍未完成的任务也会留在这里，避免问题被历史记录掩盖。' }}</p></div><ClearHistoryButton v-if="activeSection === 'history' && auth.canAny([Permissions.JobsControlOwn, Permissions.JobsControlAll])" scope="downloads" @cleared="load(false, true)" /></div>
      <div v-if="loading" class="text-subtle mt-5">正在读取下载状态…</div><div v-else-if="!canReadDownloads" class="panel mt-5 opacity-75">当前账户没有下载任务查看权限。</div><div v-else-if="visibleTasks.length === 0" class="panel mt-5">{{ activeSection === 'history' ? '还没有下载历史记录。' : '当前没有进行中的下载任务。' }}</div>
      <div v-else class="panel mt-5 overflow-x-auto p-0">
        <table class="semantic-table w-full min-w-260 text-left text-sm">
          <thead><tr><th>任务</th><th>状态</th><th>目标 / 入库</th><th>进度</th><th>下载 / 上传</th><th>已完成 / 总量</th><th>ETA</th><th>操作</th></tr></thead>
          <tbody>
            <template v-for="task in visibleTasks" :key="task.id">
              <tr>
                <td><strong class="block">{{ task.display_name }}</strong><span class="text-subtle mt-1 block text-xs">{{ task.downloader_name }} · {{ downloadProviderStatusLabel(task.provider_status) }}</span><span v-if="task.scrape_title" class="text-subtle mt-1 block text-xs">{{ task.scrape_title }} · {{ task.scrape_category || '待分类' }}<template v-if="task.scrape_tmdb_id"> · TMDB {{ task.scrape_tmdb_id }}</template><template v-if="task.scrape_episode !== null"> · S{{ String(task.scrape_season ?? 1).padStart(2, '0') }}E{{ String(task.scrape_episode).padStart(2, '0') }}</template></span><span v-if="downloadIdentityLabel(task)" class="text-subtle mt-1 block text-xs">{{ downloadIdentityLabel(task) }}</span><span v-if="isTaskRetrying(task)" class="text-subtle mt-1 block text-xs" role="status">正在重试…</span><span v-else-if="downloadErrorMessage(task)" :class="task.scrape_status === 'fallback_unrecognized' || isDownloadSubmissionPending(task) ? 'semantic-warning-text' : 'semantic-danger-text'" class="mt-1 block text-xs">{{ downloadErrorMessage(task) }}</span></td>
                <td><span :class="downloadStatusClass(task, isTaskRetrying(task))">{{ downloadStatusLabel(task, isTaskRetrying(task)) }}</span><span v-if="task.wait_reason" class="text-subtle mt-1 block text-xs" role="status">{{ task.wait_reason.message }}</span><span v-if="offlineTimingLabel(task)" class="text-subtle mt-1 block text-xs">{{ offlineTimingLabel(task) }}</span></td>
                <td class="min-w-36"><strong v-if="task.target_library_id" class="block">{{ task.target_library_name }}</strong><span v-else class="text-subtle block">仅下载</span><span v-if="task.target_library_id" class="text-subtle mt-1 block text-xs">{{ transferRouteLabel(task.route_kind) }} · {{ transferModeLabel(task.transfer_mode) }} · {{ task.transfer_job_status === 'cancelled' ? '入库已取消' : transferPhaseLabel(task.transfer_phase) }}</span><span v-if="task.retry_import_hint" class="semantic-warning-text mt-1 block text-xs">{{ task.retry_import_hint }}</span><span v-else-if="task.transfer_job_status !== 'cancelled' && task.transfer_phase === 'risk_backoff'" class="semantic-warning-text mt-1 block text-xs">仅真实 405/429 或“操作频繁”才进入风控退避</span></td>
                <td class="min-w-36"><progress class="w-full" max="100" :value="task.progress ?? undefined" /><span class="text-subtle mt-1 block text-xs">{{ formatProgress(task.progress) }}</span></td>
                <td>{{ formatBytes(task.download_speed, '/s') }}<span class="text-subtle block text-xs">↑ {{ formatBytes(task.upload_speed, '/s') }}</span></td>
                <td>{{ formatBytes(task.bytes_completed) }}<span class="text-subtle block text-xs">/ {{ formatBytes(task.bytes_total) }}</span></td>
                <td>{{ formatETA(task.eta_seconds) }}</td>
                <td><div v-if="canReadTransfers && task.transfer_task_id || canControl(task) || canDelete(task)" class="flex flex-wrap gap-2"><RouterLink v-if="canReadTransfers && task.transfer_task_id" class="btn-secondary" :to="{ name: 'organization', query: { task: task.transfer_task_id, scope: task.lifecycle_scope === 'history' ? 'history' : 'active' } }">查看整理详情</RouterLink><button v-if="canReorganize(task)" class="btn-secondary" type="button" :disabled="saving" @click="openReorganization(task)">修正识别并重新整理</button><button v-if="canControl(task) && !isDownloadSubmissionPending(task) && ['queued','running','retry_wait'].includes(task.job_status)" class="btn-secondary" type="button" :disabled="saving || isTaskRetrying(task)" @click="control(task, 'pause')">暂停</button><button v-if="canControl(task) && task.job_status === 'paused'" class="btn-secondary" type="button" :disabled="saving || isTaskRetrying(task)" @click="control(task, 'resume')">恢复</button><button v-if="canControl(task) && isCompletedRecognitionFailure(task)" class="btn-secondary" type="button" :disabled="saving || isTaskRetrying(task)" @click="retryRecognitionImport(task)">{{ isTaskRetrying(task) ? '正在重试…' : '重新识别并入库' }}</button><button v-else-if="canControl(task) && task.job_status === 'failed'" class="btn-secondary" type="button" :disabled="saving || isTaskRetrying(task)" @click="control(task, 'retry')">{{ isTaskRetrying(task) ? '正在重试…' : isDownloadSubmissionPending(task) ? '继续核对' : ['completed_unverified', 'completed_verified'].includes(task.scrape_status) ? '继续核对并入库' : '重试下载' }}</button><button v-if="canControl(task) && isCompletedRecognitionFailure(task)" class="btn-secondary" type="button" :disabled="saving || isTaskRetrying(task)" @click="openRecognitionRecovery(task)">人工介入</button><button v-if="canControl(task) && task.transfer_job_status === 'failed' && !task.retry_import_hint" class="btn-secondary" type="button" :disabled="saving" @click="openRetarget(task)">修改入库目标</button><button v-if="canControl(task) && !task.retry_import_hint && (task.transfer_job_status === 'failed' || task.can_retry_import)" class="btn-secondary" type="button" :disabled="saving" @click="retryImport(task)">{{ task.can_retry_import ? '重新入库' : '重试入库' }}</button><button v-if="canControl(task) && canCancelDownloadPipeline(task)" class="btn-danger" type="button" :disabled="saving || isTaskRetrying(task)" @click="cancelDownloadPipeline(task)">取消</button><button v-if="canDelete(task) && !(task.job_status === 'completed' && task.transfer_job_status === 'cancelled') && (isDownloadSubmissionPending(task) || ['failed','cancelled'].includes(task.job_status) || task.lifecycle_scope === 'history')" class="btn-danger" type="button" :disabled="saving || isTaskRetrying(task)" @click="deleteDownload(task)">{{ isDownloadSubmissionPending(task) ? '移除记录' : ['completed','cancelled'].includes(task.job_status) ? '删除历史记录' : '删除' }}</button></div><span v-else class="text-subtle text-xs">只读</span></td>
              </tr>
              <tr v-if="recognitionTaskID === task.id"><td colspan="8"><div class="semantic-inset grid gap-3 p-4"><div><strong>人工识别恢复</strong><p class="text-subtle mb-0 mt-1 text-xs">仅在自动识别失败后使用。搜索结果或手填 ID 都会由 Server 向 TMDB 重新验证，随后复用已经下载完成的文件继续入库。</p></div><div class="grid gap-3 md:grid-cols-[minmax(0,1fr)_10rem_auto]"><input v-model="recognitionForm.keyword" class="input" maxlength="256" placeholder="输入中文、英文或原名关键词" @keyup.enter="searchRecognitionCandidates(task)" /><select v-model="recognitionForm.mediaType" class="input"><option value="">电影 + 剧集</option><option value="movie">电影</option><option value="tv">剧集</option></select><button class="btn-secondary" type="button" :disabled="recognitionSearching" @click="searchRecognitionCandidates(task)">{{ recognitionSearching ? '搜索中…' : '搜索 TMDB' }}</button></div><div v-if="recognitionCandidates.length" class="grid gap-2 md:grid-cols-2"><button v-for="candidate in recognitionCandidates" :key="`${candidate.media_type}-${candidate.id}`" class="semantic-list-item flex items-center justify-between gap-3 p-3 text-left" :class="{ 'semantic-list-item--selected': recognitionForm.tmdbID === candidate.id && recognitionForm.mediaType === candidate.media_type }" type="button" @click="selectRecognitionCandidate(candidate)"><span><strong>{{ candidate.title }}</strong><small v-if="candidate.original_title && candidate.original_title !== candidate.title" class="text-subtle mt-1 block">{{ candidate.original_title }}</small><small class="text-subtle mt-1 block">{{ candidate.media_type === 'tv' ? '剧集' : '电影' }} · {{ candidate.release_year || '年份未知' }} · TMDB {{ candidate.id }}</small></span><span>{{ Math.round(candidate.confidence * 100) }}%</span></button></div><div v-if="recognitionForm.mediaType === 'tv'" class="grid gap-3 md:grid-cols-2"><div><label class="label" for="recognition-season">季号（可选）</label><input id="recognition-season" v-model.number="recognitionForm.season" class="input" type="number" min="0" max="200" step="1" placeholder="留空自动检测" /></div><div><label class="label" for="recognition-episode">集号（可选）</label><input id="recognition-episode" v-model.number="recognitionForm.episode" class="input" type="number" min="1" max="100000" step="1" placeholder="留空自动检测" /></div><p class="text-subtle mb-0 text-xs md:col-span-2">默认使用 Server 自动检测结果，只在检测错误时修改。单视频任务可指定集号；只填集号时按 S01 处理，特别篇可填写 S00。</p></div><div class="grid gap-3 md:grid-cols-[10rem_12rem_auto]"><select v-model="recognitionForm.mediaType" class="input" aria-label="直接指定媒体类型"><option value="" disabled>选择媒体类型</option><option value="movie">电影</option><option value="tv">剧集</option></select><input v-model.number="recognitionForm.tmdbID" class="input" type="number" min="1" step="1" placeholder="TMDB ID" /><button class="btn-primary" type="button" :disabled="saving || !recognitionForm.tmdbID || !recognitionForm.mediaType" @click="submitRecognitionOverride(task)">验证并继续入库</button></div></div></td></tr>
            </template>
          </tbody>
        </table>
      </div>
    </section>

    <section v-if="activeSection === 'seeding'" id="download-panel-seeding" class="mt-6" role="tabpanel" aria-labelledby="download-tab-seeding">
      <div class="flex flex-wrap items-end justify-between gap-3">
        <div><h2 class="m-0 text-xl">下载收尾与做种</h2><p class="text-subtle mb-0 mt-1 text-xs">移动入库、上传网盘不保种，确认入库后处理源文件；上传网盘的复制保留源文件。其他本地复制按原做种策略执行，软链接始终保留源文件。</p></div>
        <ClearHistoryButton v-if="canClearSeedingHistory" scope="seeding" label="清除已结束记录" @cleared="load(false, true)" />
      </div>
      <p v-if="seedingTasks.length === 0" class="panel mt-5">还没有下载收尾或做种任务。</p>
      <section v-for="group in postImportGroups" v-else :key="group.title" class="mt-5">
        <h3 class="text-base">{{ group.title }} · {{ group.tasks.filter(task => task.phase !== 'completed').length }} 项未结束</h3>
        <p v-if="!group.tasks.length" class="text-subtle text-sm">暂无任务。</p>
        <div v-else class="downloader-grid">
          <article v-for="task in group.tasks" :key="task.id" class="panel">
            <div class="flex items-start justify-between gap-3">
              <div><h4 class="m-0 text-base">{{ task.display_name || '未命名下载' }}</h4><p class="text-subtle mb-0 mt-1 text-xs">{{ task.downloader_name }} · {{ task.transfer_mode === 'move' ? '移动入库' : task.transfer_mode === 'copy' ? '复制入库' : '软链接入库' }} · {{ isSourceCleanupTask(task) ? '本任务不保种' : task.cleanup_enabled ? '达到条件后清理' : '保留做种' }}</p></div>
              <span :class="task.phase === 'failed' ? 'status-chip status-chip--error' : task.phase === 'completed' ? 'status-chip' : 'status-chip status-chip--ready'">{{ seedingPhaseLabel(task) }}</span>
            </div>
            <dl class="mt-5 grid grid-cols-2 gap-3 text-sm">
              <template v-if="!isSourceCleanupTask(task)">
                <div><dt class="text-subtle text-xs">分享率</dt><dd class="m-0 mt-1 font-700">{{ task.ratio == null ? '未知' : task.ratio.toFixed(2) }} / {{ task.minimum_ratio || '关闭' }}</dd></div>
                <div><dt class="text-subtle text-xs">做种时长</dt><dd class="m-0 mt-1 font-700">{{ seededTime(task.seeded_seconds) }} / {{ task.minimum_seed_minutes ? `${task.minimum_seed_minutes} 分钟` : '关闭' }}</dd></div>
                <div><dt class="text-subtle text-xs">已上传</dt><dd class="m-0 mt-1 font-700">{{ formatBytes(task.uploaded_bytes) }}</dd></div>
              </template>
              <div><dt class="text-subtle text-xs">源文件策略</dt><dd class="m-0 mt-1 font-700">{{ task.delete_data ? '移除原任务并清理受管源' : '移除原任务，保留源文件' }}</dd></div>
            </dl>
            <p v-if="task.last_error_code === 'shared_source_retained' && task.phase !== 'completed'" class="text-subtle text-sm">本任务引用已结束，其他任务仍使用共享源；物理清理延期，本任务不继续做种。</p>
            <p v-else-if="isSourceCleanupTask(task) && task.last_error_code" class="semantic-error text-sm">源文件清理受阻（{{ task.last_error_code }}），已入库文件保留。连接可用后可重试本清理任务。</p>
            <div v-if="canStopSeeding(task)" class="mt-5 flex flex-wrap gap-2">
              <button v-if="task.job_status === 'failed'" class="btn-secondary" type="button" :disabled="saving" @click="retryStage(task.job_id, isSourceCleanupTask(task) ? '源文件清理' : '做种任务')">{{ isSourceCleanupTask(task) ? '重试源清理' : '重试做种' }}</button>
              <button v-if="task.job_status !== 'failed' || !isSourceCleanupTask(task)" class="btn-danger" type="button" :disabled="saving" @click="stopSeeding(task)">{{ isSourceCleanupTask(task) ? '执行源清理' : '立即停止做种' }}</button>
            </div>
          </article>
        </div>
      </section>
    </section>

    <section v-if="activeSection === 'downloaders'" id="download-panel-downloaders" class="mt-6" role="tabpanel" aria-labelledby="download-tab-downloaders"><div class="flex flex-wrap items-end justify-between gap-4"><div><h2 class="m-0 text-xl">下载器管理</h2><p class="text-subtle mb-0 mt-1 text-xs">优先顺序从上到下；PT 固定首个已启用 qB，故障时不自动换下一个；公开 BT 按兼容顺序选择。BT 下载器使用系统暂存目录，115 下载器绑定数据源和下载目录。</p></div><button v-if="auth.can(Permissions.DownloadersCreate)" class="btn-primary" @click="createOpen = !createOpen">{{ createOpen ? '取消添加' : '添加下载器' }}</button></div>
      <form v-if="createOpen" class="panel mt-5 grid gap-4 md:grid-cols-2" @submit.prevent="createDownloader"><div><label class="label">名称</label><input v-model="createForm.name" class="input" required maxlength="128" /></div><div><label class="label" for="createForm-concurrency">同时获取任务数</label><input id="createForm-concurrency" v-model.number="createForm.maxConcurrentDownloads" class="input" type="number" min="1" max="64" step="1" required /><p class="text-subtle mb-0 mt-2 text-xs">每个下载器独立限制，默认 2。调低上限会保留正在获取的任务，新任务等待空位。</p></div><div><label class="label">下载器类型</label><select v-model="createForm.type" class="input" aria-describedby="downloader-type-help"><option v-for="option in providerOptions" :key="option.value" :value="option.value">{{ option.label }}</option></select><p id="downloader-type-help" class="text-subtle mb-0 mt-2 text-xs">115 离线与夸克分享转存由对应网盘完成，不进入做种管理；PT 请选择 qBittorrent。</p></div><div v-if="createForm.type !== 'fake'" class="md:col-span-2"><label class="label">运行位置</label><select v-model="createForm.executionLocation" class="input"><option value="server">主 Server</option><option value="node">传输节点</option></select><p class="text-subtle mb-0 mt-2 text-xs">选择节点后，下载、跨盘上传和做种流量都留在节点；主 Server 只识别媒体、冻结方案和显示进度。</p></div><div v-if="createForm.type !== 'fake' && createForm.executionLocation === 'node'" class="md:col-span-2"><label class="label">传输节点</label><select v-model="createForm.nodeID" class="input" required><option value="" disabled>请选择能力完整的在线节点</option><option v-for="node in createTransferNodes" :key="node.id" :value="node.id">{{ node.name }} · {{ node.platform }} {{ node.architecture }}</option></select><p v-if="createTransferNodes.length === 0" class="semantic-warning mb-0 mt-2 p-3 text-xs">没有支持当前下载器的在线节点，请先完成 Node 安装、配对和测试。节点只安装 OhMyCine Node，不会自动安装 qBittorrent。</p></div><div v-if="createForm.type === 'qbittorrent'" class="md:col-span-2"><label class="label">qBittorrent Web UI 地址</label><input v-model="createForm.baseURL" class="input" required placeholder="http://127.0.0.1:WebUI端口" /><p class="text-subtle mb-0 mt-2 text-xs">{{ createForm.executionLocation === 'node' ? '填写节点能访问的地址，通常是节点本机或容器网络地址。' : '端口以 qBittorrent「选项 → Web UI」中显示的端口为准，不是 BT 监听端口。' }}</p></div><div v-if="createForm.type === 'qbittorrent'"><label class="label">Web UI 用户名</label><input v-model="createForm.username" class="input" autocomplete="username" /></div><div v-if="createForm.type === 'qbittorrent'"><label class="label">Web UI 密码</label><SecretInput v-model="createForm.password" class="input" autocomplete="new-password" /></div><template v-if="createForm.type === 'qbittorrent' && createForm.executionLocation === 'node'"><div><label class="label">qBittorrent 保存根目录</label><input v-model="createForm.downloaderSaveRoot" class="input font-mono" required placeholder="/mnt/media/omc/downloads" /><p class="text-subtle mb-0 mt-2 text-xs">qBittorrent API 看到的路径。</p></div><div><label class="label">节点挂载根目录</label><input v-model="createForm.nodeMountRoot" class="input font-mono" required placeholder="/mnt/media/omc/downloads" /><p class="text-subtle mb-0 mt-2 text-xs">同一目录在 Node 容器内的路径，可与 qB 路径相同；请确认两边已挂载且 Node 可读取下载文件。</p></div></template><div v-if="isCloudDownloader(createForm.type)" class="md:col-span-2"><div class="semantic-inset mb-4 p-3 text-sm"><strong>{{ createForm.type === 'quark_share' ? '夸克分享转存' : '115 网盘原生离线下载' }}</strong><span class="text-subtle mt-1 block text-xs">{{ createForm.executionLocation === 'node' ? '公网 Node 接收冻结任务，从来源网盘下载到受管暂存后再上传目标网盘或回传本地库。' : '复用网盘连接的授权；完成后自动识别整理，不支持做种。' }}</span></div><label class="label">网盘数据源</label><select v-model.number="createForm.storageID" class="input" required @change="resetCreateDirectory"><option :value="0" disabled>请选择对应网盘的数据源</option><option v-for="storage in createProviderStorages" :key="storage.id" :value="storage.id">{{ storage.name }} · {{ storage.root_display_path || '/' }}</option></select><label class="label mt-4">数据源内下载目录</label><div class="flex gap-2"><input class="input font-mono" :value="createForm.directoryPath" readonly placeholder="请浏览并选择目录" /><button class="btn-secondary" type="button" :disabled="!createForm.storageID" @click="openDownloaderPicker('create')">浏览</button></div><p v-if="createProviderStorages.length === 0" class="semantic-warning mb-0 mt-3 p-3 text-xs">当前没有对应网盘的可用数据源。请先完成网盘授权并创建数据源。</p><p v-else class="text-subtle mb-0 mt-2 text-xs">可选择数据源根目录或其任意子目录；目录身份由 Server 校验并保存。</p></div><label class="text-muted flex items-center gap-3 text-sm"><input v-model="createForm.enabled" type="checkbox" />创建后启用</label><button class="btn-primary md:col-span-2" :disabled="saving || (isCloudDownloader(createForm.type) && (!createForm.storageID || !createForm.directoryToken)) || (createForm.type !== 'fake' && createForm.executionLocation === 'node' && (!createNodeValid || (createForm.type === 'qbittorrent' && (!createForm.downloaderSaveRoot || !createForm.nodeMountRoot))))">保存下载器</button></form>
      <label v-if="createOpen && createForm.type === 'pan115_offline' && createForm.executionLocation === 'server'" class="semantic-inset mt-3 flex items-start gap-3 p-3 text-sm"><input v-model="createForm.autoListenLifeEvents" class="mt-1" type="checkbox" :disabled="!createLifeEventDefault" /><span><strong>自动监听生活事件</strong><small v-if="createLifeEventDefault" class="text-subtle mt-1 block">手工内容将入库到“{{ createLifeEventDefault.name }}”；OhMyCine 的 omc-* 任务目录会跳过。</small><small v-else class="semantic-warning-text mt-1 block">请先在媒体库管理中，为该 115 账号设置唯一默认入库库。<RouterLink class="semantic-link ml-1" to="/system/media-libraries">前往设置</RouterLink></small></span></label>
      <div v-if="!canReadDownloaders" class="panel mt-5 opacity-75">当前账户没有下载器配置查看权限。</div><div v-else-if="downloaders.length === 0" class="panel mt-5">还没有下载器配置。</div>
      <div v-else class="downloader-grid mt-5"><article v-for="(item, index) in downloaders" :key="item.id" class="panel downloader-card"><header><div><div class="flex flex-wrap items-center gap-2"><h3 class="m-0 text-lg">{{ item.name }}</h3><span :class="healthClass(item)">{{ healthLabel(item) }}</span><span v-if="item.type !== 'fake'" class="status-chip">{{ downloaderLocation(item) }}</span><span v-if="isCloudDownloader(item.type)" class="status-chip">不支持做种</span><span v-if="!item.enabled" class="status-chip status-chip--warning">已停用</span></div><p class="text-subtle mb-0 mt-1 text-xs">{{ item.type === 'qbittorrent' ? 'qBittorrent' : item.type === 'pan115_offline' ? '115 网盘原生离线下载' : item.type === 'quark_share' ? '夸克分享转存' : 'Fake provider' }} · {{ item.health.version || healthDetail(item) }}</p></div><div class="flex gap-2"><template v-if="auth.can(Permissions.DownloadersUpdate)"><button class="btn-secondary" type="button" :disabled="reorderingDownloaders || index === 0" :aria-label="`上移 ${item.name}`" @click="moveDownloader(index, -1)">上移</button><button class="btn-secondary" type="button" :disabled="reorderingDownloaders || index === downloaders.length - 1" :aria-label="`下移 ${item.name}`" @click="moveDownloader(index, 1)">下移</button></template><button v-if="auth.can(Permissions.DownloadersTest)" class="btn-secondary" type="button" :disabled="saving" @click="testDownloader(item)">测试</button><button v-if="auth.can(Permissions.DownloadersUpdate)" class="btn-secondary" type="button" @click="startEdit(item)">编辑</button></div></header><dl><div><dt>同时获取上限</dt><dd>{{ item.max_concurrent_downloads ?? 2 }}</dd></div><div><dt>推进中的流水线</dt><dd>{{ stats(item).active }}</dd></div><div><dt>Server 跟踪记录</dt><dd>{{ stats(item).total }}</dd></div><div><dt>推进任务平均进度</dt><dd>{{ formatProgress(stats(item).averageProgress) }}</dd></div><div><dt>已采样实时下载</dt><dd>{{ formatBytes(stats(item).downloadSpeed, '/s') }}</dd></div></dl><p class="text-subtle mb-0 mt-3 text-xs">这里按 OhMyCine 逻辑任务聚合获取、状态核对和后续处理的采样，不代表实际占用的并发槽或下载器全部任务。</p><div class="semantic-inset mt-4 p-3"><span class="text-subtle block text-xs">{{ isCloudDownloader(item.type) ? '来源下载目录' : item.execution_location === 'node' ? '节点可达地址' : '连接地址' }}</span><span class="mt-1 block truncate font-mono text-xs">{{ isCloudDownloader(item.type) ? `${item.storage_name} · ${item.provider_directory_path || '/'}` : item.base_url || '内置测试 provider' }}</span><span v-if="item.execution_location === 'node' && item.type === 'qbittorrent'" class="text-subtle mt-2 block text-xs">qB 保存根 {{ item.downloader_save_root }} → 节点挂载根 {{ item.node_mount_root }}</span><span v-if="item.execution_location === 'node' && item.type === 'pan115_offline'" class="text-subtle mt-2 block text-xs">Node 使用任务绑定的短期 115 授权；Cookie 不会写入节点配置。</span></div><footer class="text-subtle mt-3 flex flex-wrap justify-between gap-2 text-xs"><span>{{ item.health.status === 'offline' ? healthDetail(item) : isCloudDownloader(item.type) ? '复用网盘连接授权 · 不进入做种管理' : item.username_configured ? '已配置账户' : '未配置账户' }}</span><span>{{ formatSampleTime(item.health.last_checked_at) }}</span></footer></article></div>

      <form v-if="editing" class="panel mt-5" @submit.prevent="saveDownloader"><div class="flex items-start justify-between gap-3"><div><h3 class="m-0">编辑 {{ editing.name }}</h3><p class="text-subtle mb-0 mt-1 text-xs">只在这里显示连接信息；留空的新凭据不会覆盖已保存凭据。“保存并测试”会先加密保存当前表单，再测试同一份配置。</p></div><button class="btn-secondary" type="button" @click="editingID = null">关闭</button></div><div class="mt-5 grid gap-4 md:grid-cols-2"><div><label class="label">名称</label><input v-model="editForm.name" class="input" /></div><div><label class="label" for="editForm-concurrency">同时获取任务数</label><input id="editForm-concurrency" v-model.number="editForm.maxConcurrentDownloads" class="input" type="number" min="1" max="64" step="1" required /><p class="text-subtle mb-0 mt-2 text-xs">每个下载器独立限制，默认 2。调低上限会保留正在获取的任务，新任务等待空位。</p></div><div><label class="label">类型</label><input class="input" :value="editing.type" disabled /></div><div v-if="editing.type === 'qbittorrent'" class="md:col-span-2"><label class="label">qBittorrent Web UI 地址</label><input v-model="editForm.baseURL" class="input" /></div><div v-if="editing.type === 'qbittorrent'"><label class="label">新用户名（留空保留）</label><SecretInput v-model="editForm.username" class="input" :configured="editing.username_configured" :load-secret="auth.can(Permissions.ConnectionsSecretsExport) ? credentialLoader({ resourceType: 'downloader', resourceID: editing.id, field: 'username' }) : undefined" :reset-key="editing.id" autocomplete="off" /><label class="text-muted mt-2 flex items-center gap-2 text-xs"><input v-model="editForm.clearUsername" type="checkbox" />清除用户名</label></div><div v-if="editing.type === 'qbittorrent'"><label class="label">新密码（留空保留）</label><SecretInput v-model="editForm.password" class="input" :configured="editing.password_configured" :load-secret="auth.can(Permissions.ConnectionsSecretsExport) ? credentialLoader({ resourceType: 'downloader', resourceID: editing.id, field: 'password' }) : undefined" :reset-key="editing.id" autocomplete="new-password" /><label class="text-muted mt-2 flex items-center gap-2 text-xs"><input v-model="editForm.clearPassword" type="checkbox" />清除密码</label></div><div v-if="isCloudDownloader(editing.type)" class="md:col-span-2"><label class="label">网盘数据源</label><select v-model.number="editForm.storageID" class="input" required @change="resetEditDirectory"><option :value="0" disabled>请选择对应网盘的数据源</option><option v-for="storage in editProviderStorages" :key="storage.id" :value="storage.id">{{ storage.name }} · {{ storage.root_display_path || '/' }}</option></select><label class="label mt-4">数据源内下载目录</label><div class="flex gap-2"><input class="input font-mono" :value="editForm.directoryPath" readonly placeholder="请浏览并选择目录" /><button class="btn-secondary" type="button" :disabled="!editForm.storageID" @click="openDownloaderPicker('edit')">重新选择</button></div></div><label class="text-muted flex items-center gap-3 text-sm"><input v-model="editForm.enabled" type="checkbox" />启用下载器</label></div><div class="mt-5 flex flex-wrap gap-3"><button class="btn-primary" :disabled="saving || !editNodeValid || (isCloudDownloader(editing.type) && !editForm.directoryPath)">保存配置</button><button v-if="auth.can(Permissions.DownloadersTest)" class="btn-secondary" type="button" :disabled="saving || !editNodeValid || (isCloudDownloader(editing.type) && !editForm.directoryPath)" @click="saveAndTestDownloader">保存并测试</button><button v-if="auth.can(Permissions.DownloadersDelete)" class="btn-danger" type="button" :disabled="saving" @click="deleteDownloader">删除配置</button></div></form>
      <div v-if="editing && editing.type !== 'fake'" class="semantic-inset mt-3 grid gap-4 p-4 md:grid-cols-2">
        <div class="md:col-span-2"><span class="label">运行位置</span><strong class="mt-1 block">{{ downloaderLocation(editing) }}</strong><p class="text-subtle mb-0 mt-2 text-xs">下载器已有任务时，Server 会拒绝更换执行节点；已创建任务永远使用自己的冻结节点。</p></div>
        <div v-if="editForm.executionLocation === 'node'" class="md:col-span-2"><label class="label">传输节点</label><select v-model="editForm.nodeID" class="input"><option value="" disabled>请选择能力完整的在线节点</option><option v-for="node in editTransferNodes" :key="node.id" :value="node.id">{{ node.name }} · {{ node.platform }} {{ node.architecture }}</option></select></div>
        <div v-if="editForm.executionLocation === 'node' && editing.type === 'qbittorrent'"><label class="label">qBittorrent 保存根目录</label><input v-model="editForm.downloaderSaveRoot" class="input font-mono" placeholder="/mnt/media/omc/downloads" /></div>
        <div v-if="editForm.executionLocation === 'node' && editing.type === 'qbittorrent'"><label class="label">节点挂载根目录</label><input v-model="editForm.nodeMountRoot" class="input font-mono" placeholder="/mnt/media/omc/downloads" /><p class="text-subtle mb-0 mt-2 text-xs">同一宿主机目录在 Node 容器内的路径，可与 qB 路径相同；Node 需能读取下载文件。</p></div>
      </div>
      <label v-if="editing?.type === 'pan115_offline' && editForm.executionLocation === 'server'" class="semantic-inset mt-3 flex items-start gap-3 p-3 text-sm"><input v-model="editForm.autoListenLifeEvents" class="mt-1" type="checkbox" :disabled="!editLifeEventDefault" /><span><strong>自动监听生活事件</strong><small v-if="editLifeEventDefault" class="text-subtle mt-1 block">监听当前下载目录，手工内容默认入库到“{{ editLifeEventDefault.name }}”。<RouterLink class="semantic-link ml-1" to="/system/media-libraries">修改默认库</RouterLink></small><small v-else class="semantic-warning-text mt-1 block">当前 115 账号没有默认入库库，不能开启监听。<RouterLink class="semantic-link ml-1" to="/system/media-libraries">前往设置</RouterLink></small></span></label>
    </section>
    <TransferNodesPanel v-if="activeSection === 'nodes'" class="mt-6" />
    <DirectoryPickerDialog :open="downloaderPickerOpen" :storage-id="downloaderPickerStorageID" :restrict-to-storage="true" @close="downloaderPickerOpen = false" @select="chooseDownloaderDirectory" />
    <div v-if="deletingTask" class="modal-backdrop fixed inset-0 z-60 flex items-center justify-center p-4" @click.self="!saving && (deletingTask = null)">
      <form class="panel w-full max-w-lg" role="dialog" aria-modal="true" aria-labelledby="download-delete-title" @submit.prevent="confirmDeleteDownload">
        <h2 id="download-delete-title" class="m-0 text-xl">移除下载任务</h2>
        <p class="page-description mt-2">{{ deletingTask.display_name }}</p>
        <p class="text-subtle mt-4 text-sm">移除记录并停止后续入库，默认保留源文件。需要停止的原下载器任务会继续收尾，不影响移除记录。</p>
        <label class="semantic-inset mt-4 flex items-start gap-3 p-3 text-sm">
          <input v-model="deleteSourceData" class="mt-1" type="checkbox" :disabled="saving" />
          <span><strong>同时删除本任务的源／临时文件</strong><small class="text-subtle mt-1 block">仅清理原下载任务的源／临时文件。删除文件不可撤销。</small></span>
        </label>
        <div class="mt-5 flex justify-end gap-3"><button class="btn-secondary" type="button" :disabled="saving" @click="deletingTask = null">取消</button><button class="btn-danger" :disabled="saving">{{ saving ? '正在处理…' : deleteSourceData ? '移除并清理源文件' : '确认移除记录' }}</button></div>
      </form>
    </div>
    <div v-if="retargetTask" class="modal-backdrop fixed inset-0 z-60 flex items-center justify-center p-4" @click.self="!saving && (retargetTask = null)"><form class="panel w-full max-w-lg" role="dialog" aria-modal="true" aria-labelledby="download-retarget-title" @submit.prevent="confirmRetarget"><h2 id="download-retarget-title" class="m-0 text-xl">修改入库目标</h2><p class="page-description mt-2">{{ retargetTask.scrape_title || retargetTask.display_name }}</p><p class="semantic-warning mt-4 p-3 text-sm">复用已完成文件，只重建目标媒体库、分类与命名快照后继续入库。已发生任何部分写入时会安全拒绝。</p><label class="mt-4 block"><span class="label">新的目标媒体库</span><select v-model.number="retargetLibraryID" class="input" required><option :value="0" disabled>请选择</option><option v-for="library in mediaLibraries.filter(item => item.enabled && item.id !== retargetTask?.target_library_id)" :key="library.id" :value="library.id">{{ library.name }} · {{ library.storage_name }} · {{ library.transfer_mode }}</option></select></label><div class="mt-5 flex justify-end gap-3"><button class="btn-secondary" type="button" :disabled="saving" @click="retargetTask = null">取消</button><button class="btn-primary" :disabled="saving || !retargetLibraryID">{{ saving ? '正在校验并重排…' : '确认修改并重试入库' }}</button></div></form></div>
    <MediaReorganizationDialog v-if="reorganizingTask" :open="true" :transfer-task-id="reorganizingTask.transfer_task_id" :download-task-id="reorganizingTask.id" :display-name="reorganizingTask.display_name" :current-title="reorganizingTask.scrape_title" :current-media-type="reorganizingTask.scrape_media_type" @close="reorganizingTask = null" @queued="reorganizationQueued" />
  </section>
</template>

<style scoped>
.downloader-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 22rem), 1fr)); gap: 1rem; }
.downloader-card { display: flex; min-height: 18rem; flex-direction: column; }
.downloader-card header { display: flex; align-items: flex-start; justify-content: space-between; gap: 1rem; }
.downloader-card dl { display: grid; grid-template-columns: repeat(2, 1fr); gap: .75rem; margin: 1.2rem 0 0; }
.downloader-card dl div { border-left: 3px solid var(--border-strong); padding-left: .65rem; }
.downloader-card dt { color: var(--text-subtle); font-size: .7rem; }
.downloader-card dd { margin: .25rem 0 0; color: var(--text); font-size: 1rem; font-weight: 750; }
.downloader-card dd small { color: var(--text-subtle); font-size: .7rem; font-weight: 500; }
.downloader-card footer { margin-top: auto; padding-top: .8rem; }
@media (max-width: 520px) { .downloader-card header { align-items: stretch; flex-direction: column; }.downloader-card header > div:last-child { width: 100%; }.downloader-card header button { flex: 1; } }
</style>
