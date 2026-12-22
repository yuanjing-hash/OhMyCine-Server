// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount, type VueWrapper } from '@vue/test-utils'
import MediaLibrariesView from './views/MediaLibrariesView.vue'
import { APIError } from './api/client'

const mocks = vi.hoisted(() => ({ api: vi.fn() }))
vi.mock('@/api/client', async original => ({ ...await original<object>(), api: mocks.api }))
vi.mock('@/stores/auth', () => ({ useAuthStore: () => ({ can: () => true }) }))
const diagnostics = (status = 'issues', processed = 100) => ({ library_id: 1, generation: 1, revision: 'rev', status, processed_items: processed, total_items: 100, issue_count: 2, repairable_count: 0, classifications: { unrecognized: 1, duplicate_target: 1 }, issues: [] })
const issue = { token: 'issue', recognition_token: 'recognition', code: 'media_unrecognized', kind: 'video', state: 'unrecognized', repairable: false, title: '待识别', current_path: 'Season 02/01.mkv', members: [] }
const wrappers: VueWrapper[] = []
function deferred<T>() { let resolve!: (value: T) => void; let reject!: (reason: unknown) => void; const promise = new Promise<T>((yes, no) => { resolve = yes; reject = no }); return { promise, resolve, reject } }
function button(wrapper: VueWrapper, text: string) { const result = wrapper.findAll('button').find(item => item.text() === text); if (!result) throw Error(`Missing button ${text}`); return result }
const emptyClasses = () => ({ unrecognized: 0, missing_season_episode: 0, naming_mismatch: 0, location_mismatch: 0, invalid_path: 0, template_unavailable: 0, duplicate_target: 0, recognition_suspect_conflict: 0, catalog_duplicate_conflict: 0, sidecar_target_conflict: 0 })
// Existing behavior fixtures also supply the additive authoritative summary.
// New failure tests can disable this fixture adapter to exercise missing DTOs.
async function open(showDialog = true, supplySummary = true) {
  if (supplySummary) {
    const implementation = mocks.api.getMockImplementation()!
    let snapshot = diagnostics()
    mocks.api.mockImplementation(async (path, ...args) => {
      const result = await implementation(path, ...args)
      if (path.endsWith('/structure')) snapshot = result
      if (path.includes('/structure/issues?')) {
        const pending = result.pending_total ?? snapshot.issue_count
        const handled = result.handled_total ?? 0
        return { diagnosis_revision: snapshot.revision, review_revision: 0, pending_total: pending, handled_total: handled, pending_repairable_count: Math.min(pending, snapshot.repairable_count), pending_classifications: { ...emptyClasses(), ...(pending ? snapshot.classifications : {}) }, handled_classifications: { ...emptyClasses(), ...(handled ? snapshot.classifications : {}) }, ...result }
      }
      return result
    })
  }
  const wrapper = mount(MediaLibrariesView, { attachTo: document.body, global: { stubs: { RouterLink: true, DirectoryPickerDialog: true, MediaReorganizationDialog: true, MediaLibrarySettingsFields: true } } })
  wrappers.push(wrapper)
  await flushPromises()
  if (showDialog) { await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises() }
  return wrapper
}
beforeEach(() => {
  vi.useFakeTimers(); mocks.api.mockReset()
  mocks.api.mockImplementation(async (path: string) => {
    if (path === '/api/v1/media-libraries') return { list: [1, 2].map(id => ({ id, name: `库${id}`, enabled: true, status: 'listening', structure_status: 'issues', storage_id: 1, profile_id: 1, video_extensions: [], ignore_patterns: [], strm_asset_extra_extensions: [] })) }
    if (path.endsWith('/structure')) return diagnostics()
    if (path.endsWith('/structure/selection-status')) return { revision: 'rev', invalid_issue_tokens: [] }
    if (path.includes('/structure/issues?')) return { list: [issue], total: 101, page: Number(new URLSearchParams(path.split('?')[1]).get('page')), page_size: 50 }
    return { list: [] }
  })
})
afterEach(() => { wrappers.splice(0).forEach(wrapper => wrapper.unmount()); vi.restoreAllMocks(); vi.useRealTimers() })
const reviewPage = (pending = 0, handled = 16457, revision = 1) => ({ diagnosis_revision: 'rev', review_revision: revision, pending_total: pending, handled_total: handled, pending_repairable_count: 0, pending_classifications: { ...emptyClasses(), unrecognized: pending }, handled_classifications: { ...emptyClasses(), unrecognized: handled }, list: [] as object[], total: pending, page: 1, page_size: 50 })
describe('scoped recognition metadata completion', () => {
  async function openRecognition(manual = false, failed = false) {
    const base = mocks.api.getMockImplementation()!
    const recognition = { token: 'known/work', status: 'matched', tmdb_id: 254498, title: '已识别剧集', media_type: 'tv', manual_override: manual, file_count: 28 }
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.endsWith('/retry')) return failed ? Promise.reject(new Error('服务暂不可用')) : Promise.resolve(recognition)
      if (path.includes('/recognitions?')) return Promise.resolve({ list: [recognition], total: 1, page: 1, page_size: 50 })
      return base(path, options, ...args)
    })
    const wrapper = await open(false)
    await button(wrapper, '媒体清单').trigger('click'); await flushPromises()
    await button(wrapper, '核对识别').trigger('click'); await flushPromises()
    return wrapper
  }
  it('completes one known identity without diagnosis or full scan, then refreshes the list', async () => {
    const wrapper = await openRecognition()
    await button(wrapper, '补全资料').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.filter(([, options]) => options?.method === 'POST')).toEqual([
      ['/api/v1/media-libraries/1/recognitions/known%2Fwork/retry', { method: 'POST', body: '{}' }],
    ])
    expect(wrapper.text()).toContain('已按当前作品身份检查并补全资料')
    expect(wrapper.text()).toContain('后续生成进度')
    expect(mocks.api.mock.calls.filter(([path]) => path.includes('/recognitions?')).length).toBeGreaterThan(1)
  })
  it('completes manual matches without clearing their chosen identity', async () => {
    const wrapper = await openRecognition(true)
    expect(button(wrapper, '清除人工匹配').exists()).toBe(true)
    await button(wrapper, '补全资料').trigger('click'); await flushPromises()
    const mutations = mocks.api.mock.calls.filter(([, options]) => options?.method && options.method !== 'GET')
    expect(mutations).toEqual([
      ['/api/v1/media-libraries/1/recognitions/known%2Fwork/retry', { method: 'POST', body: '{}' }],
    ])
    expect(button(wrapper, '清除人工匹配').exists()).toBe(true)
  })
  it('reports completion failure without claiming success and permits retry', async () => {
    const wrapper = await openRecognition(false, true)
    await button(wrapper, '补全资料').trigger('click'); await flushPromises()
    expect(wrapper.text()).toContain('补全资料失败')
    expect(wrapper.text()).not.toContain('已按当前作品身份检查并补全资料')
    expect(button(wrapper, '补全资料').attributes('disabled')).toBeUndefined()
  })
})

describe('authoritative diagnosis review lifecycle', () => {
  function installReview(read: (path: string, options?: { method?: string }) => unknown) {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, options, ...args) => path.includes('/structure/issues?') || path.includes('/structure/review/') ? Promise.resolve(read(path, options)) : path.endsWith('/structure') ? Promise.resolve({ ...diagnostics(), issue_count: 16457 }) : base(path, options, ...args))
  }
  it('never opens or starts diagnosis on entry, polling, or remount; view is explicit and read-only', async () => {
    installReview(() => reviewPage())
    const wrapper = await open(false, false)
    await vi.advanceTimersByTimeAsync(12000); await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(false)
    expect(mocks.api.mock.calls.some(([, options]) => options?.method === 'POST')).toBe(false)
    await button(wrapper, '查看目录诊断').trigger('click'); await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(true)
    expect(mocks.api.mock.calls.some(([, options]) => options?.method === 'POST')).toBe(false)
    await button(wrapper, '重新检查').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure/diagnose'))).toHaveLength(1)
    wrapper.unmount(); wrappers.splice(wrappers.indexOf(wrapper), 1)
    const remount = await open(false, false)
    expect(remount.find('[role="dialog"]').exists()).toBe(false)
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure/diagnose'))).toHaveLength(1)
  })
  it('shows persisted skip-all under handled and restores pending after undo without diagnosing', async () => {
    let undone = false, revision = 1
    installReview((path, options) => {
      if (options?.method === 'DELETE') { undone = true; return { review_revision: ++revision } }
      if (options?.method === 'PUT') { undone = false; return { review_revision: ++revision } }
      const handled = path.includes('review_state=handled')
      return { ...reviewPage(undone ? 1 : 0, undone ? 16456 : 16457, revision), total: handled ? 16457 : undone ? 1 : 0, list: handled ? [{ ...issue, review_state: 'handled', review_action: 'skip' }] : undone ? [issue] : [] }
    })
    const wrapper = await open(false, false)
    const notice = wrapper.get('[aria-label="本次诊断处理摘要"]')
    expect(notice.classes()).not.toContain('semantic-warning')
    expect(notice.text()).toContain('本次已处理 16457 项')
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    expect(button(wrapper, '待处理 0').exists()).toBe(true)
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('识别失败或无匹配 16457')
    await button(wrapper, '本次已处理 16457').trigger('click'); await flushPromises()
    expect(button(wrapper, '识别失败或无匹配 16457').exists()).toBe(true)
    await button(wrapper, '撤销本次选择').trigger('click'); await flushPromises()
    expect(button(wrapper, '待处理 1').exists()).toBe(true)
    expect(button(wrapper, '本次已处理 16456').exists()).toBe(true)
    await button(wrapper, '关闭').trigger('click'); await flushPromises()
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    expect(button(wrapper, '本次已处理 16456').exists()).toBe(true)
    expect(mocks.api.mock.calls.some(([path]) => path.endsWith('/structure/diagnose'))).toBe(false)
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    expect(button(wrapper, '待处理 0').exists()).toBe(true)
    expect(button(wrapper, '本次已处理 16457').exists()).toBe(true)
    expect(mocks.api.mock.calls.some(([, options]) => options?.method === 'PUT')).toBe(true)
  })
  it('keeps global tab totals while a category filters rows and switches category counts with handled tab', async () => {
    installReview(path => ({ ...reviewPage(3, 7), pending_classifications: { ...emptyClasses(), unrecognized: 1, naming_mismatch: 2 }, handled_classifications: { ...emptyClasses(), naming_mismatch: 7 }, total: path.includes('code=') ? 1 : 3, list: [issue] }))
    const wrapper = await open(true, false)
    await button(wrapper, '识别失败或无匹配 1').trigger('click'); await flushPromises()
    expect(button(wrapper, '待处理 3').exists()).toBe(true)
    expect(button(wrapper, '本次已处理 7').exists()).toBe(true)
    await button(wrapper, '本次已处理 7').trigger('click'); await flushPromises()
    expect(button(wrapper, '命名不规范 7').exists()).toBe(true)
    expect(wrapper.findAll('button').some(item => item.text() === '识别失败或无匹配 1')).toBe(false)
  })
  it.each(['missing', 'malformed', 'failed'])('does not turn %s summaries into zero/healthy, and supports retry', async mode => {
    let recovered = false
    installReview(() => {
      if (recovered) return reviewPage()
      if (mode === 'failed') return Promise.reject(new Error('读取失败'))
      return mode === 'missing' ? { list: [], total: 0 } : { ...reviewPage(), pending_total: -1 }
    })
    const wrapper = await open(false, false)
    expect(wrapper.get('[aria-label="本次诊断处理摘要"]').text()).toContain('处理统计读取失败')
    expect(wrapper.text()).not.toContain('本次没有待处理项目')
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    expect(button(wrapper, '待处理 —').exists()).toBe(true)
    expect(button(wrapper, '预览').attributes('disabled')).toBeDefined()
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('当前筛选没有待处理问题')
    await button(wrapper, '关闭').trigger('click'); await flushPromises()
    recovered = true
    await button(wrapper, '重试读取统计').trigger('click'); await flushPromises()
    expect(wrapper.get('[aria-label="本次诊断处理摘要"]').text()).toContain('本次已处理 16457 项')
  })
  it('ignores selected-library summary completed after switching libraries', async () => {
    const delayed = deferred<ReturnType<typeof reviewPage>>()
    installReview(path => path.includes('/1/') ? delayed.promise : reviewPage(2, 3))
    const wrapper = await open(false, false)
    await wrapper.findAll('button').find(item => item.text().startsWith('库2'))!.trigger('click'); await flushPromises()
    delayed.resolve(reviewPage(999, 0)); await flushPromises()
    expect(wrapper.get('[aria-label="本次诊断处理摘要"]').text()).toContain('本次还有 2 项')
    expect(wrapper.get('[aria-label="本次诊断处理摘要"]').text()).not.toContain('999')
  })
  it('does not let pre-mutation summary overwrite the saved workspace', async () => {
    const delayed = deferred<ReturnType<typeof reviewPage>>()
    let saved = false
    installReview((path, options) => {
      if (options?.method === 'PUT') { saved = true; return { review_revision: 2 } }
      if (path.includes('page_size=1&')) return delayed.promise
      return { ...reviewPage(saved ? 0 : 1, saved ? 1 : 0, saved ? 2 : 1), list: saved ? [] : [issue] }
    })
    const wrapper = await open(true, false)
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    delayed.resolve(reviewPage(999, 0, 1)); await flushPromises()
    expect(button(wrapper, '待处理 0').exists()).toBe(true)
    expect(wrapper.get('[aria-label="本次诊断处理摘要"]').text()).toContain('本次已处理 1 项')
  })
  it('rejects summary from another diagnosis revision instead of displaying its counts', async () => {
    installReview(() => ({ ...reviewPage(999, 0), diagnosis_revision: 'other' }))
    const wrapper = await open(true, false)
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次诊断已更新')
    expect(button(wrapper, '待处理 —').exists()).toBe(true)
  })
  it('ignores mutation completion after closing and opening another library', async () => {
    const pending = deferred<{ review_revision: number }>()
    installReview((path, options) => options?.method === 'PUT' ? pending.promise : { ...reviewPage(path.includes('/1/') ? 1 : 2, 0), list: [issue] })
    const wrapper = await open(true, false)
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    await button(wrapper, '关闭').trigger('click'); await flushPromises()
    await wrapper.findAll('button').find(item => item.text().startsWith('库2'))!.trigger('click'); await flushPromises()
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    pending.resolve({ review_revision: 99 }); await flushPromises()
    expect(button(wrapper, '待处理 2').exists()).toBe(true)
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('已保存到本次工作区：本次跳过')
    expect(button(wrapper, '预览').attributes('disabled')).toBeUndefined()
  })
})
describe('diagnosis dialog', () => {
  it.each([
    ['recognition_suspect_conflict', '识别冲突', '核对并修正识别'],
    ['catalog_duplicate_conflict', '目录事实重复', '完整扫描'],
  ])('filters the exact %s category without exposing physical retention', async (code, label, action) => {
    const base = mocks.api.getMockImplementation()!
    const conflict = { ...issue, code, kind: 'conflict', state: 'pending', title: '需要核对的作品', conflict_source_count: 2 }
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/structure')) return Promise.resolve({ ...diagnostics(), issue_count: 20, classifications: { unrecognized: 0, duplicate_target: 0, [code]: 20 } })
      if (path.includes('/structure/issues?')) {
        const selected = new URLSearchParams(path.split('?')[1]).get('code')
        return Promise.resolve({ list: !selected || selected === code ? [conflict] : [], total: !selected || selected === code ? 20 : 0, page: 1, page_size: 50, review_revision: 0, pending_total: 20, handled_total: 0 })
      }
      return base(path, ...args)
    })
    const wrapper = await open()
    expect(wrapper.findAll('button').some(item => item.text().startsWith('视频目标冲突'))).toBe(false)
    await button(wrapper, `${label} 20`).trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path.includes(`code=${code}`))).toBe(true)
    const dialog = wrapper.get('[role="dialog"]')
    expect(dialog.text()).toContain('需要核对的作品')
    expect(dialog.text()).toContain(action)
    expect(dialog.findAll('button').some(item => item.text() === '保留全部文件（自动区分重名）')).toBe(false)
    expect(dialog.findAll('button').some(item => item.text() === '本次跳过')).toBe(true)
  })
  it('filters unrecognized issues inside the dialog', async () => {
    const wrapper = await open()
    await wrapper.findAll('button').find(item => item.text().startsWith('识别失败或无匹配'))!.trigger('click')
    await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(true)
    expect(mocks.api.mock.calls.some(([path]) => path.includes('code=media_unrecognized'))).toBe(true)
  })
  it('filters refined naming issues and skips the whole server-side category across pages', async () => {
    const base = mocks.api.getMockImplementation()!
    const naming = { ...issue, code: 'naming_mismatch', state: 'pending_repair', repairable: true, title: '秒速五厘米', current_path: '电影/动画电影/秒速5厘米 (2007)/banner.jpg', expected_path: '电影/动画电影/秒速五厘米 (2007)/banner.jpg', recognition_token: undefined }
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.endsWith('/structure')) return Promise.resolve({ ...diagnostics(), issue_count: 225, repairable_count: 225, classifications: { unrecognized: 0, duplicate_target: 0, naming_mismatch: 225, location_mismatch: 0 } })
      if (path.includes('/structure/issues?')) {
        const params = new URLSearchParams(path.split('?')[1])
        return Promise.resolve({ list: params.get('review_state') === 'pending' ? [naming] : [], total: params.get('review_state') === 'pending' ? 225 : 0, page: 1, page_size: 50, review_revision: 0, pending_total: 225, handled_total: 0 })
      }
      if (path.endsWith('/structure/review/bulk') && options?.method === 'POST') {
        expect(JSON.parse(options.body)).toEqual({ diagnosis_revision: 'rev', review_revision: 0, codes: ['naming_mismatch'], action: 'skip' })
        return Promise.resolve({ review_revision: 1, updated: 225 })
      }
      return base(path, options, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '命名不规范 225').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path.includes('code=naming_mismatch'))).toBe(true)
    await button(wrapper, '本类全部跳过').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path.endsWith('/structure/review/bulk'))).toBe(true)
    expect(wrapper.get('[role="dialog"]').text()).toContain('已将 225 个本类问题保存为本次跳过')
  })
  it('automatically previews deterministic video and sidecar repairs without per-row selection', async () => {
    const base = mocks.api.getMockImplementation()!
    const automatic = { ...issue, code: 'path_mismatch', kind: 'sidecar', state: 'pending_repair', repairable: true, title: '影片', current_path: '旧目录/poster.jpg', expected_path: '电影/影片 (1995)/poster.jpg', recognition_token: undefined }
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.endsWith('/structure')) return Promise.resolve({ ...diagnostics(), repairable_count: 1 })
      if (path.includes('/structure/issues?')) return Promise.resolve({ list: [automatic], total: 1, page: 1, page_size: 50, review_revision: 0, pending_total: 1, handled_total: 0 })
      if (path.endsWith('/selection-preview')) return Promise.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 1, recycle_count: 0, issue_count: 1, skipped_count: 0, items: { list: [{ action: 'move', kind: 'sidecar', current_path: automatic.current_path, expected_path: automatic.expected_path }], total: 1, page: 1, page_size: 50 } })
      return base(path, options, ...args)
    })
    const wrapper = await open()
    expect(wrapper.get('[role="dialog"]').text()).toContain('将自动整理')
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('选择整理')
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    const previewCall = mocks.api.mock.calls.find(([path]) => path.endsWith('/selection-preview'))!
    expect(JSON.parse(previewCall[1].body)).toEqual(expect.objectContaining({ include_automatic_repairs: true, selections: [] }))
    expect(wrapper.get('[aria-label="文件变更预览"]').text()).toContain('poster.jpg')
  })
  it('reports a definite start rejection as not submitted', async () => {
    const base = mocks.api.getMockImplementation()!
    const automatic = { ...issue, code: 'path_mismatch', state: 'pending_repair', repairable: true, title: '影片', expected_path: '电影/影片.mkv' }
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.endsWith('/structure')) return Promise.resolve({ ...diagnostics(), repairable_count: 1 })
      if (path.includes('/structure/issues?')) return Promise.resolve({ list: [automatic], total: 1, page: 1, page_size: 50, review_revision: 0, pending_total: 1, handled_total: 0 })
      if (path.endsWith('/selection-preview')) return Promise.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 1, recycle_count: 0, issue_count: 1, skipped_count: 0, items: { list: [], total: 1, page: 1, page_size: 50 } })
      if (path.endsWith('/selection-repair')) return Promise.reject(new APIError(400, 'INVALID_REQUEST', '确认内容无效'))
      return base(path, options, ...args)
    })
    vi.spyOn(window, 'confirm').mockReturnValue(true)
    const wrapper = await open()
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    await button(wrapper, '开始整理').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="alert"]').text()).toContain('开始整理未提交：确认内容无效')
    expect(wrapper.text()).not.toContain('执行结果未确认')
  })
  it('keeps an explicit frozen preview request alive across tab visibility changes', async () => {
    const base = mocks.api.getMockImplementation()!, pending = deferred<object>()
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/selection-preview') ? pending.promise : base(path, ...args))
    const wrapper = await open()
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    const previewCall = mocks.api.mock.calls.find(([path]) => path.endsWith('/selection-preview'))!
    const signal = previewCall[1].signal as AbortSignal
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true)
    document.dispatchEvent(new Event('visibilitychange')); await flushPromises()
    expect(signal.aborted).toBe(false)
    expect(wrapper.get('[role="dialog"]').text()).toContain('正在生成预览')
    pending.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 1, recycle_count: 0, issue_count: 1, skipped_count: 0, items: { list: [], total: 1, page: 1, page_size: 50 } })
    await flushPromises()
    expect(wrapper.find('[aria-label="文件变更预览"]').exists()).toBe(true)
    hidden.mockRestore()
  })
  it('shows preview failures beside the preview action with safe retry guidance', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/selection-preview') ? Promise.reject(Error('连接超时')) : base(path, ...args))
    const wrapper = await open()
    await button(wrapper, '预览').trigger('click'); await flushPromises()
	const action = button(wrapper, '预览').element.closest('.semantic-success')
    expect(action?.textContent).toContain('生成冻结预览失败：连接超时')
    expect(action?.textContent).toContain('没有移动任何文件')
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/selection-preview') ? Promise.reject(new APIError(409, 'CONFLICT', '处理工作区已变化')) : base(path, ...args))
    mocks.api.mockClear()
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    expect(action?.textContent).toContain('处理工作区已变化')
    expect(mocks.api.mock.calls.some(([path]) => path.endsWith('/structure'))).toBe(true)
    expect(mocks.api.mock.calls.some(([path]) => path.endsWith('/structure/diagnose'))).toBe(false)
  })
  it('persists one review choice, shows it in handled, and restores it to pending after undo', async () => {
    const base = mocks.api.getMockImplementation()!
    let reviewRevision = 0
    let reviewAction = ''
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.includes('/structure/issues?')) {
        const params = new URLSearchParams(path.split('?')[1])
        const handled = params.get('review_state') === 'handled'
        const visible = handled ? Boolean(reviewAction) : !reviewAction
        return Promise.resolve({
          list: visible ? [{ ...issue, ...(reviewAction ? { review_action: reviewAction, review_state: 'draft' } : {}) }] : [],
          total: visible ? 1 : 0,
          page: 1,
          page_size: 50,
          review_revision: reviewRevision,
          pending_total: reviewAction ? 0 : 1,
          handled_total: reviewAction ? 1 : 0,
        })
      }
      if (path.endsWith('/structure/review/issues/issue') && options?.method === 'PUT') {
        const payload = JSON.parse(options.body)
        expect(payload.review_revision).toBe(reviewRevision)
        reviewAction = payload.action
        reviewRevision++
        return Promise.resolve({ review_revision: reviewRevision })
      }
      if (path.endsWith('/structure/review/issues/issue') && options?.method === 'DELETE') {
        const payload = JSON.parse(options.body)
        expect(payload.review_revision).toBe(reviewRevision)
        reviewAction = ''
        reviewRevision++
        return Promise.resolve({ review_revision: reviewRevision })
      }
      return base(path, options, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次已处理 1 项')
    expect(wrapper.get('[role="dialog"]').text()).toContain('当前筛选没有待处理问题')
    await button(wrapper, '本次已处理 1').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('当前选择：本次跳过')
    await button(wrapper, '撤销本次选择').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('当前筛选没有已处理项目')
    await button(wrapper, '待处理 1').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('待识别')
  })
  it('locks every mutation control after a choice is submitted', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => {
      if (path.includes('/structure/issues?')) {
        const handled = new URLSearchParams(path.split('?')[1]).get('review_state') === 'handled'
        return Promise.resolve({
          list: handled ? [{ ...issue, review_action: 'skip', review_state: 'submitted' }] : [],
          total: handled ? 1 : 0,
          page: 1,
          page_size: 50,
          review_revision: 2,
          pending_total: 0,
          handled_total: 1,
        })
      }
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '本次已处理 1').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('已提交执行')
    expect(wrapper.get('fieldset').attributes('disabled')).toBeDefined()
    expect(button(wrapper, '重新选择识别').element.closest('fieldset')).toBe(wrapper.get('fieldset').element)
    expect(button(wrapper, '撤销本次选择').attributes('disabled')).toBeDefined()
    expect(button(wrapper, '本次跳过').element.closest('fieldset')).toBe(wrapper.get('fieldset').element)
  })
  it('preserves progress and recovers after a failed status read', async () => {
    const base = mocks.api.getMockImplementation()!
    let reads = 0
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/structure') ? (++reads === 1 ? Promise.resolve(diagnostics('running', 42)) : reads === 2 ? Promise.reject(Error('暂时不可用')) : Promise.resolve(diagnostics())) : base(path, ...args))
    const wrapper = await open()
    await vi.advanceTimersByTimeAsync(750); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('42 / 100')
    expect(wrapper.get('[role="dialog"]').text()).toContain('状态暂时读取失败')
    await vi.advanceTimersByTimeAsync(2000); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次仍有待处理项目')
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('暂时不可用')
  })
  it('keeps selections and retries a legacy infrastructure error mislabeled as 401', async () => {
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    const base = mocks.api.getMockImplementation()!
    let reads = 0
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/structure') ? (++reads === 1 ? Promise.reject(new APIError(401, 'INTERNAL_ERROR', '服务器内部错误')) : Promise.resolve(diagnostics())) : base(path, ...args))
    document.dispatchEvent(new Event('visibilitychange')); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('状态暂时读取失败')
    expect(wrapper.get('[role="dialog"]').text()).toContain('已保存到本次工作区：本次跳过')
    await vi.advanceTimersByTimeAsync(1500); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('服务器内部错误')
    expect(wrapper.get('[role="dialog"]').text()).toContain('已保存到本次工作区：本次跳过')
  })
  it('reconciles an uncertain POST using GET only without hiding the dialog', async () => {
    const base = mocks.api.getMockImplementation()!
    let submitted = false
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/structure/diagnose')) { submitted = true; return Promise.reject(Error('服务器内部错误')) }
      if (submitted && path.endsWith('/structure')) return Promise.resolve(diagnostics('running', 42))
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '重新检查').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('提交结果暂未确认')
    await vi.advanceTimersByTimeAsync(750); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('42 / 100')
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure/diagnose'))).toHaveLength(1)
    expect(wrapper.text()).not.toContain('服务器内部错误')
  })
  it('ignores old status errors after close and reopening the same library', async () => {
    const wrapper = await open(), pending = deferred<ReturnType<typeof diagnostics>>()
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementationOnce(() => pending.promise)
    await button(wrapper, '重新检查').trigger('click'); await flushPromises()
    const signal = mocks.api.mock.calls.at(-1)![1].signal as AbortSignal
    await wrapper.get('[role="dialog"] button').trigger('click')
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    pending.reject(Error('old failure')); await flushPromises()
    expect(signal.aborted).toBe(true)
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次仍有待处理项目')
    expect(wrapper.text()).not.toContain('old failure')
    mocks.api.mockImplementation(base)
  })
  it('does not let delayed issue pages overwrite a newer filter', async () => {
    const wrapper = await open(), pending = deferred<object>()
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => path.includes('code=duplicate_target') ? pending.promise : base(path, ...args))
    await button(wrapper, '视频目标冲突 1').trigger('click'); await flushPromises()
    await button(wrapper, '识别失败或无匹配 1').trigger('click'); await flushPromises()
    pending.resolve({ list: [{ ...issue, title: '旧页面不应出现' }], total: 1, page: 1, page_size: 50 }); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('旧页面不应出现')
    expect(wrapper.get('[role="dialog"]').text()).toContain('待识别')
  })
  it('aborts status reads across library switches and never adopts the old result', async () => {
    const wrapper = await open(), pending = deferred<object>()
    mocks.api.mockImplementationOnce(() => pending.promise)
    await button(wrapper, '重新检查').trigger('click'); await flushPromises()
    await wrapper.findAll('button').find(item => item.text().startsWith('库2'))!.trigger('click'); await flushPromises()
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    pending.resolve(diagnostics('running', 999)); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('999')
  })
  it('pauses requests while hidden and recovers when visible, then tears down on unmount', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/structure') ? Promise.resolve(diagnostics('running', 42)) : base(path, ...args))
    const wrapper = await open()
    const hidden = vi.spyOn(document, 'hidden', 'get').mockReturnValue(true)
    document.dispatchEvent(new Event('visibilitychange'))
    const count = mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure')).length
    await vi.advanceTimersByTimeAsync(30000)
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure'))).toHaveLength(count)
    hidden.mockReturnValue(false); document.dispatchEvent(new Event('visibilitychange')); await flushPromises()
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure'))).toHaveLength(count + 1)
    wrapper.unmount(); wrappers.splice(wrappers.indexOf(wrapper), 1)
    await vi.advanceTimersByTimeAsync(30000)
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure'))).toHaveLength(count + 1)
    hidden.mockRestore()
  })
  it('opens exact recognition and preserves only unaffected cross-page choices after issue tokens change', async () => {
    const base = mocks.api.getMockImplementation()!
    let saved = false, marked = false
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/recognitions/recognition')) return Promise.resolve({ token: 'recognition', title: '目标', media_type: 'tv', source_directory: '哆啦A梦 (2005)', source_summary: '01.mkv', status: 'unrecognized' })
      if (path.includes('/tmdb-candidates?')) return Promise.resolve({ list: [{ id: 123, title: '正确作品', media_type: 'tv', release_year: 2005 }] })
      if (path.endsWith('/override')) { saved = true; return Promise.resolve({ token: 'recognition', title: '正确作品', status: 'matched', media_type: 'tv', release_year: 2005, tmdb_id: 123, manual_override: true }) }
      if (path.endsWith('/structure/review/recognitions/recognition')) {
        expect(JSON.parse(args[0].body).review_revision).toBe(7)
        marked = true
        return Promise.resolve({ review_revision: 8 })
      }
      if (path.endsWith('/structure/selection-status')) return Promise.resolve({ revision: 'new-rev', invalid_issue_tokens: ['issue'] })
      if (path.includes('/structure/issues?')) {
        const page = Number(new URLSearchParams(path.split('?')[1]).get('page'))
        const unrecognized = new URLSearchParams(path.split('?')[1]).get('code') === 'media_unrecognized'
        return Promise.resolve({ list: saved && page === 2 && unrecognized ? [] : [page === 1 ? { ...issue, token: 'unaffected', title: '其他作品' } : saved ? { ...issue, token: 'replacement', code: 'path_mismatch', title: '正确作品', state: 'manual_identity_resolved', repairable: true } : issue], total: 101, page, page_size: 50, review_revision: marked ? 8 : saved ? 7 : 0, handled_total: saved ? 1 : 0 })
      }
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '识别失败或无匹配 1').trigger('click'); await flushPromises()
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    await button(wrapper, '下一页').trigger('click'); await flushPromises()
    await button(wrapper, '本次跳过').trigger('click'); await flushPromises()
    await button(wrapper, '手动识别此项').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path.endsWith('/recognitions/recognition'))).toBe(true)
    await button(wrapper, '取消并返回诊断').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('第 2 / 3 页')
    expect(wrapper.get('[role="dialog"]').text()).toContain('已保存到本次工作区：本次跳过')
    await button(wrapper, '手动识别此项').trigger('click'); await flushPromises()
    await wrapper.get('[role="dialog"] form').trigger('submit'); await flushPromises()
    await button(wrapper, '正确作品 · 2005 · TMDB 123 · 保存此识别').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('作品身份已保存，文件尚未整理')
    expect(wrapper.get('[role="dialog"]').text()).toContain('正确作品')
    expect(wrapper.get('[aria-label="刚保存的识别结果"]').text()).toContain('TMDB 123')
    expect(wrapper.get('[role="dialog"]').text()).toContain('当前筛选没有待处理问题')
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('已保存到本次工作区：本次跳过')
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次已处理 1 项')
    expect(wrapper.get('[role="dialog"]').text()).toContain('1 项旧问题已变化')
    expect(wrapper.get('[role="dialog"]').text()).toContain('第 2 / 3 页')
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure/diagnose') || path.endsWith('/selection-repair'))).toHaveLength(0)
    const lastPage = mocks.api.mock.calls.filter(([path]) => path.includes('/structure/issues?')).at(-1)![0]
    expect(lastPage).toContain('page=2'); expect(lastPage).toContain('code=media_unrecognized')
    const validation = mocks.api.mock.calls.find(([path]) => path.endsWith('/structure/selection-status'))!
    expect(JSON.parse(validation[1].body)).toEqual({ issue_tokens: ['unaffected', 'issue'] })
    await button(wrapper, '上一页').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('其他作品')
    expect(wrapper.get('[role="dialog"]').text()).toContain('已保存到本次工作区：本次跳过')
  })
  it('explains retain-all and shows every final filename through a paged frozen preview', async () => {
    const base = mocks.api.getMockImplementation()!
    const file = { action: 'move', kind: 'video', current_path: '01 (1).mkv', expected_path: 'S02E01 (2).mkv' }
    mocks.api.mockImplementation((path, ...args) => {
      if (path.includes('/structure/issues?')) return Promise.resolve({ list: [{ ...issue, code: 'duplicate_target', state: 'needs_attention', members: [{ token: 'a', source_path: '01.mkv' }, { token: 'b', source_path: '01 (1).mkv' }] }], total: 1, page: 1, page_size: 50 })
      if (path.endsWith('/selection-preview')) return Promise.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 51, recycle_count: 0, issue_count: 1, skipped_count: 0, items: { list: [file], total: 51, page: 1, page_size: 50 } })
      if (path.endsWith('/selection-preview/items')) return Promise.resolve({ list: [{ ...file, expected_path: 'S02E02 (2).mkv' }], total: 51, page: 2, page_size: 50 })
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '保留全部文件（自动区分重名）').trigger('click')
    expect(wrapper.get('[role="dialog"]').text()).toContain('这不代表已证明编码或内容不同')
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    const previewCall = mocks.api.mock.calls.find(([path]) => path.endsWith('/selection-preview'))!
    expect(JSON.parse(previewCall[1].body)).toEqual(expect.objectContaining({ include_automatic_repairs: true, selections: [], bulk_actions: [] }))
    expect(wrapper.get('[aria-label="文件变更预览"]').text()).toContain('S02E01 (2).mkv')
    await button(wrapper, '预览下一页').trigger('click'); await flushPromises()
    expect(wrapper.get('[aria-label="文件变更预览"]').text()).toContain('S02E02 (2).mkv')
    const call = mocks.api.mock.calls.find(([path]) => path.endsWith('/selection-preview/items'))!
    expect(JSON.parse(call[1].body)).toEqual({ confirmation_token: 'frozen', page: 2, page_size: 50 })
    expect(call[0]).not.toContain('frozen')
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/selection-repair'))).toHaveLength(0)
  })
  it('does not guess a recognition from a title when the issue lacks an opaque token', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => path.includes('/structure/issues?') ? Promise.resolve({ list: [{ ...issue, recognition_token: undefined }], total: 1, page: 1, page_size: 50 }) : base(path, ...args))
    const wrapper = await open()
    await button(wrapper, '手动识别此项').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('不会按标题猜测作品')
    expect(mocks.api.mock.calls.some(([path]) => path.includes('/recognitions'))).toBe(false)
  })
  it('ignores a late manual save after closing and opening a fresh diagnosis window', async () => {
    const base = mocks.api.getMockImplementation()!, pending = deferred<object>()
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/recognitions/recognition')) return Promise.resolve({ token: 'recognition', title: '目标', media_type: 'tv', source_directory: '目标目录', source_summary: '01.mkv' })
      if (path.includes('/tmdb-candidates?')) return Promise.resolve({ list: [{ id: 1, title: '候选', media_type: 'tv' }] })
      if (path.endsWith('/override')) return pending.promise
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '手动识别此项').trigger('click'); await flushPromises()
    await wrapper.get('[role="dialog"] form').trigger('submit'); await flushPromises()
    await button(wrapper, '候选 · 年份未知 · TMDB 1 · 保存此识别').trigger('click'); await flushPromises()
    const signal = mocks.api.mock.calls.find(([path]) => path.endsWith('/override'))![1].signal as AbortSignal
    await wrapper.get('[role="dialog"] button').trigger('click'); await flushPromises()
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    pending.resolve({}); await flushPromises()
    expect(signal.aborted).toBe(true)
    expect(wrapper.get('[role="dialog"]').text()).not.toContain('作品身份已保存，文件尚未整理')
  })
  it('retries failed draft reconciliation without repeating recognition save and keeps preview blocked meanwhile', async () => {
    const base = mocks.api.getMockImplementation()!
    let validations = 0
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/recognitions/recognition')) return Promise.resolve({ token: 'recognition', title: '目标', media_type: 'tv', source_directory: '目标目录', source_summary: '01.mkv' })
      if (path.includes('/tmdb-candidates?')) return Promise.resolve({ list: [{ id: 1, title: '候选', media_type: 'tv' }] })
      if (path.endsWith('/override')) return Promise.resolve({})
      if (path.endsWith('/structure/selection-status')) return ++validations === 1 ? Promise.reject(Error('读取暂时失败')) : Promise.resolve({ revision: 'new-rev', invalid_issue_tokens: ['issue'] })
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click')
    await button(wrapper, '手动识别此项').trigger('click'); await flushPromises()
    await wrapper.get('[role="dialog"] form').trigger('submit'); await flushPromises()
    await button(wrapper, '候选 · 年份未知 · TMDB 1 · 保存此识别').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('身份已保存，但草稿核对暂未完成')
    expect(wrapper.get('[role="dialog"]').text()).toContain('已保存到本次工作区：本次跳过')
    expect(button(wrapper, '预览').attributes('disabled')).toBeDefined()
    await button(wrapper, '重新核对草稿').trigger('click'); await flushPromises()
    expect(wrapper.get('[role="dialog"]').text()).toContain('本次已处理 0 项')
    expect(button(wrapper, '预览').attributes('disabled')).toBeUndefined()
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/override'))).toHaveLength(1)
    expect(mocks.api.mock.calls.filter(([path]) => path.endsWith('/structure/selection-status'))).toHaveLength(2)
  })
  it('cannot confirm when frozen preview files are unavailable or stale', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/selection-preview')) return Promise.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 0, recycle_count: 0, issue_count: 1, skipped_count: 1 })
      if (path.endsWith('/selection-preview/items')) return Promise.reject(new APIError(409, 'conflict', '预览已过期，请重新生成'))
      return base(path, ...args)
    })
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click')
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    expect(wrapper.get('[aria-label="文件变更预览"]').text()).toContain('预览已过期')
    expect(button(wrapper, '开始整理').attributes('disabled')).toBeDefined()
  })
  it('discards a delayed preview after the selection changes', async () => {
    const base = mocks.api.getMockImplementation()!, pending = deferred<object>()
    mocks.api.mockImplementation((path, ...args) => path.endsWith('/selection-preview') ? pending.promise : base(path, ...args))
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click')
    await button(wrapper, '预览').trigger('click'); await flushPromises()
    await button(wrapper, '全部冲突跳过').trigger('click')
    pending.resolve({ confirmation_token: 'stale' }); await flushPromises()
    expect(wrapper.find('[aria-label="文件变更预览"]').exists()).toBe(false)
    expect(button(wrapper, '预览').attributes('disabled')).toBeUndefined()
  })
  it('uses Escape to return from recognition first, then close and restore trigger focus', async () => {
    const wrapper = await open()
    await wrapper.get('[role="dialog"] button').trigger('click'); await flushPromises()
    const trigger = button(wrapper, '查看诊断与处理入口')
    ;(trigger.element as HTMLElement).focus()
    await trigger.trigger('click'); await flushPromises()
    expect(document.activeElement).toBe(wrapper.get('[role="dialog"] button').element)
    const manual = button(wrapper, '手动识别此项')
    ;(manual.element as HTMLElement).focus()
    await manual.trigger('click'); await flushPromises()
    window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' })); await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(true)
    expect(document.activeElement).toBe(manual.element)
    window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape' })); await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(false)
    expect(document.activeElement).toBe(trigger.element)
  })
  it('does not close a different library dialog when an old repair finishes', async () => {
    const base = mocks.api.getMockImplementation()!, pending = deferred<object>()
    mocks.api.mockImplementation((path, ...args) => {
      if (path.endsWith('/selection-preview')) return Promise.resolve({ revision: 'rev', confirmation_token: 'frozen', move_count: 0, recycle_count: 0, issue_count: 1, skipped_count: 1, items: { list: [], total: 0, page: 1, page_size: 50 } })
      if (path.endsWith('/selection-repair')) return pending.promise
      return base(path, ...args)
    })
    vi.spyOn(window, 'confirm').mockReturnValue(true)
    const wrapper = await open()
    await button(wrapper, '本次跳过').trigger('click')
    await button(wrapper, '预览').trigger('click'); await flushPromises()
	await button(wrapper, '开始整理').trigger('click'); await flushPromises()
    await wrapper.findAll('button').find(item => item.text().startsWith('库2'))!.trigger('click'); await flushPromises()
    await button(wrapper, '查看诊断与处理入口').trigger('click'); await flushPromises()
    pending.resolve({ total_items: 999 }); await flushPromises()
    expect(wrapper.find('[role="dialog"]').exists()).toBe(true)
    expect(wrapper.text()).not.toContain('已提交 999')
  })
  it('shows paged failed repair items and retries only the existing job', async () => {
    const base = mocks.api.getMockImplementation()!
    mocks.api.mockImplementation((path, options, ...args) => {
      if (path.includes('/structure/repairs?')) return Promise.resolve({ list: [{ id: 'repair-1', job_id: 'job-1', phase: 'partial_failed', succeeded_items: 8, failed_items: 2, blocked_items: 1, total_items: 11, processed_items: 11 }], total: 1 })
      if (path.includes('/structure/repairs/repair-1/items?')) return Promise.resolve({ list: [{ ordinal: 2, action: 'move', kind: 'video', source_path: '剧/Season 02/01.mkv', target_path: '剧/Season 02/S02E01.mkv', status: 'failed', attempt_count: 1, error_code: 'file_locked', error_message: '文件正在被占用', updated_at: '' }], total: 201, page: Number(new URLSearchParams(path.split('?')[1]).get('page')), page_size: 100 })
      if (path === '/api/v1/jobs/job-1/retry') return Promise.resolve({ retried: true })
      return base(path, options, ...args)
    })
    const wrapper = await open(); await flushPromises()
    expect(wrapper.get('[aria-label="目录整理失败项"]').text()).toContain('已完成 8 项')
    expect(wrapper.get('[aria-label="目录整理失败项"]').text()).toContain('剧/Season 02/01.mkv')
    await button(wrapper, '下一页失败项').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path.includes('items?page=2&page_size=100'))).toBe(true)
    await button(wrapper, '只重试失败项').trigger('click'); await flushPromises()
    expect(mocks.api.mock.calls.some(([path]) => path === '/api/v1/jobs/job-1/retry')).toBe(true)
  })
})
