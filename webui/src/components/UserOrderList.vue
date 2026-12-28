<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref } from 'vue'
import { api } from '@/api/client'
import type { UserSummary } from '@/types/api'

const props = defineProps<{ canSort: boolean }>()
const users = defineModel<UserSummary[]>({ required: true })
const saving = defineModel<boolean>('saving', { required: true })
const list = ref<HTMLOListElement>()
const first = computed(() => users.value[0]?.is_owner ? 1 : 0)
const sortable = computed(() => props.canSort && users.value.length - first.value > 1)
const feedback = ref('')
const failure = ref('')

async function move(from: number, to: number) {
  if (!sortable.value || saving.value || from === to || to < first.value || to >= users.value.length) return
  const previous = users.value
  const next = [...previous]
  const [item] = next.splice(from, 1)
  next.splice(to, 0, item!)
  // Keep the selected user's object and form drafts intact.
  users.value = next
  saving.value = true
  failure.value = ''
  feedback.value = '正在保存…'
  try {
    await api('/api/v1/users/order', { method: 'PUT', body: JSON.stringify({ ids: next.map(user => user.id) }) })
    feedback.value = `顺序已保存 · 第 ${to + 1} 位`
  } catch (error) {
    users.value = previous
    feedback.value = ''
    failure.value = error instanceof Error ? error.message : '保存顺序失败，已恢复原顺序'
  } finally {
    saving.value = false
  }
}

function moveByKey(event: KeyboardEvent, from: number, to: number) {
  if (drag.value || saving.value) return
  const handle = event.currentTarget as HTMLButtonElement
  void move(from, to)
  void nextTick(() => handle.focus())
}

const drag = ref<{ pointer: number; from: number; to: number; grab: number; height: number; offset: number }>()
let frame = 0
function start(event: PointerEvent, index: number) {
  if (event.button !== 0 || !event.isPrimary || saving.value) return
  const handle = event.currentTarget as HTMLButtonElement
  const row = handle.parentElement!
  handle.setPointerCapture(event.pointerId)
  handle.focus({ preventScroll: true })
  drag.value = {
    pointer: event.pointerId, from: index, to: index,
    grab: event.clientY - row.getBoundingClientRect().top, height: row.offsetHeight, offset: 0,
  }
}

function preview(y: number) {
  const state = drag.value
  const root = list.value
  if (!state || !root) return
  cancelAnimationFrame(frame)
  const rows = root.children as HTMLCollectionOf<HTMLElement>
  const origin = rows[state.from]!
  // offsetTop ignores the preview transforms. Cross each neighbour's midpoint
  // to make room for the dragged row, even when names wrap to different heights.
  const top = Math.max(rows[first.value]!.offsetTop, Math.min(y - root.getBoundingClientRect().top - state.grab, root.clientHeight - state.height))
  state.offset = top - origin.offsetTop
  let target = state.from
  for (let i = first.value; i < rows.length; i++) {
    const row = rows[i]!
    const middle = row.offsetTop + row.offsetHeight / 2
    if (i < state.from && top < middle) { target = i; break }
    if (i > state.from && top + state.height > middle) target = i
  }
  state.to = target
  const scroll = y < 96 && top > rows[first.value]!.offsetTop ? -12 : y > window.innerHeight - 48 && top + state.height < root.clientHeight ? 12 : 0
  if (scroll) {
    frame = requestAnimationFrame(() => {
      const before = window.scrollY
      window.scrollBy(0, scroll)
      if (window.scrollY !== before) preview(y)
    })
  }
}

function shift(index: number) {
  const state = drag.value
  if (!state) return
  const { from, to, offset, height } = state
  if (index === from) return `translateY(${offset}px)`
  if (index >= to && index < from) return `translateY(${height}px)`
  if (index > from && index <= to) return `translateY(-${height}px)`
}

function cancel() {
  cancelAnimationFrame(frame)
  drag.value = undefined
}

function drop(event: PointerEvent) {
  const state = drag.value
  if (state?.pointer !== event.pointerId) return
  cancel()
  void move(state.from, state.to)
}

onBeforeUnmount(cancel)
</script>

<template>
  <div class="panel min-w-0 self-start p-2">
    <div v-if="sortable" class="text-subtle flex items-center justify-between gap-2 px-2 py-2 text-xs">
      <span>账户列表 · {{ users.length }}</span>
      <span role="status">{{ drag ? `移至第 ${drag.to + 1} 位` : feedback || '拖动手柄排序' }}</span>
    </div>
    <p v-if="failure" class="semantic-error m-1 p-2 text-sm" role="alert">{{ failure }}</p>
    <ol ref="list" class="relative m-0 list-none p-0" :class="{ sorting: drag }">
      <li
        v-for="(user, index) in users" :key="user.id" class="account-row"
        :class="{ moving: drag?.from === index }" :style="{ transform: shift(index) }"
      >
        <span v-if="sortable && user.is_owner" class="grip text-subtle" title="超级管理员固定在首位" aria-label="超级管理员固定在首位">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
            <path d="M6 3h12M8 3v7l-3 4v1h14v-1l-3-4V3M12 15v6" />
          </svg>
        </span>
        <button
          v-else-if="sortable" type="button" class="btn-quiet grip" :aria-label="`调整${user.display_name}的顺序`"
          :aria-disabled="saving" title="拖动排序，或按 ↑ ↓ 移动" aria-keyshortcuts="ArrowUp ArrowDown Home End"
          @keydown.up.prevent="moveByKey($event, index, index - 1)" @keydown.down.prevent="moveByKey($event, index, index + 1)"
          @keydown.home.prevent="moveByKey($event, index, first)" @keydown.end.prevent="moveByKey($event, index, users.length - 1)"
          @keydown.esc="cancel" @pointerdown="start($event, index)"
          @pointermove="drag?.pointer === $event.pointerId && preview($event.clientY)" @pointerup="drop"
          @pointercancel="cancel" @lostpointercapture="cancel"
        >
          <svg width="16" height="20" viewBox="0 0 16 20" fill="currentColor" aria-hidden="true">
            <g v-for="y in [4, 10, 16]" :key="y"><circle cx="5" :cy="y" r="1.6" /><circle cx="11" :cy="y" r="1.6" /></g>
          </svg>
        </button>
        <slot :user="user" />
      </li>
    </ol>
  </div>
</template>

<style scoped>
.account-row { position: relative; display: flex; align-items: center; gap: .25rem; padding: .125rem 0; border-radius: var(--radius-md); }
.grip { display: grid; place-items: center; flex: none; width: 2rem; min-height: 2.75rem; padding: 0; }
button.grip { touch-action: none; cursor: grab; }
button.grip[aria-disabled="true"] { cursor: progress; }
.sorting { user-select: none; }
.moving { z-index: 1; background: var(--surface); box-shadow: 0 0 0 1px var(--accent), var(--shadow-overlay); }
.moving .grip { cursor: grabbing; color: var(--accent); }
@media (prefers-reduced-motion: no-preference) {
  .sorting .account-row:not(.moving) { transition: transform .14s ease-out; }
}
</style>
