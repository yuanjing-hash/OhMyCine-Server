<script setup lang="ts">
import { computed } from 'vue'
import { executionStatusLabel, filterReasonRows, followWaitingLabel, type ExecutionLogEntry, type ExecutionSummary } from '@/execution-logs'
import { followRunExplanation } from '@/follow-run-outcome'

const props = defineProps<{ summary: ExecutionSummary; nextCheck?: string; events?: ExecutionLogEntry[]; compact?: boolean }>()
const explanation = computed(() => followRunExplanation(props.summary, props.events))
const filterRows = computed(() => filterReasonRows(props.summary.filter_summary))
const waiting = computed(() => followWaitingLabel(props.summary))
const scheduled = computed(() => props.nextCheck && (waiting.value || props.summary.status === 'no_match'))
const headline = computed(() => {
  const run = props.summary
  if (run.status === 'completed') return '本轮已播剧集均已入库'
  if (explanation.value.held) return '缺集已有任务在处理'
  if (run.error_code === 'follow_submit_partial') return '部分下载已提交，其余提交失败'
  if (run.error_code === 'follow_candidate_budget' && run.status === 'failed' && scheduled.value) return '本轮未提交下载，等待下次追更'
  return waiting.value || executionStatusLabel(run.status)
})
const showMessage = computed(() => props.summary.error_message &&
  !(props.summary.error_code === 'follow_candidate_budget' && explanation.value.progress))
const failed = computed(() => !waiting.value && (props.summary.status === 'failed' || !!props.summary.error_code))
</script>

<template>
  <div class="follow-outcome">
    <strong class="execution-summary__outcome" :class="{ 'semantic-danger-text': failed }">{{ headline }}</strong>
    <p v-if="scheduled && nextCheck" class="follow-outcome__next" role="status">
      <template v-if="summary.error_code === 'follow_coverage_unknown'">订阅将按计划复查，</template>下次自动检查 <time :datetime="nextCheck">{{ new Date(nextCheck).toLocaleString('zh-CN') }}</time>
    </p>
    <p v-if="explanation.progress" class="text-muted">{{ explanation.progress }}</p>
    <p v-if="compact && explanation.reasons.length" class="text-muted">{{ explanation.reasons.join('，') }}。</p>
    <ul v-else-if="explanation.reasons.length" aria-label="未提交原因">
      <li v-for="reason in explanation.reasons" :key="reason">{{ reason }}</li>
    </ul>
    <p v-if="showMessage" :class="failed ? 'semantic-danger-text' : 'text-muted'"><template v-if="!compact && !scheduled && waiting">当时的记录 · </template>{{ summary.error_message }}</p>
    <details v-if="!compact && filterRows.length" class="text-muted text-xs">
      <summary class="cursor-pointer">查看筛选和检查统计</summary>
      <p v-if="summary.filter_summary?.candidate_checks_deferred">检查中断的资源同时计入已开始和延后检查。</p>
      <ul class="follow-outcome__counts" aria-label="筛选与跳过原因">
        <li v-for="row in filterRows" :key="row.code">{{ row.label }} <b>{{ row.count }}</b></li>
      </ul>
    </details>
  </div>
</template>

<style scoped>
.follow-outcome { display: grid; gap: .35rem; font-size: .875rem; line-height: 1.55; overflow-wrap: anywhere; }
.follow-outcome strong { font-size: 1rem; }
.follow-outcome p, .follow-outcome ul { margin: 0; }
.follow-outcome ul { color: var(--text-muted); padding-left: 1.2rem; list-style: disc; }
.follow-outcome li::marker { color: var(--text-subtle); }
.follow-outcome ul.follow-outcome__counts { display: flex; flex-wrap: wrap; gap: .25rem 1rem; margin-top: .4rem; list-style: none; padding: 0; }
.follow-outcome__next { color: var(--accent); font-weight: 600; }
</style>
