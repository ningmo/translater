<template>
  <div v-if="computedRows.length" class="gantt">
    <div class="gantt-head">
      <span class="mono">{{ formatTime(startTime) }}</span>
      <span class="muted">总耗时 {{ durationLabel }}</span>
      <span class="mono">{{ formatTime(endTime) }}</span>
    </div>
    <div class="gantt-body">
      <div v-for="row in computedRows" :key="row.key" class="gantt-row">
        <div class="gantt-label">
          <span class="gantt-title">{{ row.label }}</span>
          <span class="muted gantt-sub">{{ row.sublabel || '-' }}</span>
        </div>
        <div class="gantt-track">
          <el-tooltip :content="row.tip" placement="top" :show-after="200">
            <div
              class="gantt-bar"
              :class="`status-${row.status}`"
              :style="{ left: row.left + '%', width: row.width + '%' }"
            >
              <span v-if="row.width > 14" class="gantt-bar-text">{{ row.records }} 条</span>
            </div>
          </el-tooltip>
        </div>
      </div>
    </div>
  </div>
  <el-empty v-else description="暂无执行记录" :image-size="56" />
</template>

<script setup>
import { computed } from 'vue'
import { formatTime, STATUS_LABELS } from '../api'

const props = defineProps({
  rows: { type: Array, default: () => [] },
  start: { type: [String, Date, null], default: null },
  end: { type: [String, Date, null], default: null },
})

function toDate(value) {
  if (!value) return null
  if (value instanceof Date) return value
  const text = String(value)
  const date = new Date(text.endsWith('Z') || /[+-]\d{2}:\d{2}$/.test(text) ? text : `${text}Z`)
  return Number.isNaN(date.getTime()) ? null : date
}

function durationText(ms) {
  if (ms < 1000) return `${Math.max(0, Math.round(ms))}ms`
  const seconds = ms / 1000
  if (seconds < 60) return `${seconds.toFixed(1)}s`
  const minutes = Math.floor(seconds / 60)
  return `${minutes}m ${Math.round(seconds % 60)}s`
}

const startTime = computed(() => {
  if (props.start) return props.start
  const starts = props.rows.map((row) => toDate(row.start)).filter(Boolean)
  return starts.length ? new Date(Math.min(...starts.map((d) => d.getTime()))) : null
})

const endTime = computed(() => {
  if (props.end) return props.end
  const ends = props.rows.map((row) => toDate(row.end)).filter(Boolean)
  return ends.length ? new Date(Math.max(...ends.map((d) => d.getTime()))) : null
})

const durationLabel = computed(() => {
  const start = toDate(startTime.value)
  const end = toDate(endTime.value)
  if (!start || !end) return '-'
  return durationText(Math.max(0, end.getTime() - start.getTime()))
})

const computedRows = computed(() => {
  const start = toDate(startTime.value)
  const end = toDate(endTime.value)
  if (!props.rows.length) return []
  const now = new Date()
  const min = start ? start.getTime() : Math.min(...props.rows.map((r) => toDate(r.start)?.getTime() || now.getTime()))
  const max = end ? end.getTime() : Math.max(min + 1000, ...props.rows.map((r) => toDate(r.end)?.getTime() || now.getTime()))
  const span = Math.max(1, max - min)

  return props.rows.map((row) => {
    const rowStart = toDate(row.start)
    const rowEnd = toDate(row.end) || (row.status === 'running' ? now : rowStart)
    const left = rowStart ? Math.max(0, ((rowStart.getTime() - min) / span) * 100) : 0
    const width = rowStart && rowEnd ? Math.max(0.6, ((rowEnd.getTime() - rowStart.getTime()) / span) * 100) : 0.6
    const label = STATUS_LABELS[row.status] || row.status
    const tip = `${row.label} · ${label}` +
      (row.sublabel ? ` · ${row.sublabel}` : '') +
      (rowStart ? ` · 开始 ${formatTime(rowStart)}` : '') +
      (rowEnd ? ` · 结束 ${formatTime(rowEnd)}` : '') +
      (row.records !== undefined ? ` · ${row.records} 条` : '')
    return {
      ...row,
      left: Math.min(99.4, left),
      width: Math.min(100 - Math.min(99.4, left), width),
      tip,
    }
  })
})
</script>

<style scoped>
.gantt {
  border: 1px solid var(--line);
  border-radius: 10px;
  padding: 12px 14px;
  background: #fbfcfe;
}
.gantt-head {
  display: flex;
  justify-content: space-between;
  font-size: 12px;
  color: var(--muted);
  padding-bottom: 8px;
  border-bottom: 1px dashed var(--line);
  margin-bottom: 8px;
}
.gantt-row {
  display: flex;
  align-items: center;
  gap: 10px;
  height: 34px;
}
.gantt-label {
  width: 210px;
  flex: 0 0 210px;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
  font-size: 12px;
}
.gantt-title {
  margin-right: 6px;
}
.gantt-sub {
  font-size: 11px;
}
.gantt-track {
  position: relative;
  flex: 1;
  height: 18px;
  background: repeating-linear-gradient(
    90deg,
    rgba(148, 163, 184, 0.12) 0,
    rgba(148, 163, 184, 0.12) 1px,
    transparent 1px,
    transparent 10%
  );
  border-radius: 4px;
}
.gantt-bar {
  position: absolute;
  top: 2px;
  height: 14px;
  border-radius: 4px;
  display: flex;
  align-items: center;
  overflow: hidden;
  cursor: default;
}
.gantt-bar-text {
  font-size: 10px;
  color: #fff;
  padding-left: 5px;
  white-space: nowrap;
}
.status-success { background: #22c55e; }
.status-partial { background: #f59e0b; }
.status-failed { background: #ef4444; }
.status-running { background: #4f46e5; }
.status-cancelled { background: #94a3b8; }
.status-split { background: #0ea5e9; }
.status-skipped { background: #cbd5e1; }
.status-blocked { background: #64748b; }
.status-retry_wait { background: #a855f7; }
</style>