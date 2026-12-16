<template>
  <div class="panel">
    <div class="panel-head">
      <span>批次记录 <span class="hint">每次运行任务生成一个批次，可暂停/恢复/重跑</span></span>
      <el-button @click="load" :loading="loading">刷新</el-button>
    </div>

    <div class="toolbar">
      <el-select v-model="filters.task_id" placeholder="全部任务" clearable style="width: 220px" @change="load">
        <el-option v-for="task in tasks" :key="task.id" :label="`${task.name} #${task.id}`" :value="task.id" />
      </el-select>
      <el-select v-model="filters.status" placeholder="全部状态" clearable style="width: 150px" @change="load">
        <el-option v-for="(label, key) in STATUS_LABELS" :key="key" :label="label" :value="key" />
      </el-select>
      <span class="spacer" />
      <span class="muted">共 {{ total }} 个批次</span>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column label="#" prop="id" width="80" />
      <el-table-column prop="task_name" label="任务" min-width="170" />
      <el-table-column label="状态" width="110">
        <template #default="{ row }">
          <el-tag size="small" :type="STATUS_TYPES[row.status] || 'info'" effect="plain">
            {{ STATUS_LABELS[row.status] || row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="分片进度" width="140">
        <template #default="{ row }">
          <span class="mono">{{ row.done_shards }}/{{ row.total_shards }}</span>
          <span v-if="row.failed_shards" class="muted">（失败 {{ row.failed_shards }}）</span>
        </template>
      </el-table-column>
      <el-table-column label="记录数" width="110">
        <template #default="{ row }">{{ row.record_count }}</template>
      </el-table-column>
      <el-table-column label="触发" width="90">
        <template #default="{ row }">{{ row.trigger_kind === 'manual' ? '手动' : row.trigger_kind }}</template>
      </el-table-column>
      <el-table-column label="开始时间" width="165">
        <template #default="{ row }">{{ formatTime(row.started_at) }}</template>
      </el-table-column>
      <el-table-column label="结束时间" width="165">
        <template #default="{ row }">{{ formatTime(row.finished_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="80">
        <template #default="{ row }">
          <el-button link type="primary" @click="openDetail(row)">详情</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="detailVisible" :title="`批次 #${detail?.id ?? ''}`" width="920px" top="5vh">
    <template v-if="detail">
      <div class="stat-row">
        <div class="stat">
          <div class="label">状态</div>
          <div class="value">
            <el-tag :type="STATUS_TYPES[detail.status] || 'info'" effect="plain">
              {{ STATUS_LABELS[detail.status] || detail.status }}
            </el-tag>
          </div>
        </div>
        <div class="stat">
          <div class="label">记录数{{ live ? '（实时）' : '' }}</div>
          <div class="value">{{ detail.record_count }}</div>
        </div>
        <div class="stat">
          <div class="label">分片</div>
          <div class="value">{{ detail.done_shards }} / {{ detail.total_shards }}</div>
        </div>
        <div class="stat">
          <div class="label">失败分片</div>
          <div class="value">{{ detail.failed_shards }}</div>
        </div>
        <div class="stat">
          <div class="label">开始</div>
          <div class="value" style="font-size: 13px">{{ formatTime(detail.started_at) }}</div>
        </div>
        <div class="stat">
          <div class="label">结束</div>
          <div class="value" style="font-size: 13px">{{ formatTime(detail.finished_at) }}</div>
        </div>
      </div>

      <div class="muted" style="margin: -6px 0 12px">
        拆分明细：{{ detail.split_info?.mode === 'count' ? '按总数（count）' : detail.split_info?.mode === 'static' ? '静态拆分' : '未拆分' }}
        · 上限 {{ detail.split_info?.limit ?? '-' }}
        · 探测 {{ detail.split_info?.probes ?? 0 }} 次
        <span v-if="detail.split_info?.truncated" style="color: var(--el-color-warning)">· 有分片未能继续拆分</span>
        <span v-if="detail.split_info?.dynamic_splits">· 运行时再拆分 {{ detail.split_info.dynamic_splits }} 次</span>
      </div>

      <div class="toolbar">
        <el-button v-if="detail.status === 'running'" @click="act('pause')">暂停</el-button>
        <el-button v-if="detail.status === 'paused'" type="primary" @click="act('resume')">恢复</el-button>
        <el-button v-if="['running', 'paused', 'pending'].includes(detail.status)" type="danger" plain @click="act('cancel')">
          取消
        </el-button>
        <el-button v-if="['failed', 'partial', 'cancelled'].includes(detail.status)" @click="act('retryFailed')">
          重跑失败分片
        </el-button>
        <el-button @click="openPreview">数据预览</el-button>
        <el-button
          v-if="['success', 'partial', 'failed', 'cancelled'].includes(detail.status)"
          @click="replayBatch"
        >
          回放
        </el-button>
        <el-dropdown @command="exportAs">
          <el-button type="primary" plain>
            导出数据<el-icon style="margin-left: 4px"><ArrowDown /></el-icon>
          </el-button>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item command="csv">CSV</el-dropdown-item>
              <el-dropdown-item command="xlsx">Excel</el-dropdown-item>
              <el-dropdown-item command="jsonl">JSONL</el-dropdown-item>
              <el-dropdown-item command="parquet">Parquet</el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
        <span class="spacer" />
        <span class="muted">批次参数：<span class="mono">{{ shortJson(detail.params_snapshot) }}</span></span>
      </div>

      <div class="section-title" style="margin-top: 16px">执行时间线</div>
      <Gantt :rows="timelineRows" :start="timelineStart" :end="timelineEnd" />

      <el-table
        :data="shardTree"
        size="small"
        row-key="id"
        default-expand-all
        :tree-props="{ children: 'children' }"
        style="margin-top: 12px"
      >
        <el-table-column prop="id" label="分片" width="70" />
        <el-table-column label="层级" width="70">
          <template #default="{ row }">{{ row.split_level }}</template>
        </el-table-column>
        <el-table-column label="拆分条件" min-width="190" show-overflow-tooltip>
          <template #default="{ row }">
            <span class="mono">{{ shortJson(row.condition) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="状态" width="110">
          <template #default="{ row }">
            <el-tag size="small" :type="STATUS_TYPES[row.status] || 'info'" effect="plain">
              {{ STATUS_LABELS[row.status] || row.status }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="尝试" prop="attempt" width="70" />
        <el-table-column label="记录数" prop="record_count" width="90" />
        <el-table-column label="断点" width="170">
          <template #default="{ row }">
            <span class="mono">{{ shortJson(row.checkpoint) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="Worker" width="120">
          <template #default="{ row }">{{ row.worker_id || '-' }}</template>
        </el-table-column>
        <el-table-column label="错误" min-width="180" show-overflow-tooltip>
          <template #default="{ row }">
            <span class="muted">{{ row.error_message || '-' }}</span>
          </template>
        </el-table-column>
        <el-table-column label="操作" width="80">
          <template #default="{ row }">
            <el-button link type="primary" @click="openAttempts(row)">尝试记录</el-button>
          </template>
        </el-table-column>
      </el-table>
    </template>
  </el-dialog>

  <el-dialog v-model="attemptsVisible" :title="`分片 #${attemptsShard?.id} 尝试记录`" width="720px">
    <el-table :data="attempts" size="small">
      <el-table-column prop="attempt_no" label="第几次" width="80" />
      <el-table-column label="状态" width="100">
        <template #default="{ row }">
          <el-tag size="small" :type="STATUS_TYPES[row.status] || 'info'" effect="plain">
            {{ STATUS_LABELS[row.status] || row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="records" label="记录数" width="90" />
      <el-table-column prop="worker_id" label="Worker" width="120" />
      <el-table-column label="开始" width="165">
        <template #default="{ row }">{{ formatTime(row.started_at) }}</template>
      </el-table-column>
      <el-table-column label="日志" width="90">
        <template #default="{ row }">
          <el-button link type="primary" @click="openLog(row)">查看日志</el-button>
        </template>
      </el-table-column>
      <el-table-column label="错误" min-width="200">
        <template #default="{ row }">
          <el-popover v-if="row.error_trace" placement="left" width="520" trigger="click">
            <pre class="mono" style="max-height: 320px; overflow: auto; white-space: pre-wrap">{{ row.error_trace }}</pre>
            <template #reference>
              <el-button link type="danger">查看堆栈</el-button>
            </template>
          </el-popover>
          <span v-else class="muted">-</span>
        </template>
      </el-table-column>
    </el-table>
  </el-dialog>

  <el-dialog v-model="logVisible" title="执行日志" width="860px">
    <div v-loading="logLoading">
      <pre class="mono" style="max-height: 540px; overflow: auto; white-space: pre-wrap">{{ logText }}</pre>
    </div>
  </el-dialog>

  <el-dialog v-model="previewVisible" title="数据预览" width="880px">
    <div v-loading="previewLoading">
      <template v-if="previewData">
        <div class="muted" style="margin-bottom: 8px">
          表 <span class="mono">{{ previewData.table }}</span> · 本批次共 {{ previewData.total ?? previewData.rows.length }} 条，显示前 {{ previewData.rows.length }} 条
        </div>
        <el-table :data="previewData.rows" size="small" max-height="420">
          <el-table-column
            v-for="column in previewData.columns"
            :key="column"
            :prop="column"
            :label="column"
            min-width="120"
            show-overflow-tooltip
          />
        </el-table>
      </template>
    </div>
  </el-dialog>
</template>

<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { ArrowDown } from '@element-plus/icons-vue'
import { api, downloadFile, formatTime, STATUS_LABELS, STATUS_TYPES, subscribeEvents } from '../api'
import Gantt from '../components/Gantt.vue'

const route = useRoute()
const items = ref([])
const total = ref(0)
const tasks = ref([])
const loading = ref(false)
const filters = reactive({
  task_id: route.query.task_id ? Number(route.query.task_id) : null,
  status: '',
})

const detailVisible = ref(false)
const detail = ref(null)
const attemptsVisible = ref(false)
const attemptsShard = ref(null)
const attempts = ref([])
const previewVisible = ref(false)
const previewData = ref(null)
const previewLoading = ref(false)
const logVisible = ref(false)
const logLoading = ref(false)
const logText = ref('')
const live = ref(false)
const timelineRows = ref([])
const timelineStart = ref(null)
const timelineEnd = ref(null)
let eventSource = null

const shardTree = computed(() => {
  const shards = detail.value?.shards || []
  const nodes = new Map(shards.map((shard) => [shard.id, { ...shard, children: [] }]))
  const roots = []
  for (const node of nodes.values()) {
    if (node.parent_shard_id && nodes.has(node.parent_shard_id)) {
      nodes.get(node.parent_shard_id).children.push(node)
    } else {
      roots.push(node)
    }
  }
  return roots
})

let timer = null

function shortJson(value) {
  if (!value || !Object.keys(value).length) return '-'
  const text = JSON.stringify(value)
  return text.length > 40 ? `${text.slice(0, 40)}…` : text
}

async function load() {
  loading.value = true
  try {
    const data = await api.batches.list({
      task_id: filters.task_id || undefined,
      status: filters.status || undefined,
      limit: 100,
    })
    items.value = data.items
    total.value = data.total
  } finally {
    loading.value = false
  }
}

async function loadTasks() {
  const data = await api.tasks.list({ limit: 200 })
  tasks.value = data.items
}

async function refreshDetail(id) {
  detail.value = await api.batches.get(id)
  await loadTimeline(id)
}

async function loadTimeline(id) {
  try {
    const data = await api.batches.timeline(id)
    timelineRows.value = data.rows || []
    timelineStart.value = data.start
    timelineEnd.value = data.end
  } catch {
    timelineRows.value = []
  }
}

async function openDetail(row) {
  detailVisible.value = true
  detail.value = null
  await refreshDetail(row.id)
  startTimer()
  subscribe(row.id)
}

function subscribe(batchId) {
  unsubscribe()
  eventSource = subscribeEvents(batchId, {
    onopen: () => {
      live.value = true
    },
    onmessage: handleEvent,
    onerror: () => {
      live.value = false
    },
  })
}

function handleEvent(message) {
  let event
  try {
    event = JSON.parse(message.data)
  } catch {
    return
  }
  if (event.type === 'progress' && detail.value) {
    const shard = findShard(detail.value, event.shard_id)
    if (shard) shard.record_count = event.data.done
    if (detail.value) detail.value.record_count = Math.max(detail.value.record_count || 0, sumRecords(detail.value))
    if (detailVisible.value) refreshSoft()
  } else if (event.type === 'shard' && detail.value) {
    const shard = findShard(detail.value, event.shard_id)
    if (shard) shard.status = event.data.status
    refreshSoft()
  } else if (event.type === 'batch' && detail.value) {
    detail.value.status = event.data.status
    detail.value.record_count = event.data.record_count
    if (!['pending', 'running', 'paused', 'retry_wait', 'splitting'].includes(event.data.status)) {
      unsubscribe()
      stopTimer()
    }
  }
}

function findShard(root, shardId) {
  if (!root?.shards) return null
  for (const shard of root.shards) {
    if (shard.id === shardId) return shard
    if (shard.children) {
      const child = shard.children.find((item) => item.id === shardId)
      if (child) return child
    }
  }
  return null
}

function sumRecords(root) {
  // 直接基于扁平数组累加：'split' 状态分片只是壳（记录数落在子分片上），
  // 非 split 分片（含任意深度动态拆分产物）全部计入，不会重复计数
  let total = 0
  for (const shard of root.shards || []) {
    if (shard.status !== 'split') total += shard.record_count || 0
  }
  return total
}

let refreshTimer = null
function refreshSoft() {
  if (refreshTimer) return
  refreshTimer = setTimeout(async () => {
    refreshTimer = null
    if (detailVisible.value && detail.value) {
      const id = detail.value.id
      try {
        detail.value = await api.batches.get(id)
        await loadTimeline(id)
      } catch {
        /* 批次可能已被删除 */
      }
    }
  }, 800)
}

function unsubscribe() {
  if (eventSource) {
    eventSource.close()
    eventSource = null
  }
  live.value = false
}

function startTimer() {
  stopTimer()
  timer = setInterval(async () => {
    if (!detailVisible.value || !detail.value) return
    await refreshDetail(detail.value.id)
    if (!['pending', 'running', 'paused', 'retry_wait', 'splitting'].includes(detail.value.status)) {
      stopTimer()
      unsubscribe()
    }
    await load()
  }, 2500)
}

function stopTimer() {
  if (timer) clearInterval(timer)
  timer = null
}

async function act(action) {
  const id = detail.value.id
  if (action === 'pause') await api.batches.pause(id)
  else if (action === 'resume') await api.batches.resume(id)
  else if (action === 'cancel') await api.batches.cancel(id)
  else if (action === 'retryFailed') await api.batches.retryFailed(id)
  ElMessage.success('操作已提交')
  await refreshDetail(id)
  await load()
  startTimer()
}

async function openAttempts(shard) {
  attemptsShard.value = shard
  attemptsVisible.value = true
  attempts.value = await api.batches.attempts(shard.id)
}

async function replayBatch() {
  const created = await api.batches.replay(detail.value.id)
  ElMessage.success(`已创建回放批次 #${created.id}`)
  await load()
  detail.value = await api.batches.get(created.id)
  await loadTimeline(created.id)
  startTimer()
  subscribe(created.id)
}

async function openLog(attempt) {
  logVisible.value = true
  logLoading.value = true
  logText.value = ''
  try {
    logText.value = await api.batches.attemptLog(attempt.id)
  } catch {
    logText.value = '日志读取失败'
  } finally {
    logLoading.value = false
  }
}

async function openPreview() {
  previewVisible.value = true
  previewLoading.value = true
  previewData.value = null
  try {
    previewData.value = await api.batches.preview(detail.value.id, { limit: 50 })
  } finally {
    previewLoading.value = false
  }
}

onMounted(async () => {
  await Promise.all([load(), loadTasks()])
})

// 关闭详情弹窗时立即停止轮询与 SSE，避免后台空转
watch(detailVisible, (visible) => {
  if (!visible) {
    stopTimer()
    unsubscribe()
    detail.value = null
  }
})

async function exportAs(format) {
  const batchId = detail.value.id
  const message = ElMessage({ message: `正在导出 ${format.toUpperCase()}…`, type: 'info', duration: 0 })
  try {
    let job = await api.exports.create({ format, batch_id: batchId, wait: false })
    const deadline = Date.now() + 10 * 60 * 1000
    while (!['success', 'failed'].includes(job.status) && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 1500))
      job = await api.exports.get(job.id)
    }
    message.close()
    if (job.status !== 'success') {
      ElMessage.error(job.error || '导出失败')
      return
    }
    await downloadFile(job.download_url, `${batchId}.${format}`)
    ElMessage.success(`已导出 ${job.rows} 行`)
  } catch (error) {
    message.close()
    ElMessage.error(error?.message || '导出失败')
  }
}

onBeforeUnmount(() => {
  stopTimer()
  unsubscribe()
})
</script>