<template>
  <div class="panel">
    <div class="panel-head">
      <span>定时调度 <span class="hint">Cron / 固定间隔 / 一次性触发，自动防重入</span></span>
      <el-button type="primary" @click="openCreate">新建调度</el-button>
    </div>

    <el-empty v-if="!items.length" description="还没有调度" />
    <el-table v-else :data="items" v-loading="loading">
      <el-table-column label="对象" min-width="180">
        <template #default="{ row }">
          <el-tag size="small" effect="plain" style="margin-right: 6px">{{ row.task_id ? '任务' : '工作流' }}</el-tag>
          {{ row.target_name || `#${row.task_id || row.workflow_id}` }}
        </template>
      </el-table-column>
      <el-table-column label="类型" width="110">
        <template #default="{ row }">
          {{ row.kind === 'cron' ? 'Cron' : row.kind === 'interval' ? '间隔' : '一次性' }}
        </template>
      </el-table-column>
      <el-table-column prop="expr" label="表达式" min-width="150">
        <template #default="{ row }">
          <span class="mono">{{ row.expr }}</span>
          <span v-if="row.kind === 'interval'" class="muted"> 秒</span>
        </template>
      </el-table-column>
      <el-table-column label="下次运行" width="170">
        <template #default="{ row }">
          <span :class="{ muted: !row.enabled }">{{ formatTime(row.next_run_at) }}</span>
        </template>
      </el-table-column>
      <el-table-column label="上次运行" width="170">
        <template #default="{ row }">{{ formatTime(row.last_run_at) }}</template>
      </el-table-column>
      <el-table-column label="上次结果" min-width="180">
        <template #default="{ row }">
          <span class="muted">{{ row.last_status || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column label="状态" width="90">
        <template #default="{ row }">
          <el-tag :type="row.enabled ? 'success' : 'info'" size="small" effect="plain">
            {{ row.enabled ? '启用' : '停用' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="操作" width="200" fixed="right">
        <template #default="{ row }">
          <el-button
            link
            type="primary"
            :disabled="!row.enabled"
            :title="row.enabled ? '' : '调度已停用，先启用后再触发'"
            @click="triggerNow(row)"
          >
            立即运行
          </el-button>
          <el-button link @click="toggle(row)">{{ row.enabled ? '停用' : '启用' }}</el-button>
          <el-button link type="danger" @click="remove(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" title="新建调度" width="520px">
    <el-form :model="form" label-width="104px">
      <el-form-item label="对象类型">
        <el-radio-group v-model="form.target_type">
          <el-radio-button value="task">任务</el-radio-button>
          <el-radio-button value="workflow">工作流</el-radio-button>
        </el-radio-group>
      </el-form-item>
      <el-form-item label="调度对象">
        <el-select v-if="form.target_type === 'task'" v-model="form.task_id" style="width: 100%">
          <el-option v-for="task in tasks" :key="task.id" :label="`${task.name} #${task.id}`" :value="task.id" />
        </el-select>
        <el-select v-else v-model="form.workflow_id" style="width: 100%">
          <el-option v-for="wf in workflows" :key="wf.id" :label="`${wf.name} #${wf.id}`" :value="wf.id" />
        </el-select>
      </el-form-item>
      <el-form-item label="类型">
        <el-radio-group v-model="form.kind">
          <el-radio-button value="cron">Cron</el-radio-button>
          <el-radio-button value="interval">固定间隔</el-radio-button>
          <el-radio-button value="once">一次性</el-radio-button>
        </el-radio-group>
      </el-form-item>
      <el-form-item :label="exprLabel">
        <el-input v-model="form.expr" :placeholder="exprPlaceholder" />
        <div v-if="form.kind === 'cron' && form.expr" class="muted" style="margin-top: 4px">
          {{ cronHint || '示例：0 9 * * *（每天 9 点）、*/30 * * * *（每 30 分钟）' }}
        </div>
      </el-form-item>
      <el-form-item label="防重入">
        <el-switch v-model="form.skip_if_running" />
        <span class="muted" style="margin-left: 8px">上一批未结束时跳过本次触发</span>
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="preview" :loading="previewing">预览下次运行</el-button>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">保存</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime } from '../api'

const items = ref([])
const tasks = ref([])
const workflows = ref([])
const loading = ref(false)
const saving = ref(false)
const previewing = ref(false)
const cronHint = ref('')
const dialogVisible = ref(false)

const form = reactive({
  target_type: 'task',
  task_id: null,
  workflow_id: null,
  kind: 'interval',
  expr: '600',
  skip_if_running: true,
})

const exprLabel = computed(() =>
  form.kind === 'cron' ? 'Cron 表达式' : form.kind === 'interval' ? '间隔（秒）' : '运行时间',
)

const exprPlaceholder = computed(() =>
  form.kind === 'cron' ? '0 9 * * *' : form.kind === 'interval' ? '600' : '2026-12-08T09:30:00',
)

async function load() {
  loading.value = true
  try {
    items.value = await api.schedules.list()
  } finally {
    loading.value = false
  }
}

async function loadTasks() {
  const [taskData, workflowData] = await Promise.all([
    api.tasks.list({ limit: 200 }),
    api.workflows.list(),
  ])
  tasks.value = taskData.items
  workflows.value = workflowData
}

function openCreate() {
  Object.assign(form, {
    target_type: 'task',
    task_id: tasks.value[0]?.id ?? null,
    workflow_id: null,
    kind: 'interval',
    expr: '600',
    skip_if_running: true,
  })
  cronHint.value = ''
  dialogVisible.value = true
}

async function preview() {
  previewing.value = true
  try {
    const result = await api.schedules.preview({ kind: form.kind, expr: form.expr })
    if (result.next_run_at) {
      cronHint.value = `下次运行：${formatTime(result.next_run_at)}`
    } else {
      cronHint.value = ''
    }
    if (result.upcoming?.length) {
      ElMessage.info(`接下来 3 次：${result.upcoming.map((item) => formatTime(item)).join(' / ')}`)
    }
  } finally {
    previewing.value = false
  }
}

async function save() {
  const payload = {
    kind: form.kind,
    expr: form.expr,
    skip_if_running: form.skip_if_running,
    task_id: form.target_type === 'task' ? form.task_id : null,
    workflow_id: form.target_type === 'workflow' ? form.workflow_id : null,
  }
  if (!payload.task_id && !payload.workflow_id) {
    return ElMessage.warning(form.target_type === 'task' ? '请选择任务' : '请选择工作流')
  }
  if (form.kind === 'once' && !form.expr.trim()) {
    return ElMessage.warning('请填写一次性调度的运行时间（ISO 格式，如 2026-12-08T09:30:00）')
  }
  saving.value = true
  try {
    await api.schedules.create(payload)
    dialogVisible.value = false
    ElMessage.success('调度已创建')
    await load()
  } finally {
    saving.value = false
  }
}

async function triggerNow(row) {
  await api.schedules.trigger(row.id)
  ElMessage.success('已加入触发队列')
  setTimeout(load, 1200)
}

async function toggle(row) {
  await api.schedules.update(row.id, { enabled: !row.enabled })
  await load()
}

async function remove(row) {
  try {
    await ElMessageBox.confirm('确认删除该调度？', '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.schedules.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(async () => {
  await Promise.all([load(), loadTasks()])
})
</script>