<template>
  <div class="panel">
    <div class="panel-head">
      <span>触发器 <span class="hint">Webhook 调用或文件到达时自动触发任务/工作流</span></span>
      <el-button type="primary" @click="openCreate">新建触发器</el-button>
    </div>

    <el-empty v-if="!items.length" description="还没有触发器" />
    <el-table v-else :data="items" v-loading="loading">
      <el-table-column prop="name" label="名称" min-width="140" />
      <el-table-column label="目标" min-width="160">
        <template #default="{ row }">
          <el-tag size="small" effect="plain" style="margin-right: 6px">
            {{ row.task_id ? '任务' : '工作流' }}
          </el-tag>
          {{ row.target_name || `#${row.task_id || row.workflow_id}` }}
        </template>
      </el-table-column>
      <el-table-column label="类型" width="100">
        <template #default="{ row }">
          <el-tag size="small" :type="row.kind === 'webhook' ? 'primary' : 'success'" effect="plain">
            {{ row.kind === 'webhook' ? 'Webhook' : '文件到达' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="入口 / 监听" min-width="260">
        <template #default="{ row }">
          <template v-if="row.kind === 'webhook'">
            <span class="mono muted">{{ row.webhook_url }}</span>
            <el-button link type="primary" style="margin-left: 6px" @click="copyUrl(row)">复制</el-button>
          </template>
          <template v-else>
            <span class="mono muted">{{ row.directory }} / {{ row.pattern }}</span>
          </template>
        </template>
      </el-table-column>
      <el-table-column label="上次触发" width="165">
        <template #default="{ row }">{{ formatTime(row.last_fired_at) }}</template>
      </el-table-column>
      <el-table-column label="结果" min-width="150">
        <template #default="{ row }">
          <span class="muted">{{ row.last_status || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column label="启用" width="80">
        <template #default="{ row }">
          <el-switch :model-value="row.enabled" @change="toggle(row)" />
        </template>
      </el-table-column>
      <el-table-column label="操作" width="140">
        <template #default="{ row }">
          <el-button link type="primary" @click="fireNow(row)">测试触发</el-button>
          <el-button link type="danger" @click="remove(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" title="新建触发器" width="560px">
    <el-form label-width="96px">
      <el-form-item label="名称">
        <el-input v-model="form.name" placeholder="例如：商品文件到达" />
      </el-form-item>
      <el-form-item label="目标类型">
        <el-radio-group v-model="form.target_type">
          <el-radio-button value="task">任务</el-radio-button>
          <el-radio-button
            value="workflow"
            :disabled="form.kind === 'file'"
            :title="form.kind === 'file' ? '文件触发器只能绑定任务' : ''"
          >
            工作流
          </el-radio-button>
        </el-radio-group>
      </el-form-item>
      <el-form-item label="目标">
        <el-select v-if="form.target_type === 'task'" v-model="form.task_id" style="width: 100%">
          <el-option v-for="task in tasks" :key="task.id" :label="`${task.name} #${task.id}`" :value="task.id" />
        </el-select>
        <el-select v-else v-model="form.workflow_id" style="width: 100%">
          <el-option v-for="wf in workflows" :key="wf.id" :label="`${wf.name} #${wf.id}`" :value="wf.id" />
        </el-select>
      </el-form-item>
      <el-form-item label="触发方式">
        <el-radio-group v-model="form.kind">
          <el-radio-button value="webhook">Webhook</el-radio-button>
          <el-radio-button value="file">文件到达</el-radio-button>
        </el-radio-group>
      </el-form-item>

      <template v-if="form.kind === 'file'">
        <el-form-item label="监听目录">
          <el-input v-model="form.directory" placeholder="D:/data/inbox" />
        </el-form-item>
        <el-form-item label="文件通配">
          <el-input v-model="form.pattern" placeholder="*.csv" />
        </el-form-item>
        <el-form-item label="路径参数">
          <el-input v-model="form.param_name" placeholder="file_path" />
          <div class="muted" style="margin-top: 4px">新文件的绝对路径会写入该任务参数</div>
        </el-form-item>
      </template>

      <el-form-item label="静态参数">
        <el-input
          v-model="form.params_text"
          type="textarea"
          :rows="3"
          placeholder='{"keyword": "demo"}（JSON，可留空）'
        />
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">创建</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime } from '../api'

const items = ref([])
const tasks = ref([])
const workflows = ref([])
const loading = ref(false)
const saving = ref(false)
const dialogVisible = ref(false)

const form = reactive({
  name: '',
  target_type: 'task',
  task_id: null,
  workflow_id: null,
  kind: 'webhook',
  directory: '',
  pattern: '*.csv',
  param_name: 'file_path',
  params_text: '',
})

async function load() {
  loading.value = true
  try {
    items.value = await api.triggers.list()
  } finally {
    loading.value = false
  }
}

async function loadMeta() {
  const [taskData, workflowData] = await Promise.all([
    api.tasks.list({ limit: 200 }),
    api.workflows.list(),
  ])
  tasks.value = taskData.items
  workflows.value = workflowData
}

function openCreate() {
  Object.assign(form, {
    name: '',
    target_type: 'task',
    task_id: tasks.value[0]?.id ?? null,
    workflow_id: null,
    kind: 'webhook',
    directory: '',
    pattern: '*.csv',
    param_name: 'file_path',
    params_text: '',
  })
  dialogVisible.value = true
}

async function save() {
  if (!form.name.trim()) return ElMessage.warning('请填写名称')
  const targetId = form.target_type === 'task' ? form.task_id : form.workflow_id
  if (!targetId) return ElMessage.warning('请选择目标')

  let params = {}
  if (form.params_text.trim()) {
    try {
      params = JSON.parse(form.params_text)
    } catch {
      return ElMessage.warning('静态参数不是合法 JSON')
    }
    if (params === null || typeof params !== 'object' || Array.isArray(params)) {
      return ElMessage.warning('静态参数必须是 JSON 对象，例如 {"keyword": "demo"}')
    }
  }

  if (form.kind === 'file' && !form.directory.trim()) {
    return ElMessage.warning('请填写监听目录')
  }
  if (form.kind === 'file' && form.target_type !== 'task') {
    return ElMessage.warning('文件触发器只能绑定任务')
  }

  saving.value = true
  try {
    await api.triggers.create({
      name: form.name,
      task_id: form.target_type === 'task' ? form.task_id : null,
      workflow_id: form.target_type === 'workflow' ? form.workflow_id : null,
      kind: form.kind,
      directory: form.kind === 'file' ? form.directory : null,
      pattern: form.pattern || '*',
      param_name: form.param_name || 'file_path',
      params,
    })
    dialogVisible.value = false
    ElMessage.success('触发器已创建')
    await load()
  } finally {
    saving.value = false
  }
}

async function fireNow(row) {
  const result = await api.triggers.fire(row.id)
  ElMessage.success(result.batch_id ? `已触发批次 #${result.batch_id}` : `已触发运行 #${result.run_id}`)
  await load()
}

async function toggle(row) {
  await api.triggers.update(row.id, { enabled: !row.enabled })
  await load()
}

async function copyUrl(row) {
  const url = `${location.origin}${row.webhook_url}`
  try {
    await navigator.clipboard.writeText(url)
    ElMessage.success('已复制 Webhook 地址')
  } catch {
    ElMessage.info(url)
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(`确认删除触发器「${row.name}」？`, '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.triggers.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(async () => {
  await Promise.all([load(), loadMeta()])
})
</script>