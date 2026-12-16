<template>
  <div class="panel">
    <div class="panel-head">
      <span>工作流 <span class="hint">抓取 → 转换，节点由任务批次串联</span></span>
      <el-button type="primary" @click="openCreate">新建工作流</el-button>
    </div>

    <el-empty v-if="!items.length" description="还没有工作流" />
    <el-table v-else :data="items" v-loading="loading">
      <el-table-column prop="name" label="名称" min-width="160" />
      <el-table-column label="节点" min-width="260">
        <template #default="{ row }">
          <div class="tag-list">
            <el-tag v-for="node in row.dag?.nodes || []" :key="node.id" size="small" effect="plain">
              {{ node.alias || node.id }}
            </el-tag>
          </div>
        </template>
      </el-table-column>
      <el-table-column prop="node_count" label="节点数" width="90" />
      <el-table-column label="状态" width="90">
        <template #default="{ row }">
          <el-tag :type="row.enabled ? 'success' : 'info'" size="small" effect="plain">
            {{ row.enabled ? '启用' : '停用' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="创建时间" width="165">
        <template #default="{ row }">{{ formatTime(row.created_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="240" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" @click="runWorkflow(row)">运行</el-button>
          <el-button link @click="openRuns(row)">运行记录</el-button>
          <el-button link @click="openEdit(row)">编辑</el-button>
          <el-button link type="danger" @click="removeWorkflow(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" :title="editing ? '编辑工作流' : '新建工作流'" width="780px" top="5vh">
    <el-form label-width="92px">
      <div class="form-grid">
        <el-form-item label="名称">
          <el-input v-model="form.name" placeholder="例如：商品抓取清洗" />
        </el-form-item>
        <el-form-item label="分组">
          <el-tree-select
            v-model="form.group_id"
            :data="groupTree"
            :props="{ label: 'name', value: 'id', children: 'children' }"
            check-strictly
            clearable
            placeholder="不分组"
            style="width: 100%"
          />
        </el-form-item>
        <el-form-item label="超时（秒）">
          <el-input-number v-model="form.timeout_s" :min="0" :max="86400" />
          <span class="muted" style="margin-left: 8px">0 表示不限制</span>
        </el-form-item>
        <el-form-item label="说明" class="full">
          <el-input v-model="form.description" type="textarea" :rows="2" />
        </el-form-item>
      </div>

      <div class="section-title">节点（按依赖顺序执行）</div>
      <div v-for="(node, index) in form.nodes" :key="node.id" class="wf-node-row">
        <span class="mono wf-node-id">{{ node.id }}</span>
        <el-select v-model="node.task_id" placeholder="选择任务" style="width: 190px">
          <el-option
            v-for="task in tasks"
            :key="task.id"
            :label="`${task.name} #${task.id}（${task.package_type === 'transform' ? '转换' : '采集'}）`"
            :value="task.id"
          />
        </el-select>
        <el-input v-model="node.alias" placeholder="别名" style="width: 80px" />
        <el-select v-model="node.depends_on" multiple placeholder="上游节点" style="flex: 1; min-width: 90px">
          <el-option
            v-for="other in form.nodes.filter((item) => item.id !== node.id)"
            :key="other.id"
            :label="other.alias ? `${other.id} · ${other.alias}` : other.id"
            :value="other.id"
          />
        </el-select>
        <el-input v-model="node.when" placeholder="条件 a.rows > 0" style="width: 130px" />
        <el-input v-model="node.foreach" placeholder="遍历列表 a,b,c" style="width: 140px" />
        <el-input v-model="node.foreach_param" placeholder="注入参数名" style="width: 110px" />
        <el-select v-model="node.on_error" multiple placeholder="错误分支" style="width: 110px">
          <el-option
            v-for="other in form.nodes.filter((item) => item.id !== node.id)"
            :key="other.id"
            :label="other.alias ? `${other.id} · ${other.alias}` : other.id"
            :value="other.id"
          />
        </el-select>
        <el-button link type="danger" @click="removeNode(index)">删除</el-button>
      </div>
      <el-button plain :disabled="form.nodes.length >= 12" @click="addNode">添加节点</el-button>
      <div class="muted" style="margin-top: 8px">
        转换任务的第一个上游节点会作为数据输入；没有依赖关系的节点会并行执行。
      </div>
    </el-form>
    <template #footer>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">保存</el-button>
    </template>
  </el-dialog>

  <el-drawer v-model="runsVisible" :title="`运行记录 · ${currentWorkflow?.name || ''}`" size="640px">
    <el-table :data="runs" size="small" v-loading="runsLoading">
      <el-table-column label="#" prop="id" width="70" />
      <el-table-column label="状态" width="100">
        <template #default="{ row }">
          <el-tag size="small" :type="STATUS_TYPES[row.status] || 'info'" effect="plain">
            {{ STATUS_LABELS[row.status] || row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="触发" width="90">
        <template #default="{ row }">
          {{ row.trigger_kind === 'manual' ? '手动' : row.trigger_kind === 'schedule' ? '调度' : row.trigger_kind }}
        </template>
      </el-table-column>
      <el-table-column label="开始" width="165">
        <template #default="{ row }">{{ formatTime(row.started_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="90">
        <template #default="{ row }">
          <el-button link type="primary" @click="openRun(row)">详情</el-button>
        </template>
      </el-table-column>
    </el-table>
    <div style="margin-top: 12px">
      <el-button @click="refreshRuns">刷新</el-button>
    </div>
  </el-drawer>

  <el-dialog v-model="runVisible" :title="`运行 #${runDetail?.id || ''}`" width="780px" top="6vh">
    <template v-if="runDetail">
      <div class="stat-row">
        <div class="stat">
          <div class="label">状态</div>
          <div class="value">
            <el-tag :type="STATUS_TYPES[runDetail.status] || 'info'" effect="plain">
              {{ STATUS_LABELS[runDetail.status] || runDetail.status }}
            </el-tag>
          </div>
        </div>
        <div class="stat">
          <div class="label">触发</div>
          <div class="value" style="font-size: 14px">{{ runDetail.trigger_kind }}</div>
        </div>
        <div class="stat">
          <div class="label">开始</div>
          <div class="value" style="font-size: 13px">{{ formatTime(runDetail.started_at) }}</div>
        </div>
        <div class="stat">
          <div class="label">结束</div>
          <div class="value" style="font-size: 13px">{{ formatTime(runDetail.finished_at) }}</div>
        </div>
      </div>

      <div class="section-title" style="margin-top: 8px">执行时间线</div>
      <Gantt :rows="runTimelineRows" :start="runTimelineStart" :end="runTimelineEnd" />

      <div class="wf-run-list" style="margin-top: 12px">
        <div v-for="node in runDetail.nodes" :key="node.id" class="wf-run-node">
          <el-tag size="small" :type="STATUS_TYPES[node.status] || 'info'" effect="plain" class="wf-status">
            {{ STATUS_LABELS[node.status] || node.status }}
          </el-tag>
          <span class="mono">{{ node.id }}</span>
          <span class="wf-task">{{ node.task_name || node.task_id }}</span>
          <span class="muted">
            <template v-if="node.depends_on.length">依赖 {{ node.depends_on.join(', ') }} · </template>
            批次 #{{ node.batch_id || '-' }} · 尝试 {{ node.attempts }} · 记录 {{ node.records }}
            <template v-if="node.outputs && node.outputs.rows !== undefined">
              · 输出 {{ node.outputs.rows }} 条<template v-if="node.outputs.table">（{{ node.outputs.table }}）</template>
            </template>
          </span>
          <span v-if="node.error" class="wf-error">{{ node.error }}</span>
        </div>
      </div>
    </template>
    <template #footer>
      <el-button v-if="runDetail?.status === 'running'" @click="runAction('pause')">暂停</el-button>
      <el-button v-if="runDetail?.status === 'paused'" type="primary" @click="runAction('resume')">恢复</el-button>
      <el-button
        v-if="['running', 'paused'].includes(runDetail?.status)"
        type="danger"
        plain
        @click="runAction('cancel')"
      >
        取消运行
      </el-button>
      <el-button
        v-if="runDetail && ['failed', 'partial', 'cancelled'].includes(runDetail.status)"
        type="warning"
        :loading="retrying"
        @click="retryFailed"
      >
        重跑失败节点
      </el-button>
      <el-button @click="runVisible = false">关闭</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime, STATUS_LABELS, STATUS_TYPES } from '../api'
import Gantt from '../components/Gantt.vue'

const items = ref([])
const tasks = ref([])
const groupTree = ref([])
const loading = ref(false)
const saving = ref(false)

const dialogVisible = ref(false)
const editing = ref(null)
const form = reactive({ name: '', group_id: null, description: '', timeout_s: 0, nodes: [] })

const runsVisible = ref(false)
const runsLoading = ref(false)
const runs = ref([])
const currentWorkflow = ref(null)

const runVisible = ref(false)
const runDetail = ref(null)
const runTimelineRows = ref([])
const runTimelineStart = ref(null)
const runTimelineEnd = ref(null)
const retrying = ref(false)
let runTimer = null

async function load() {
  loading.value = true
  try {
    items.value = await api.workflows.list()
  } finally {
    loading.value = false
  }
}

async function loadMeta() {
  const [taskData, groups] = await Promise.all([
    api.tasks.list({ limit: 200 }),
    api.groups.list(),
  ])
  tasks.value = taskData.items
  groupTree.value = groups
}

function openCreate() {
  editing.value = null
  Object.assign(form, { name: '', group_id: null, description: '', timeout_s: 0, nodes: [] })
  addNode()
  dialogVisible.value = true
}

function openEdit(row) {
  editing.value = row
  Object.assign(form, {
    name: row.name,
    group_id: row.group_id,
    description: row.description,
    timeout_s: row.timeout_s || 0,
    nodes: (row.dag?.nodes || []).map((node) => ({
      id: node.id,
      task_id: node.task_id,
      alias: node.alias || '',
      depends_on: [...(node.depends_on || [])],
      on_error: [...(node.on_error || [])],
      when: node.when || '',
      foreach: Array.isArray(node.foreach) ? node.foreach.join(', ') : (node.foreach || ''),
      foreach_param: node.foreach_param || '',
      params_override: node.params_override || {},
    })),
  })
  dialogVisible.value = true
}

function addNode() {
  let index = form.nodes.length + 1
  const used = new Set(form.nodes.map((node) => node.id))
  while (used.has(`n${index}`)) index += 1
  form.nodes.push({ id: `n${index}`, task_id: null, alias: '', depends_on: [], on_error: [], when: '', foreach: '', foreach_param: '', params_override: {} })
}

function removeNode(index) {
  const [removed] = form.nodes.splice(index, 1)
  for (const node of form.nodes) {
    node.depends_on = node.depends_on.filter((dep) => dep !== removed.id)
    node.on_error = (node.on_error || []).filter((dep) => dep !== removed.id)
  }
}

async function save() {
  if (!form.name.trim()) return ElMessage.warning('请填写工作流名称')
  if (!form.nodes.length) return ElMessage.warning('至少需要一个节点')
  if (form.nodes.some((node) => !node.task_id)) return ElMessage.warning('每个节点都要选择任务')

  const dag = {
    nodes: form.nodes.map((node) => {
      const foreachList = Array.isArray(node.foreach)
        ? node.foreach
        : String(node.foreach || '').split(',').map((s) => s.trim()).filter(Boolean)
      return {
        id: node.id,
        task_id: node.task_id,
        alias: node.alias || null,
        depends_on: node.depends_on,
        on_error: node.on_error || [],
        when: node.when || null,
        foreach: foreachList.length ? foreachList : null,
        foreach_param: node.foreach_param || null,
        params_override: node.params_override || {},
      }
    }),
  }

  saving.value = true
  try {
    if (editing.value) {
      await api.workflows.update(editing.value.id, {
        name: form.name,
        group_id: form.group_id,
        description: form.description,
        timeout_s: form.timeout_s,
        dag,
      })
    } else {
      await api.workflows.create({
        name: form.name,
        group_id: form.group_id,
        description: form.description,
        timeout_s: form.timeout_s,
        dag,
      })
    }
    dialogVisible.value = false
    ElMessage.success('已保存')
    await load()
  } finally {
    saving.value = false
  }
}

async function runWorkflow(row) {
  const run = await api.workflows.run(row.id)
  ElMessage.success(`已创建运行 #${run.id}`)
  await openRuns(row)
  openRun(run)
}

async function openRuns(row) {
  currentWorkflow.value = row
  runsVisible.value = true
  await refreshRuns()
}

async function refreshRuns() {
  if (!currentWorkflow.value) return
  runsLoading.value = true
  try {
    runs.value = await api.workflows.runs(currentWorkflow.value.id)
  } finally {
    runsLoading.value = false
  }
}

async function openRun(run) {
  runVisible.value = true
  runDetail.value = await api.workflows.getRun(run.id)
  await loadRunTimeline(run.id)
  startRunTimer()
}

async function loadRunTimeline(id) {
  try {
    const data = await api.workflows.runTimeline(id)
    runTimelineRows.value = data.rows || []
    runTimelineStart.value = data.start
    runTimelineEnd.value = data.end
  } catch {
    runTimelineRows.value = []
  }
}

function startRunTimer() {
  stopRunTimer()
  runTimer = setInterval(async () => {
    if (!runVisible.value || !runDetail.value) return
    runDetail.value = await api.workflows.getRun(runDetail.value.id)
    await loadRunTimeline(runDetail.value.id)
    if (!['running', 'pending'].includes(runDetail.value.status)) stopRunTimer()
  }, 2500)
}

function stopRunTimer() {
  if (runTimer) clearInterval(runTimer)
  runTimer = null
}

async function runAction(action) {
  const id = runDetail.value.id
  if (action === 'pause') runDetail.value = await api.workflows.pauseRun(id)
  else if (action === 'resume') runDetail.value = await api.workflows.resumeRun(id)
  else if (action === 'cancel') runDetail.value = await api.workflows.cancelRun(id)
  ElMessage.success(action === 'pause' ? '已暂停' : action === 'resume' ? '已恢复' : '已取消')
  await loadRunTimeline(id)
  await refreshRuns()
  startRunTimer()
}

async function retryFailed() {
  retrying.value = true
  try {
    runDetail.value = await api.workflows.retryFailed(runDetail.value.id)
    ElMessage.success('已重跑失败节点')
    await loadRunTimeline(runDetail.value.id)
    await refreshRuns()
    startRunTimer()
  } finally {
    retrying.value = false
  }
}

async function removeWorkflow(row) {
  try {
    await ElMessageBox.confirm(`确认删除工作流「${row.name}」？`, '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.workflows.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(async () => {
  await Promise.all([load(), loadMeta()])
})
onBeforeUnmount(stopRunTimer)
</script>

<style scoped>
.wf-node-row {
  display: flex;
  flex-wrap: nowrap;
  gap: 6px;
  align-items: center;
  margin-bottom: 10px;
  overflow-x: auto;
}
.wf-node-id {
  width: 46px;
  color: var(--muted);
}
.wf-run-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.wf-run-node {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 10px 12px;
  border: 1px solid var(--line);
  border-radius: 8px;
  font-size: 13px;
}
.wf-status { flex: 0 0 72px; text-align: center; }
.wf-task { font-weight: 600; }
.wf-error { color: var(--el-color-danger); margin-left: auto; }
</style>