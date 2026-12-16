<template>
  <div class="panel">
    <div class="panel-head">
      <span>任务 <span class="hint">创建任务时从 manifest 自动生成参数表单</span></span>
      <div>
        <el-input
          v-model="query"
          placeholder="搜索任务"
          clearable
          style="width: 200px; margin-right: 10px"
          @change="load"
        />
        <el-button type="primary" @click="openCreate">新建任务</el-button>
      </div>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column prop="name" label="名称" min-width="150" />
      <el-table-column label="任务包" min-width="170">
        <template #default="{ row }">
          <span>{{ row.package_name }}</span>
          <span class="muted"> v{{ row.package_version }}</span>
        </template>
      </el-table-column>
      <el-table-column label="数据源 / 目标表" min-width="180">
        <template #default="{ row }">
          <div>{{ row.data_source_name || '-' }}</div>
          <div class="mono muted">{{ row.target_table }}</div>
        </template>
      </el-table-column>
      <el-table-column label="参数" min-width="220">
        <template #default="{ row }">
          <div class="tag-list">
            <el-tag v-for="(value, key) in row.params" :key="key" size="small" type="info" effect="plain">
              {{ key }}={{ short(value) }}
            </el-tag>
          </div>
        </template>
      </el-table-column>
      <el-table-column label="拆分" width="100">
        <template #default="{ row }">
          <el-tag size="small" effect="plain" :type="row.split_strategy?.probe ? 'warning' : 'info'">
            {{ row.split_strategy?.probe ? '按总数' : row.split_strategy?.static ? '静态' : '关闭' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="并发 / 重试" width="110">
        <template #default="{ row }">
          {{ row.concurrency }} / {{ row.retry_policy?.max_attempts ?? '-' }}
        </template>
      </el-table-column>
      <el-table-column label="创建时间" width="160">
        <template #default="{ row }">{{ formatTime(row.created_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="280" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" @click="runTask(row)">运行</el-button>
          <el-button link @click="openPreview(row)">试运行</el-button>
          <el-button link @click="openBackfill(row)">回填</el-button>
          <el-button link @click="goBatches(row)">批次</el-button>
          <el-button link type="danger" @click="removeTask(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" title="新建任务" width="780px" top="5vh">
    <el-form :model="form" label-width="104px">
      <div class="form-grid">
        <el-form-item label="任务名称">
          <el-input v-model="form.name" placeholder="例如：数码类目商品抓取" />
        </el-form-item>
        <el-form-item label="任务包">
          <el-select v-model="form.package_id" style="width: 100%" @change="onPackageChange">
            <el-option
              v-for="pkg in packages"
              :key="pkg.id"
              :label="`${pkg.name} v${pkg.version}${pkg.status === 'approved' ? '' : '（待审批）'}`"
              :value="pkg.id"
              :disabled="pkg.status !== 'approved'"
            />
          </el-select>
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
        <el-form-item label="数据源">
          <el-select v-model="form.data_source_id" style="width: 100%">
            <el-option v-for="ds in datasources" :key="ds.id" :label="ds.name" :value="ds.id" />
          </el-select>
        </el-form-item>
        <el-form-item label="目标表">
          <el-input v-model="form.target_table" placeholder="留空自动生成 collector_<id>" />
        </el-form-item>
        <el-form-item label="写入方式">
          <el-radio-group v-model="form.write_mode">
            <el-radio-button value="upsert">按主键更新</el-radio-button>
            <el-radio-button value="append">追加</el-radio-button>
          </el-radio-group>
        </el-form-item>
        <el-form-item label="最大重试次数">
          <el-input-number v-model="form.retry_attempts" :min="1" :max="20" />
        </el-form-item>
        <el-form-item label="重试基础间隔">
          <el-input-number v-model="form.retry_base" :min="1" :max="86400" />
          <span class="muted" style="margin-left: 8px">秒（指数退避）</span>
        </el-form-item>
        <el-form-item label="并发分片">
          <el-input-number v-model="form.concurrency" :min="1" :max="32" />
        </el-form-item>
        <el-form-item label="超时">
          <el-input-number v-model="form.timeout_s" :min="10" :max="86400" />
          <span class="muted" style="margin-left: 8px">秒</span>
        </el-form-item>
        <el-form-item label="说明" class="full">
          <el-input v-model="form.description" type="textarea" :rows="2" />
        </el-form-item>
      </div>

      <template v-if="selectedPackage && selectedPackage.params.length">
        <div class="section-title">
          任务参数
          <span class="muted">（标记“可拆分”的参数可参与自动拆分）</span>
        </div>
        <el-form-item
          v-for="param in selectedPackage.params"
          :key="param.name"
          :label="param.label || param.name"
        >
          <div style="display: flex; align-items: center; gap: 8px; width: 100%">
            <el-input
              v-if="param.type === 'string'"
              v-model="form.params[param.name]"
              :placeholder="param.help || ''"
            />
            <el-input-number
              v-else-if="param.type === 'int'"
              v-model="form.params[param.name]"
              :step="1"
            />
            <el-input-number
              v-else-if="param.type === 'float'"
              v-model="form.params[param.name]"
              :step="0.01"
              :precision="2"
            />
            <el-switch v-else-if="param.type === 'bool'" v-model="form.params[param.name]" />
            <el-select
              v-else-if="param.type === 'enum'"
              v-model="form.params[param.name]"
              :multiple="param.multiple"
              clearable
              style="width: 100%"
            >
              <el-option
                v-for="option in optionsOf(param)"
                :key="option.value"
                :label="option.label"
                :value="option.value"
              />
            </el-select>
            <template v-else-if="param.type === 'range_number'">
              <el-input-number
                v-model="form.params[param.name].min"
                :controls="false"
                placeholder="最小"
                style="width: 140px"
              />
              <span class="muted">~</span>
              <el-input-number
                v-model="form.params[param.name].max"
                :controls="false"
                placeholder="最大"
                style="width: 140px"
              />
            </template>
            <el-date-picker
              v-else-if="param.type === 'date'"
              v-model="form.params[param.name]"
              type="date"
              value-format="YYYY-MM-DD"
            />
            <el-date-picker
              v-else-if="param.type === 'range_date'"
              v-model="form.params[param.name]"
              type="daterange"
              value-format="YYYY-MM-DD"
            />
            <el-input v-else v-model="form.params[param.name]" />
            <el-tag v-if="param.splittable" type="warning" size="small" effect="plain">可拆分</el-tag>
          </div>
        </el-form-item>
      </template>

      <div class="section-title">拆分策略</div>
      <div class="form-grid">
        <el-form-item label="按总数拆分">
          <el-switch v-model="form.split_probe" />
          <span class="muted" style="margin-left: 8px">调用任务 count()，超过单查询上限才切分</span>
        </el-form-item>
        <el-form-item label="静态拆分">
          <el-switch v-model="form.split_static" />
          <span class="muted" style="margin-left: 8px">无 count 时按多选参数 / 步长拆分</span>
        </el-form-item>
        <el-form-item label="最大分片数">
          <el-input-number v-model="form.max_shards" :min="1" :max="2000" />
        </el-form-item>
        <el-form-item v-if="splittableParams.length" label="拆分维度" class="full">
          <el-checkbox-group v-model="form.dimensions">
            <el-checkbox v-for="param in splittableParams" :key="param.name" :value="param.name">
              {{ param.label || param.name }}
              <span class="muted">（{{ param.type }}）</span>
            </el-checkbox>
          </el-checkbox-group>
        </el-form-item>
      </div>
    </el-form>
    <template #footer>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="saveTask">创建</el-button>
    </template>
  </el-dialog>

  <el-dialog v-model="backfillVisible" title="按日期回填" width="520px">
    <el-form label-width="92px">
      <el-form-item label="任务">
        <el-input :model-value="backfillTask?.name" disabled />
      </el-form-item>
      <el-form-item label="日期区间">
        <el-date-picker
          v-model="backfillForm.range"
          type="daterange"
          value-format="YYYY-MM-DD"
          start-placeholder="开始日期"
          end-placeholder="结束日期"
          style="width: 100%"
        />
      </el-form-item>
      <el-form-item label="步长">
        <el-input-number v-model="backfillForm.step_days" :min="1" :max="31" />
        <span class="muted" style="margin-left: 8px">天</span>
      </el-form-item>
      <el-form-item label="日期参数">
        <el-select v-model="backfillForm.param_name" style="width: 100%">
          <el-option
            v-for="param in backfillParams"
            :key="param.name"
            :label="`${param.name}（${param.type}）`"
            :value="param.name"
          />
        </el-select>
        <div class="muted" style="margin-top: 4px">
          每个日期生成一个批次，并把这个日期写入所选参数（格式 YYYY-MM-DD）
        </div>
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="backfillVisible = false">取消</el-button>
      <el-button type="primary" :loading="backfilling" @click="submitBackfill">开始回填</el-button>
    </template>
  </el-dialog>

  <el-dialog v-model="previewVisible" title="试运行预览" width="820px">
    <div v-loading="previewLoading">
      <template v-if="previewData">
        <div class="stat-row">
          <div class="stat">
            <div class="label">样例条数</div>
            <div class="value">{{ previewData.sampled }}</div>
          </div>
          <div class="stat">
            <div class="label">推断主键</div>
            <div class="value mono">{{ previewData.schema_def?.primary_key?.join(', ') || '-' }}</div>
          </div>
          <div class="stat">
            <div class="label">字段数</div>
            <div class="value">{{ previewData.schema_def?.columns?.length || 0 }}</div>
          </div>
        </div>
        <el-table :data="previewData.records" size="small" max-height="360">
          <el-table-column
            v-for="column in previewColumns"
            :key="column"
            :prop="column"
            :label="column"
            min-width="120"
            show-overflow-tooltip
          />
        </el-table>
        <div class="section-title" style="margin-top: 14px">推断的表结构</div>
        <div class="tag-list">
          <el-tag
            v-for="column in previewData.schema_def?.columns || []"
            :key="column.name"
            size="small"
            effect="plain"
          >
            {{ column.name }} <span class="muted">{{ column.type }}</span>
          </el-tag>
        </div>
      </template>
    </div>
  </el-dialog>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime } from '../api'

const router = useRouter()
const items = ref([])
const packages = ref([])
const datasources = ref([])
const groupTree = ref([])
const loading = ref(false)
const saving = ref(false)
const query = ref('')

const dialogVisible = ref(false)
const form = reactive({
  name: '',
  package_id: null,
  group_id: null,
  data_source_id: null,
  target_table: '',
  write_mode: 'upsert',
  retry_attempts: 5,
  retry_base: 30,
  concurrency: 1,
  timeout_s: 3600,
  description: '',
  params: {},
  split_probe: true,
  split_static: false,
  max_shards: 200,
  dimensions: [],
})

const previewVisible = ref(false)
const previewLoading = ref(false)
const previewData = ref(null)

const backfillVisible = ref(false)
const backfilling = ref(false)
const backfillTask = ref(null)
const backfillForm = reactive({ range: [], step_days: 1, param_name: '' })

const selectedPackage = computed(() => packages.value.find((pkg) => pkg.id === form.package_id) || null)

const splittableParams = computed(() =>
  (selectedPackage.value?.params || []).filter((param) => param.splittable),
)

const backfillParams = computed(() => {
  const pkg = packages.value.find((item) => item.id === backfillTask.value?.package_id)
  return pkg?.params || []
})

const previewColumns = computed(() => {
  const records = previewData.value?.records || []
  const columns = []
  for (const record of records) {
    for (const key of Object.keys(record)) {
      if (!columns.includes(key)) columns.push(key)
    }
  }
  return columns.slice(0, 12)
})

function short(value) {
  const text = typeof value === 'object' ? JSON.stringify(value) : String(value)
  return text.length > 24 ? `${text.slice(0, 24)}…` : text
}

function optionsOf(param) {
  return (param.options || []).map((option) =>
    typeof option === 'object' ? option : { value: option, label: String(option) },
  )
}

async function load() {
  loading.value = true
  try {
    const data = await api.tasks.list({ q: query.value || undefined, limit: 100 })
    items.value = data.items
  } finally {
    loading.value = false
  }
}

async function loadMeta() {
  const [pkgData, dsData, groups] = await Promise.all([
    api.packages.list({ limit: 200 }),
    api.datasources.list(),
    api.groups.list(),
  ])
  packages.value = pkgData.items
  datasources.value = dsData
  groupTree.value = groups
}

function openCreate() {
  Object.assign(form, {
    name: '',
    // 默认选第一个已审批的任务包
    package_id: packages.value.find((pkg) => pkg.status === 'approved')?.id ?? null,
    group_id: null,
    data_source_id: datasources.value[0]?.id ?? null,
    target_table: '',
    write_mode: 'upsert',
    retry_attempts: 5,
    retry_base: 30,
    concurrency: 1,
    timeout_s: 3600,
    description: '',
    params: {},
    split_probe: true,
    split_static: false,
    max_shards: 200,
    dimensions: [],
  })
  if (selectedPackage.value) initParams(selectedPackage.value)
  dialogVisible.value = true
}

function onPackageChange(packageId) {
  const pkg = packages.value.find((item) => item.id === packageId)
  if (pkg) initParams(pkg)
}

function initParams(pkg) {
  const params = {}
  for (const param of pkg.params || []) {
    if (param.type === 'enum') params[param.name] = param.multiple ? [] : (param.default ?? null)
    else if (param.type === 'range_number') {
      params[param.name] = { min: param.split?.min ?? null, max: param.split?.max ?? null }
    } else if (param.type === 'range_date') params[param.name] = null
    else if (param.type === 'bool') params[param.name] = param.default ?? false
    else if (param.type === 'int' || param.type === 'float') params[param.name] = param.default ?? null
    else params[param.name] = param.default ?? ''
  }
  form.params = params
  form.dimensions = (pkg.params || []).filter((param) => param.splittable).map((param) => param.name)
}

function clean(value) {
  if (Array.isArray(value)) return value.length ? value : undefined
  if (value && typeof value === 'object' && !(value instanceof Date)) {
    const output = {}
    for (const [key, item] of Object.entries(value)) {
      if (item !== null && item !== undefined && item !== '') output[key] = item
    }
    return Object.keys(output).length ? output : undefined
  }
  if (value === '' || value === null || value === undefined) return undefined
  return value
}

async function saveTask() {
  if (!form.name.trim()) return ElMessage.warning('请填写任务名称')
  if (!form.package_id) return ElMessage.warning('请选择任务包')
  if (!form.data_source_id) return ElMessage.warning('请选择数据源')

  const params = {}
  for (const param of selectedPackage.value?.params || []) {
    const value = clean(form.params[param.name])
    if (value !== undefined) params[param.name] = value
  }

  saving.value = true
  try {
    await api.tasks.create({
      name: form.name,
      package_id: form.package_id,
      group_id: form.group_id,
      description: form.description || null,
      params,
      data_source_id: form.data_source_id,
      target_table: form.target_table || null,
      write_mode: form.write_mode,
      retry_policy: {
        max_attempts: form.retry_attempts,
        backoff: 'exponential',
        base_s: form.retry_base,
        max_s: 1800,
      },
      split_strategy: {
        probe: form.split_probe,
        static: form.split_static,
        dimensions: form.dimensions,
        max_shards: form.max_shards,
        max_depth: 8,
      },
      timeout_s: form.timeout_s,
      concurrency: form.concurrency,
      enabled: true,
    })
    dialogVisible.value = false
    ElMessage.success('任务已创建')
    await load()
  } finally {
    saving.value = false
  }
}

async function runTask(row) {
  const batch = await api.tasks.run(row.id)
  ElMessage.success(`已创建批次 #${batch.id}`)
  router.push({ path: '/batches', query: { task_id: row.id } })
}

function goBatches(row) {
  router.push({ path: '/batches', query: { task_id: row.id } })
}

function openBackfill(row) {
  backfillTask.value = row
  const params = (packages.value.find((item) => item.id === row.package_id)?.params) || []
  const preferred =
    params.find((param) => param.name === 'date' || param.name.endsWith('_date')) ||
    params.find((param) => param.name === 'keyword') ||
    params[0]
  backfillForm.range = []
  backfillForm.step_days = 1
  backfillForm.param_name = preferred?.name || ''
  backfillVisible.value = true
}

async function submitBackfill() {
  if (!backfillForm.range || backfillForm.range.length !== 2) {
    return ElMessage.warning('请选择日期区间')
  }
  if (!backfillForm.param_name) {
    return ElMessage.warning('请选择日期参数')
  }
  backfilling.value = true
  try {
    const result = await api.tasks.backfill(backfillTask.value.id, {
      date_from: backfillForm.range[0],
      date_to: backfillForm.range[1],
      step_days: backfillForm.step_days,
      param_name: backfillForm.param_name,
    })
    backfillVisible.value = false
    ElMessage.success(`已创建 ${result.total_batches} 个回填批次`)
    router.push({ path: '/batches', query: { task_id: backfillTask.value.id } })
  } finally {
    backfilling.value = false
  }
}

async function openPreview(row) {
  previewVisible.value = true
  previewLoading.value = true
  previewData.value = null
  try {
    previewData.value = await api.tasks.preview(row.id, { limit: 10 })
  } finally {
    previewLoading.value = false
  }
}

async function removeTask(row) {
  try {
    await ElMessageBox.confirm(`确认删除任务「${row.name}」？`, '删除任务', { type: 'warning' })
  } catch {
    return
  }
  await api.tasks.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(async () => {
  await Promise.all([load(), loadMeta()])
})
</script>