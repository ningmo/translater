<template>
  <div class="panel">
    <div class="panel-head">
      <span>数据源 <span class="hint">采集结果写入的目标库，创建任务时选择</span></span>
      <el-button type="primary" @click="openCreate">新建数据源</el-button>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column prop="name" label="名称" min-width="140" />
      <el-table-column label="类型" width="130">
        <template #default="{ row }">
          <el-tag size="small" effect="plain">{{ kindLabel(row.kind) }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="连接" min-width="260">
        <template #default="{ row }">
          <span class="mono muted">{{ row.url_preview || row.conn?.path || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column prop="description" label="说明" min-width="160" />
      <el-table-column label="操作" width="160" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" @click="testExisting(row)">测试</el-button>
          <el-button link type="danger" @click="remove(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" title="新建数据源" width="520px">
    <el-form :model="form" label-width="92px">
      <el-form-item label="名称">
        <el-input v-model="form.name" placeholder="例如：生产 MySQL" />
      </el-form-item>
      <el-form-item label="类型">
        <el-select v-model="form.kind" style="width: 100%" @change="onKindChange">
          <el-option v-for="(meta, key) in KINDS" :key="key" :label="meta.label" :value="key" />
        </el-select>
      </el-form-item>
      <el-form-item v-for="field in currentFields" :key="field.key" :label="field.label">
        <el-input v-model="form.conn[field.key]" :placeholder="field.placeholder || ''" />
      </el-form-item>
      <el-form-item v-if="currentMeta.password" label="密码">
        <el-input v-model="form.password" type="password" show-password placeholder="加密后存储" />
      </el-form-item>
      <el-form-item label="说明">
        <el-input v-model="form.description" type="textarea" :rows="2" />
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="testForm" :loading="testing">测试连接</el-button>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">保存</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'

const KINDS = {
  sqlite: { label: 'SQLite', fields: [{ key: 'path', label: '文件路径', placeholder: 'D:/data/demo.db' }] },
  file: { label: 'JSONL 文件', fields: [{ key: 'path', label: '目录路径', placeholder: 'D:/data/files' }] },
  postgresql: {
    label: 'PostgreSQL',
    password: true,
    fields: [
      { key: 'host', label: '主机', placeholder: '127.0.0.1' },
      { key: 'port', label: '端口', placeholder: '5432' },
      { key: 'database', label: '数据库' },
      { key: 'username', label: '用户名' },
    ],
  },
  mysql: {
    label: 'MySQL',
    password: true,
    fields: [
      { key: 'host', label: '主机', placeholder: '127.0.0.1' },
      { key: 'port', label: '端口', placeholder: '3306' },
      { key: 'database', label: '数据库' },
      { key: 'username', label: '用户名' },
    ],
  },
  clickhouse: {
    label: 'ClickHouse',
    password: true,
    fields: [
      { key: 'host', label: '主机', placeholder: '127.0.0.1' },
      { key: 'port', label: '端口', placeholder: '8123' },
      { key: 'database', label: '数据库', placeholder: 'default' },
      { key: 'username', label: '用户名', placeholder: 'default' },
    ],
  },
  mongodb: {
    label: 'MongoDB',
    password: true,
    fields: [
      { key: 'host', label: '主机', placeholder: '127.0.0.1' },
      { key: 'port', label: '端口', placeholder: '27017' },
      { key: 'database', label: '数据库', placeholder: 'collector' },
      { key: 'username', label: '用户名' },
    ],
  },
}

const items = ref([])
const loading = ref(false)
const dialogVisible = ref(false)
const saving = ref(false)
const testing = ref(false)
const form = reactive({ name: '', kind: 'sqlite', description: '', conn: {}, password: '' })

const currentMeta = computed(() => KINDS[form.kind] || { fields: [] })
const currentFields = computed(() => currentMeta.value.fields || [])

function kindLabel(kind) {
  return KINDS[kind]?.label || kind
}

function defaultConn(kind) {
  const conn = {}
  for (const field of KINDS[kind]?.fields || []) conn[field.key] = ''
  return conn
}

async function load() {
  loading.value = true
  try {
    items.value = await api.datasources.list()
  } finally {
    loading.value = false
  }
}

function openCreate() {
  Object.assign(form, { name: '', kind: 'sqlite', description: '', conn: defaultConn('sqlite'), password: '' })
  dialogVisible.value = true
}

// 切换类型时清空连接信息，避免把上一类型的字段值带进新类型
function onKindChange(kind) {
  form.conn = defaultConn(kind)
  form.password = ''
}

async function testForm() {
  testing.value = true
  try {
    const result = await api.datasources.test({ kind: form.kind, conn: form.conn, password: form.password || null })
    if (result.ok) ElMessage.success(result.message)
    else ElMessage.error(result.message)
  } finally {
    testing.value = false
  }
}

async function save() {
  if (!form.name.trim()) return ElMessage.warning('请填写名称')
  saving.value = true
  try {
    await api.datasources.create({ ...form, conn: { ...form.conn } })
    dialogVisible.value = false
    ElMessage.success('已保存')
    await load()
  } finally {
    saving.value = false
  }
}

async function testExisting(row) {
  try {
    // 用已保存的连接信息（含解密后的密码）在服务端重测，不在前端拼装
    const result = await api.datasources.testExisting(row.id)
    if (result.ok) ElMessage.success(result.message)
    else ElMessage.error(result.message)
  } catch {
    /* 错误提示由拦截器统一处理 */
  }
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(`确认删除数据源「${row.name}」？`, '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.datasources.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(load)
</script>
