<template>
  <div class="panel">
    <div class="panel-head">
      <span>任务包 <span class="hint">上传 zip，平台校验 manifest 后用于创建任务</span></span>
      <div>
        <el-input
          v-model="query"
          placeholder="搜索任务包"
          clearable
          style="width: 200px; margin-right: 10px"
          @change="load"
        />
        <el-upload :show-file-list="false" accept=".zip" :http-request="handleUpload">
          <el-button type="primary" :loading="uploading">上传任务包</el-button>
        </el-upload>
      </div>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column prop="name" label="名称" min-width="150" />
      <el-table-column prop="version" label="版本" width="90" />
      <el-table-column prop="type" label="类型" width="90">
        <template #default="{ row }">
          <el-tag size="small" :type="row.type === 'crawler' ? 'primary' : 'success'" effect="plain">
            {{ row.type === 'crawler' ? '采集' : '转换' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="参数 / 拆分维度" min-width="260">
        <template #default="{ row }">
          <div class="tag-list">
            <el-tag
              v-for="param in row.params"
              :key="param.name"
              size="small"
              :type="param.splittable ? 'warning' : 'info'"
              effect="plain"
            >
              {{ param.name }}:{{ param.type }}{{ param.splittable ? ' · 可拆分' : '' }}
            </el-tag>
          </div>
        </template>
      </el-table-column>
      <el-table-column label="单查询上限" width="110">
        <template #default="{ row }">{{ row.limits?.max_results_per_query ?? '-' }}</template>
      </el-table-column>
      <el-table-column label="主键" width="120">
        <template #default="{ row }">
          <span class="mono">{{ (row.output?.primary_key || []).join(', ') || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column label="审批" width="120">
        <template #default="{ row }">
          <el-tag
            size="small"
            :type="row.status === 'approved' ? 'success' : row.status === 'rejected' ? 'danger' : 'warning'"
            effect="plain"
          >
            {{ row.status === 'approved' ? '已通过' : row.status === 'rejected' ? '已拒绝' : '待审批' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="上传时间" width="160">
        <template #default="{ row }">{{ formatTime(row.created_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="150" fixed="right">
        <template #default="{ row }">
          <el-button
            v-if="row.status !== 'approved'"
            link
            type="success"
            @click="approve(row)"
          >
            通过
          </el-button>
          <el-button
            v-if="row.status !== 'rejected'"
            link
            type="warning"
            @click="reject(row)"
          >
            拒绝
          </el-button>
          <el-button link type="primary" @click="download(row)">下载</el-button>
          <el-button link type="danger" @click="remove(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>
</template>

<script setup>
import { onMounted, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime } from '../api'

const items = ref([])
const loading = ref(false)
const uploading = ref(false)
const query = ref('')

async function load() {
  loading.value = true
  try {
    const data = await api.packages.list({ q: query.value || undefined, limit: 100 })
    items.value = data.items
  } finally {
    loading.value = false
  }
}

async function handleUpload({ file }) {
  uploading.value = true
  try {
    const pkg = await api.packages.upload(file)
    ElMessage.success(`已上传 ${pkg.name} v${pkg.version}`)
    await load()
  } finally {
    uploading.value = false
  }
}

async function download(row) {
  try {
    await api.packages.download(row.id)
  } catch {
    ElMessage.error('下载失败，请稍后重试')
  }
}

async function approve(row) {
  await api.packages.approve(row.id)
  ElMessage.success('已通过审批')
  await load()
}

async function reject(row) {
  await api.packages.reject(row.id)
  ElMessage.success('已拒绝')
  await load()
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(`确认删除任务包 ${row.name} v${row.version}？`, '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.packages.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(load)
</script>