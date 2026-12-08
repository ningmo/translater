<template>
  <div class="panel">
    <div class="panel-head">
      <span>告警 <span class="hint">批次失败、拆分截断、长时间无进度</span></span>
      <div>
        <el-input v-model="level" placeholder="按级别过滤" clearable style="width: 160px; margin-right: 10px" @change="load" />
        <el-button @click="load" :loading="loading">刷新</el-button>
        <el-button type="primary" @click="sendTest" :loading="testing">发送测试告警</el-button>
      </div>
    </div>

    <el-empty v-if="!items.length" description="暂无告警" />
    <el-table v-else :data="items" v-loading="loading">
      <el-table-column label="级别" width="90">
        <template #default="{ row }">
          <el-tag size="small" :type="row.level === 'error' ? 'danger' : row.level === 'warning' ? 'warning' : 'info'" effect="plain">
            {{ row.level }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="kind" label="类型" width="140" />
      <el-table-column prop="title" label="标题" min-width="220" />
      <el-table-column prop="message" label="内容" min-width="320" show-overflow-tooltip />
      <el-table-column label="批次" width="90">
        <template #default="{ row }">{{ row.batch_id || '-' }}</template>
      </el-table-column>
      <el-table-column label="发送" width="90">
        <template #default="{ row }">
          <el-tag size="small" :type="row.delivered ? 'success' : 'info'" effect="plain">
            {{ row.delivered ? '已发送' : '仅记录' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="时间" width="165">
        <template #default="{ row }">{{ formatTime(row.created_at) }}</template>
      </el-table-column>
    </el-table>
  </div>
</template>

<script setup>
import { onMounted, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { api, formatTime } from '../api'

const items = ref([])
const loading = ref(false)
const testing = ref(false)
const level = ref('')

async function load() {
  loading.value = true
  try {
    items.value = await api.notifications.list({ level: level.value || undefined, limit: 200 })
  } finally {
    loading.value = false
  }
}

async function sendTest() {
  testing.value = true
  try {
    const item = await api.notifications.test()
    ElMessage.success(item.delivered ? '测试告警已发送' : '已记录（未配置 Webhook）')
    await load()
  } finally {
    testing.value = false
  }
}

onMounted(load)
</script>
