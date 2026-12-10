<template>
  <div class="panel">
    <div class="panel-head">
      <span>审计日志 <span class="hint">登录与写操作记录</span></span>
      <el-button @click="load" :loading="loading">刷新</el-button>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column label="时间" width="170">
        <template #default="{ row }">{{ formatTime(row.created_at) }}</template>
      </el-table-column>
      <el-table-column prop="actor" label="操作者" width="130" />
      <el-table-column prop="role" label="角色" width="100" />
      <el-table-column prop="method" label="方法" width="90" />
      <el-table-column prop="path" label="路径" min-width="240" />
      <el-table-column prop="status_code" label="状态码" width="90" />
      <el-table-column prop="ip" label="IP" width="130" />
    </el-table>
  </div>
</template>

<script setup>
import { onMounted, ref } from 'vue'
import { api, formatTime } from '../api'

const items = ref([])
const loading = ref(false)

async function load() {
  loading.value = true
  try {
    items.value = await api.audit.list({ limit: 300 })
  } finally {
    loading.value = false
  }
}

onMounted(load)
</script>