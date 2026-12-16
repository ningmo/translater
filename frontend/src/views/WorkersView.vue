<template>
  <div class="panel">
    <div class="panel-head">
      <span>Worker <span class="hint">执行节点，启动命令见 worker/README.md</span></span>
      <el-button @click="load" :loading="loading">刷新</el-button>
    </div>

    <el-empty v-if="!items.length" description="还没有 Worker 注册" />
    <el-table v-else :data="items" v-loading="loading">
      <el-table-column prop="id" label="ID" width="160" />
      <el-table-column prop="hostname" label="主机" min-width="140" />
      <el-table-column prop="platform" label="平台" width="110" />
      <el-table-column label="标签" min-width="140">
        <template #default="{ row }">
          <div class="tag-list">
            <el-tag v-for="tag in row.tags" :key="tag" size="small" effect="plain">{{ tag }}</el-tag>
            <span v-if="!row.tags.length" class="muted">-</span>
          </div>
        </template>
      </el-table-column>
      <el-table-column label="并发" width="90">
        <template #default="{ row }">{{ row.active_shards }} / {{ row.slots }}</template>
      </el-table-column>
      <el-table-column label="状态" width="100">
        <template #default="{ row }">
          <el-tag :type="row.online ? 'success' : 'info'" effect="plain" size="small">
            {{ row.online ? '在线' : '离线' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="最后心跳" width="170">
        <template #default="{ row }">{{ formatTime(row.last_seen_at) }}</template>
      </el-table-column>
    </el-table>
  </div>
</template>

<script setup>
import { onBeforeUnmount, onMounted, ref } from 'vue'
import { api, formatTime } from '../api'

const items = ref([])
const loading = ref(false)
let timer = null

async function load() {
  loading.value = true
  try {
    items.value = await api.workers.list()
  } catch {
    /* 轮询失败静默，下一轮重试 */
  } finally {
    loading.value = false
  }
}

onMounted(() => {
  load()
  timer = setInterval(load, 5000)
})
onBeforeUnmount(() => clearInterval(timer))
</script>