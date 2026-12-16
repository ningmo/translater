<template>
  <div class="layout">
    <aside class="sidebar">
      <div class="brand">
        <div class="brand-mark">采</div>
        <div>
          <div class="brand-title">采集平台</div>
          <div class="brand-sub">Collector</div>
        </div>
      </div>
      <nav class="nav">
        <router-link
          v-for="item in items"
          :key="item.path"
          :to="item.path"
          class="nav-item"
          active-class="active"
        >
          <el-icon><component :is="item.icon" /></el-icon>
          <span>{{ item.label }}</span>
        </router-link>
      </nav>
      <div class="sidebar-foot">Collector Platform</div>
    </aside>

    <main class="main">
      <header class="topbar">
        <div class="page-title">{{ route.meta.title }}</div>
        <div class="topbar-right">
          <el-tag v-if="onlineWorkers > 0" type="success" effect="plain">
            {{ onlineWorkers }} 个 Worker 在线
          </el-tag>
          <el-tag v-else type="danger" effect="plain">无 Worker 在线</el-tag>
          <el-button v-if="!user" link @click="setToken">
            <el-icon><Key /></el-icon>
            <span style="margin-left: 4px">{{ hasToken ? '已设置令牌' : '令牌' }}</span>
          </el-button>
          <template v-else>
            <el-tag effect="plain" size="small">{{ user.username }} · {{ user.role }}</el-tag>
            <el-button link @click="logout">退出</el-button>
          </template>
        </div>
      </header>
      <section class="content">
        <router-view />
      </section>
    </main>
  </div>
</template>

<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useRoute } from 'vue-router'
import { Bell, Coin, Connection, Cpu, Files, FolderOpened, Key, Link, List, Share, Timer, User as UserIcon } from '@element-plus/icons-vue'
import { api } from '../api'

function readStoredUser() {
  try {
    return JSON.parse(localStorage.getItem('collector_user') || 'null')
  } catch {
    localStorage.removeItem('collector_user')
    return null
  }
}

const route = useRoute()
const onlineWorkers = ref(0)
const hasToken = ref(Boolean(localStorage.getItem('collector_token')))
const user = ref(readStoredUser())

async function setToken() {
  try {
    const { value } = await ElMessageBox.prompt('设置平台访问令牌（留空表示清除）', '访问令牌', {
      inputValue: localStorage.getItem('collector_token') || '',
      inputPlaceholder: 'COLLECTOR_AUTH_TOKEN',
      confirmButtonText: '保存',
      cancelButtonText: '取消',
    })
    if (value) localStorage.setItem('collector_token', value)
    else localStorage.removeItem('collector_token')
    hasToken.value = Boolean(value)
    ElMessage.success('已保存，正在刷新')
    setTimeout(() => location.reload(), 400)
  } catch {
    /* 用户取消 */
  }
}

const items = computed(() => {
  const base = [
  { path: '/tasks', label: '任务', icon: List },
  { path: '/batches', label: '批次记录', icon: Coin },
  { path: '/workflows', label: '工作流', icon: Share },
  { path: '/schedules', label: '定时调度', icon: Timer },
  { path: '/triggers', label: '触发器', icon: Link },
  { path: '/notifications', label: '告警', icon: Bell },
  { path: '/packages', label: '任务包', icon: Files },
  { path: '/datasources', label: '数据源', icon: Connection },
  { path: '/groups', label: '分组', icon: FolderOpened },
  { path: '/workers', label: 'Worker', icon: Cpu },
  ]
  if (user.value?.role === 'admin') {
    base.push({ path: '/users', label: '用户', icon: UserIcon })
    base.push({ path: '/audit', label: '审计日志', icon: Files })
  }
  return base
})

function logout() {
  localStorage.removeItem('collector_user_token')
  localStorage.removeItem('collector_user')
  location.href = '/login'
}

let timer = null
async function refreshWorkers() {
  try {
    const workers = await api.workers.list()
    onlineWorkers.value = workers.filter((w) => w.online).length
  } catch {
    onlineWorkers.value = 0
  }
}

/** 用服务端会话校准本地缓存的用户信息（角色/停用变化后立即生效）。 */
async function refreshUser() {
  if (!localStorage.getItem('collector_user_token')) return
  try {
    const me = await api.auth.me()
    const next = { username: me.username, role: me.role }
    const cached = user.value
    if (!cached || cached.username !== next.username || cached.role !== next.role) {
      localStorage.setItem('collector_user', JSON.stringify(next))
      user.value = next
    }
  } catch {
    /* 401 时拦截器已处理跳转 */
  }
}

onMounted(() => {
  refreshWorkers()
  refreshUser()
  timer = setInterval(refreshWorkers, 10000)
})
onBeforeUnmount(() => clearInterval(timer))
</script>
