import { createRouter, createWebHistory } from 'vue-router'
import MainLayout from './layout/MainLayout.vue'
import LoginView from './views/LoginView.vue'
import { api } from './api'

export function readStoredUser() {
  try {
    return JSON.parse(localStorage.getItem('collector_user') || 'null')
  } catch {
    return null
  }
}

export function hasUserToken() {
  return Boolean(localStorage.getItem('collector_user_token'))
}

const routes = [
  { path: '/login', component: LoginView },
  {
    path: '/',
    component: MainLayout,
    redirect: '/tasks',
    children: [
      { path: 'tasks', component: () => import('./views/TasksView.vue'), meta: { title: '任务' } },
      { path: 'batches', component: () => import('./views/BatchesView.vue'), meta: { title: '批次记录' } },
      { path: 'packages', component: () => import('./views/PackagesView.vue'), meta: { title: '任务包' } },
      { path: 'datasources', component: () => import('./views/DataSourcesView.vue'), meta: { title: '数据源' } },
      { path: 'groups', component: () => import('./views/GroupsView.vue'), meta: { title: '分组' } },
      { path: 'workflows', component: () => import('./views/WorkflowsView.vue'), meta: { title: '工作流' } },
      { path: 'schedules', component: () => import('./views/SchedulesView.vue'), meta: { title: '定时调度' } },
      { path: 'triggers', component: () => import('./views/TriggersView.vue'), meta: { title: '触发器' } },
      { path: 'notifications', component: () => import('./views/NotificationsView.vue'), meta: { title: '告警' } },
      {
        path: 'users',
        component: () => import('./views/UsersView.vue'),
        meta: { title: '用户', role: 'admin' },
      },
      {
        path: 'audit',
        component: () => import('./views/AuditView.vue'),
        meta: { title: '审计日志', role: 'admin' },
      },
      { path: 'workers', component: () => import('./views/WorkersView.vue'), meta: { title: 'Worker' } },
    ],
  },
]

const router = createRouter({ history: createWebHistory(), routes })

let cachedRbacEnabled = null

// RBAC 开启时未登录跳登录页；admin 专属页面阻止其他角色进入
router.beforeEach(async (to) => {
  if (to.path === '/login') return true
  if (cachedRbacEnabled === null) {
    if (hasUserToken()) {
      cachedRbacEnabled = true
    } else {
      try {
        const health = await api.health.get()
        cachedRbacEnabled = Boolean(health?.rbac_enabled)
      } catch {
        cachedRbacEnabled = false
      }
    }
  }
  if (cachedRbacEnabled && !hasUserToken()) {
    return { path: '/login', query: to.fullPath !== '/' ? { redirect: to.fullPath } : undefined }
  }
  // 仅在 RBAC 模式下执行角色校验，避免兼容模式误拦 admin 页面
  if (cachedRbacEnabled === true && to.meta?.role) {
    const user = readStoredUser()
    if (user?.role !== to.meta.role) return { path: '/' }
  }
  return true
})

export default router
