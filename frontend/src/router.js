import { createRouter, createWebHistory } from 'vue-router'
import MainLayout from './layout/MainLayout.vue'
import LoginView from './views/LoginView.vue'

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
      { path: 'users', component: () => import('./views/UsersView.vue'), meta: { title: '用户' } },
      { path: 'audit', component: () => import('./views/AuditView.vue'), meta: { title: '审计日志' } },
      { path: 'workers', component: () => import('./views/WorkersView.vue'), meta: { title: 'Worker' } },
    ],
  },
]

export default createRouter({ history: createWebHistory(), routes })