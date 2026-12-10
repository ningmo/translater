import axios from 'axios'
import { ElMessage } from 'element-plus'

const http = axios.create({ baseURL: '/api', timeout: 180000 })

http.interceptors.request.use((config) => {
  const userToken = localStorage.getItem('collector_user_token')
  if (userToken) config.headers.Authorization = `Bearer ${userToken}`
  const token = localStorage.getItem('collector_token')
  if (!userToken && token) config.headers['X-API-Token'] = token
  return config
})

http.interceptors.response.use(
  (response) => response.data,
  (error) => {
    const detail = error.response?.data?.detail
    let message
    const hadUserToken = Boolean(localStorage.getItem('collector_user_token'))
    if (error.response?.status === 401 && hadUserToken && !location.pathname.startsWith('/login')) {
      localStorage.removeItem('collector_user_token')
      localStorage.removeItem('collector_user')
      location.href = '/login'
    }
    if (error.response?.status === 401) message = '未授权：请登录或检查访问令牌'
    else if (typeof detail === 'string') message = detail
    else if (detail?.errors?.length) message = `${detail.message || '请求失败'}：${detail.errors.join('；')}`
    else if (detail?.message) message = detail.message
    else message = error.message || '请求失败'
    ElMessage.error(message)
    return Promise.reject(error)
  },
)

export const api = {
  // 分组
  groups: {
    list: () => http.get('/groups'),
    create: (data) => http.post('/groups', data),
    update: (id, data) => http.patch(`/groups/${id}`, data),
    remove: (id) => http.delete(`/groups/${id}`),
  },
  // 任务包
  auth: {
    login: (data) => http.post('/auth/login', data),
    me: () => http.get('/auth/me'),
  },
  users: {
    list: () => http.get('/users'),
    create: (data) => http.post('/users', data),
    update: (id, data) => http.patch(`/users/${id}`, data),
    remove: (id) => http.delete(`/users/${id}`),
  },
  audit: {
    list: (params) => http.get('/audit', { params }),
  },
  packages: {
    list: (params) => http.get('/packages', { params }),
    approve: (id) => http.post(`/packages/${id}/approve`),
    reject: (id) => http.post(`/packages/${id}/reject`),
    inspect: (file) => uploadFile('/packages/inspect', file),
    upload: (file) => uploadFile('/packages', file),
    remove: (id) => http.delete(`/packages/${id}`),
    downloadUrl: (id) => `/api/packages/${id}/download`,
  },
  // 数据源
  datasources: {
    list: () => http.get('/datasources'),
    create: (data) => http.post('/datasources', data),
    update: (id, data) => http.patch(`/datasources/${id}`, data),
    remove: (id) => http.delete(`/datasources/${id}`),
    test: (data) => http.post('/datasources/test', data),
    preview: (id, params) => http.get(`/datasources/${id}/preview`, { params }),
  },
  // 任务
  tasks: {
    list: (params) => http.get('/tasks', { params }),
    create: (data) => http.post('/tasks', data),
    update: (id, data) => http.patch(`/tasks/${id}`, data),
    remove: (id) => http.delete(`/tasks/${id}`),
    run: (id, data) => http.post(`/tasks/${id}/run`, data || {}),
    preview: (id, data) => http.post(`/tasks/${id}/preview`, data),
    backfill: (id, data) => http.post(`/tasks/${id}/backfill`, data),
    backfills: (id) => http.get(`/tasks/${id}/backfills`),
    batches: (id, params) => http.get(`/tasks/${id}/batches`, { params }),
  },
  // 批次
  batches: {
    list: (params) => http.get('/batches', { params }),
    get: (id) => http.get(`/batches/${id}`),
    pause: (id) => http.post(`/batches/${id}/pause`),
    resume: (id) => http.post(`/batches/${id}/resume`),
    cancel: (id) => http.post(`/batches/${id}/cancel`),
    retryFailed: (id) => http.post(`/batches/${id}/retry-failed`),
    preview: (id, params) => http.get(`/batches/${id}/preview`, { params }),
    attempts: (shardId) => http.get(`/batches/shards/${shardId}/attempts`),
    timeline: (id) => http.get(`/batches/${id}/timeline`),
    replay: (id) => http.post(`/batches/${id}/replay`),
    attemptLog: (attemptId) => http.get(`/batches/attempts/${attemptId}/log`, { responseType: 'text' }),
  },
  // Worker
  workers: {
    list: () => http.get('/workers'),
  },
  datasets: {
    list: (params) => http.get('/datasets', { params }),
  },
  notifications: {
    list: (params) => http.get('/notifications', { params }),
    test: () => http.post('/notifications/test'),
  },
  workflows: {
    list: (params) => http.get('/workflows', { params }),
    create: (data) => http.post('/workflows', data),
    update: (id, data) => http.patch(`/workflows/${id}`, data),
    remove: (id) => http.delete(`/workflows/${id}`),
    run: (id) => http.post(`/workflows/${id}/run`),
    runs: (id, params) => http.get(`/workflows/${id}/runs`, { params }),
    allRuns: (params) => http.get('/workflow-runs', { params }),
    getRun: (id) => http.get(`/workflow-runs/${id}`),
    runTimeline: (id) => http.get(`/workflow-runs/${id}/timeline`),
    retryFailed: (id) => http.post(`/workflow-runs/${id}/retry-failed`),
    pauseRun: (id) => http.post(`/workflow-runs/${id}/pause`),
    resumeRun: (id) => http.post(`/workflow-runs/${id}/resume`),
    cancelRun: (id) => http.post(`/workflow-runs/${id}/cancel`),
  },
  triggers: {
    list: () => http.get('/triggers'),
    create: (data) => http.post('/triggers', data),
    update: (id, data) => http.patch(`/triggers/${id}`, data),
    remove: (id) => http.delete(`/triggers/${id}`),
    fire: (id) => http.post(`/triggers/${id}/fire`),
  },
  schedules: {
    list: (params) => http.get('/schedules', { params }),
    create: (data) => http.post('/schedules', data),
    update: (id, data) => http.patch(`/schedules/${id}`, data),
    remove: (id) => http.delete(`/schedules/${id}`),
    trigger: (id) => http.post(`/schedules/${id}/trigger`),
    preview: (data) => http.post('/schedules/preview', data),
  },
  exports: {
    create: (data) => http.post('/exports', data),
    get: (id) => http.get(`/exports/jobs/${id}`),
    downloadUrl: (key) => `/api/exports/download?key=${encodeURIComponent(key)}`,
  },
  eventsUrl: (batchId) => `/api/batches/${batchId}/events`,
}

function uploadFile(path, file) {
  const form = new FormData()
  form.append('file', file)
  return http.post(path, form, { headers: { 'Content-Type': 'multipart/form-data' } })
}

export function formatTime(value) {
  if (!value) return '-'
  const date = new Date(value.endsWith?.('Z') ? value : `${value}Z`)
  if (Number.isNaN(date.getTime())) return value
  return date.toLocaleString('zh-CN', { hour12: false })
}

export const STATUS_LABELS = {
  pending: '等待中',
  running: '运行中',
  paused: '已暂停',
  retry_wait: '等待重试',
  split: '已拆分',
  skipped: '已跳过',
  blocked: '已阻塞',
  success: '成功',
  partial: '部分成功',
  failed: '失败',
  cancelled: '已取消',
  splitting: '拆分中',
}

export const STATUS_TYPES = {
  pending: 'info',
  running: 'primary',
  paused: 'warning',
  retry_wait: 'warning',
  split: 'info',
  skipped: 'info',
  blocked: 'info',
  success: 'success',
  partial: 'warning',
  failed: 'danger',
  cancelled: 'info',
}