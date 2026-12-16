<template>
  <div class="login-page">
    <div class="login-card">
      <div class="login-brand">
        <div class="brand-mark">采</div>
        <div>
          <div class="login-title">多任务数据采集平台</div>
          <div class="login-sub">Collector Platform</div>
        </div>
      </div>
      <el-form @submit.prevent="submit">
        <el-form-item>
          <el-input v-model="form.username" placeholder="用户名" size="large" />
        </el-form-item>
        <el-form-item>
          <el-input
            v-model="form.password"
            type="password"
            show-password
            placeholder="密码"
            size="large"
            @keyup.enter="submit"
          />
        </el-form-item>
        <el-button type="primary" size="large" style="width: 100%" :loading="loading" @click="submit">
          登录
        </el-button>
      </el-form>
      <div class="login-hint muted">
        未开启 RBAC 时可直接在右上角设置访问令牌；默认管理员见部署手册。
      </div>
    </div>
  </div>
</template>

<script setup>
import { reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { api } from '../api'

const router = useRouter()
const route = useRoute()
const loading = ref(false)
const form = reactive({ username: '', password: '' })

async function submit() {
  if (!form.username || !form.password) return ElMessage.warning('请输入用户名和密码')
  loading.value = true
  try {
    const data = await api.auth.login({ ...form })
    localStorage.setItem('collector_user_token', data.token)
    localStorage.setItem(
      'collector_user',
      JSON.stringify({ username: data.username, role: data.role }),
    )
    ElMessage.success('登录成功')
    const redirect = typeof route.query.redirect === 'string' ? route.query.redirect : '/'
    // 仅允许站内相对路径，拦截 '//'、'http://' 等开放重定向
    router.push(redirect.startsWith('/') && !redirect.startsWith('//') ? redirect : '/')
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.login-page {
  min-height: 100vh;
  display: grid;
  place-items: center;
  background: radial-gradient(circle at 20% 20%, #eef2ff, #f6f7fb 60%);
}
.login-card {
  width: 360px;
  background: #fff;
  border: 1px solid var(--line);
  border-radius: 14px;
  padding: 28px 28px 20px;
  box-shadow: 0 18px 50px rgba(15, 23, 42, 0.08);
}
.login-brand {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 22px;
}
.login-title {
  font-size: 16px;
  font-weight: 600;
}
.login-sub {
  font-size: 11px;
  color: var(--muted);
  letter-spacing: 0.8px;
  text-transform: uppercase;
}
.login-hint {
  margin-top: 14px;
  font-size: 11px;
  line-height: 1.6;
}
</style>