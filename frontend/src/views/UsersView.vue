<template>
  <div class="panel">
    <div class="panel-head">
      <span>用户 <span class="hint">管理员可创建用户、调整角色与停用账号</span></span>
      <el-button type="primary" @click="dialogVisible = true">新建用户</el-button>
    </div>

    <el-table :data="items" v-loading="loading">
      <el-table-column prop="username" label="用户名" min-width="140" />
      <el-table-column label="角色" width="140">
        <template #default="{ row }">
          <el-select :model-value="row.role" size="small" @change="(role) => changeRole(row, role)">
            <el-option label="admin" value="admin" />
            <el-option label="operator" value="operator" />
            <el-option label="viewer" value="viewer" />
          </el-select>
        </template>
      </el-table-column>
      <el-table-column label="状态" width="100">
        <template #default="{ row }">
          <el-switch :model-value="row.enabled" @change="toggle(row)" />
        </template>
      </el-table-column>
      <el-table-column label="最近登录" width="170">
        <template #default="{ row }">{{ formatTime(row.last_login_at) }}</template>
      </el-table-column>
      <el-table-column label="操作" width="180">
        <template #default="{ row }">
          <el-button link type="primary" @click="resetPassword(row)">重置密码</el-button>
          <el-button link type="danger" @click="remove(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
  </div>

  <el-dialog v-model="dialogVisible" title="新建用户" width="420px">
    <el-form label-width="80px">
      <el-form-item label="用户名">
        <el-input v-model="form.username" placeholder="至少 2 个字符" />
      </el-form-item>
      <el-form-item label="密码">
        <el-input v-model="form.password" type="password" show-password />
      </el-form-item>
      <el-form-item label="角色">
        <el-select v-model="form.role" style="width: 100%">
          <el-option label="管理员 admin" value="admin" />
          <el-option label="操作员 operator" value="operator" />
          <el-option label="只读 viewer" value="viewer" />
        </el-select>
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">创建</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api, formatTime } from '../api'

const items = ref([])
const loading = ref(false)
const saving = ref(false)
const dialogVisible = ref(false)
const form = reactive({ username: '', password: '', role: 'operator' })

async function load() {
  loading.value = true
  try {
    items.value = await api.users.list()
  } finally {
    loading.value = false
  }
}

async function save() {
  if (!form.username || form.username.trim().length < 2) {
    return ElMessage.warning('用户名必填且至少 2 个字符')
  }
  if (form.password.length < 6) {
    return ElMessage.warning('密码至少 6 位')
  }
  saving.value = true
  try {
    await api.users.create({ username: form.username.trim(), password: form.password, role: form.role })
    dialogVisible.value = false
    Object.assign(form, { username: '', password: '', role: 'operator' })
    ElMessage.success('已创建')
    await load()
  } finally {
    saving.value = false
  }
}

async function changeRole(row, role) {
  if (role === row.role) return
  try {
    await ElMessageBox.confirm(
      `确认将用户「${row.username}」的角色改为 ${role}？`,
      '修改角色',
      { type: 'warning' },
    )
  } catch {
    return
  }
  await api.users.update(row.id, { role })
  ElMessage.success('角色已更新')
  await load()
}

async function resetPassword(row) {
  try {
    const { value } = await ElMessageBox.prompt(
      `为用户「${row.username}」设置新密码（至少 6 位）`,
      '重置密码',
      {
        inputType: 'password',
        confirmButtonText: '保存',
        cancelButtonText: '取消',
      },
    )
    if (!value || value.length < 6) {
      ElMessage.warning('密码至少 6 位')
      return
    }
    await api.users.update(row.id, { password: value })
    ElMessage.success('密码已重置')
  } catch {
    /* 用户取消 */
  }
}

async function toggle(row) {
  try {
    await api.users.update(row.id, { enabled: !row.enabled })
  } catch {
    return
  }
  ElMessage.success(row.enabled ? '已停用' : '已启用')
  await load()
}

async function remove(row) {
  try {
    await ElMessageBox.confirm(`确认删除用户「${row.username}」？`, '删除', { type: 'warning' })
  } catch {
    return
  }
  await api.users.remove(row.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(load)
</script>
