<template>
  <div class="panel">
    <div class="panel-head">
      <span>任务分组 <span class="hint">用于组织任务，支持多级</span></span>
      <el-button type="primary" @click="openCreate(null)">新建分组</el-button>
    </div>

    <el-empty v-if="!tree.length" description="还没有分组" />
    <el-tree v-else :data="tree" node-key="id" default-expand-all :expand-on-click-node="false">
      <template #default="{ data }">
        <div class="tree-row">
          <span>
            {{ data.name }}
            <span v-if="data.description" class="muted"> — {{ data.description }}</span>
          </span>
          <span class="tree-actions">
            <el-button link type="primary" @click.stop="openCreate(data)">子分组</el-button>
            <el-button link @click.stop="openEdit(data)">编辑</el-button>
            <el-button link type="danger" @click.stop="remove(data)">删除</el-button>
          </span>
        </div>
      </template>
    </el-tree>
  </div>

  <el-dialog v-model="dialogVisible" :title="editing ? '编辑分组' : '新建分组'" width="420px">
    <el-form :model="form" label-width="72px">
      <el-form-item label="名称">
        <el-input v-model="form.name" placeholder="例如：电商项目" />
      </el-form-item>
      <el-form-item label="父分组">
        <el-tree-select
          v-model="form.parent_id"
          :data="parentOptions"
          :props="{ label: 'name', value: 'id', children: 'children' }"
          check-strictly
          clearable
          placeholder="顶级分组"
          style="width: 100%"
        />
      </el-form-item>
      <el-form-item label="说明">
        <el-input v-model="form.description" type="textarea" :rows="2" />
      </el-form-item>
    </el-form>
    <template #footer>
      <el-button @click="dialogVisible = false">取消</el-button>
      <el-button type="primary" :loading="saving" @click="save">保存</el-button>
    </template>
  </el-dialog>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'

const tree = ref([])
const dialogVisible = ref(false)
const editing = ref(null)
const saving = ref(false)
const form = reactive({ name: '', parent_id: null, description: '' })

const parentOptions = computed(() => tree.value)

async function load() {
  tree.value = await api.groups.list()
}

function openCreate(parent) {
  editing.value = null
  Object.assign(form, { name: '', parent_id: parent?.id ?? null, description: '' })
  dialogVisible.value = true
}

function openEdit(node) {
  editing.value = node
  Object.assign(form, { name: node.name, parent_id: node.parent_id, description: node.description })
  dialogVisible.value = true
}

async function save() {
  if (!form.name.trim()) return ElMessage.warning('请填写分组名称')
  saving.value = true
  try {
    if (editing.value) await api.groups.update(editing.value.id, { ...form })
    else await api.groups.create({ ...form })
    dialogVisible.value = false
    ElMessage.success('已保存')
    await load()
  } finally {
    saving.value = false
  }
}

async function remove(node) {
  try {
    await ElMessageBox.confirm(`确认删除分组「${node.name}」？`, '删除分组', { type: 'warning' })
  } catch {
    return
  }
  await api.groups.remove(node.id)
  ElMessage.success('已删除')
  await load()
}

onMounted(load)
</script>