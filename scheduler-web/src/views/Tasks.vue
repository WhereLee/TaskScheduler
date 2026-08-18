<template>
  <el-card>
    <template #header>
      <div style="display:flex;justify-content:space-between;align-items:center">
        <span>任务管理</span>
        <el-button type="primary" @click="showCreate = true">新建任务</el-button>
      </div>
    </template>
    <el-table :data="tasks" v-loading="loading" stripe>
      <el-table-column prop="id" label="ID" width="60" />
      <el-table-column prop="taskName" label="名称" />
      <el-table-column prop="taskGroup" label="分组" width="100" />
      <el-table-column prop="jobHandler" label="Handler" />
      <el-table-column prop="triggerType" label="触发类型" width="100" />
      <el-table-column prop="cronExpr" label="Cron" />
      <el-table-column prop="routeStrategy" label="路由" width="120" />
      <el-table-column label="状态" width="80">
        <template #default="{ row }">
          <el-tag :type="row.status === 1 ? 'success' : 'info'">{{ row.status === 1 ? '启用' : '禁用' }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="操作" width="280" fixed="right">
        <template #default="{ row }">
          <el-button size="small" @click="trigger(row.id)">触发</el-button>
          <el-button size="small" :type="row.status === 1 ? 'warning' : 'success'" @click="toggleStatus(row)">
            {{ row.status === 1 ? '禁用' : '启用' }}
          </el-button>
          <el-button size="small" type="danger" @click="deleteTask(row.id)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>
    <el-pagination style="margin-top:15px" :current-page="page" :page-size="20" :total="total"
      @current-change="p => { page = p; fetchTasks() }" layout="total, prev, pager, next" />

    <!-- 新建对话框 -->
    <el-dialog v-model="showCreate" title="新建任务" width="500">
      <el-form :model="form" label-width="100px">
        <el-form-item label="任务名称"><el-input v-model="form.taskName" /></el-form-item>
        <el-form-item label="Handler"><el-input v-model="form.jobHandler" /></el-form-item>
        <el-form-item label="触发类型">
          <el-select v-model="form.triggerType"><el-option v-for="t in ['CRON','FIXED_RATE','MANUAL']" :key="t" :value="t" :label="t" /></el-select>
        </el-form-item>
        <el-form-item label="Cron 表达式" v-if="form.triggerType === 'CRON'"><el-input v-model="form.cronExpr" placeholder="*/5 * * * * ?" /></el-form-item>
        <el-form-item label="路由策略">
          <el-select v-model="form.routeStrategy"><el-option v-for="s in ['ROUND_ROBIN','RANDOM','CONSISTENT_HASH','FAILOVER','LEAST_ACTIVE']" :key="s" :value="s" :label="s" /></el-select>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="showCreate = false">取消</el-button>
        <el-button type="primary" @click="createTask">确定</el-button>
      </template>
    </el-dialog>
  </el-card>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import client from '../api/client'
import { ElMessage, ElMessageBox } from 'element-plus'

const tasks = ref([])
const loading = ref(false)
const page = ref(1)
const total = ref(0)
const showCreate = ref(false)
const form = ref({ taskName: '', jobHandler: 'helloJob', triggerType: 'CRON', cronExpr: '*/5 * * * * ?', routeStrategy: 'ROUND_ROBIN' })

async function fetchTasks() {
  loading.value = true
  try {
    const { data } = await client.get('/api/tasks', { params: { pageNum: page.value, pageSize: 20 } })
    if (data.code === 200) { tasks.value = data.data.records; total.value = data.data.total }
  } finally { loading.value = false }
}

async function createTask() {
  const { data } = await client.post('/api/tasks', form.value)
  if (data.code === 200) { ElMessage.success('创建成功'); showCreate.value = false; fetchTasks() } else { ElMessage.error(data.msg) }
}

async function trigger(id) {
  await client.post(`/api/tasks/${id}/trigger`)
  ElMessage.success('触发成功')
}

async function toggleStatus(row) {
  await client.put(`/api/tasks/${row.id}/status`, { status: row.status === 1 ? 0 : 1 })
  fetchTasks()
}

async function deleteTask(id) {
  await ElMessageBox.confirm('确定删除该任务？', '提示', { type: 'warning' })
  await client.delete(`/api/tasks/${id}`)
  ElMessage.success('删除成功')
  fetchTasks()
}

onMounted(fetchTasks)
</script>
