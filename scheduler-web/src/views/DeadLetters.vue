<template>
  <el-card>
    <template #header>死信管理</template>
    <el-radio-group v-model="handledFilter" style="margin-bottom:15px" @change="fetchDeadLetters">
      <el-radio-button :value="0">待处理</el-radio-button>
      <el-radio-button :value="1">已处理</el-radio-button>
    </el-radio-group>
    <el-table :data="deadLetters" v-loading="loading" stripe>
      <el-table-column prop="id" label="ID" width="80" />
      <el-table-column prop="taskId" label="任务ID" width="80" />
      <el-table-column prop="execLogId" label="日志ID" width="100" />
      <el-table-column prop="errorMsg" label="错误信息" show-overflow-tooltip />
      <el-table-column prop="createTime" label="创建时间" width="180" />
      <el-table-column label="操作" width="200">
        <template #default="{ row }">
          <el-button size="small" type="warning" @click="handleDeadLetter(row.id)" v-if="!row.handled">标记处理</el-button>
          <el-button size="small" type="primary" @click="retryDeadLetter(row.id)" v-if="!row.handled">重试</el-button>
        </template>
      </el-table-column>
    </el-table>
    <el-pagination style="margin-top:15px" :current-page="page" :page-size="20" :total="total"
      @current-change="p => { page = p; fetchDeadLetters() }" layout="total, prev, pager, next" />
  </el-card>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import client from '../api/client'
import { ElMessage, ElMessageBox } from 'element-plus'

const deadLetters = ref([])
const loading = ref(false)
const page = ref(1)
const total = ref(0)
const handledFilter = ref(0)

async function fetchDeadLetters() {
  loading.value = true
  try {
    const { data } = await client.get('/api/dead-letters', { params: { pageNum: page.value, pageSize: 20, handled: handledFilter.value } })
    if (data.code === 200) { deadLetters.value = data.data.records; total.value = data.data.total }
  } finally { loading.value = false }
}

async function handleDeadLetter(id) {
  await client.post(`/api/dead-letters/${id}/handle`)
  ElMessage.success('已标记处理')
  fetchDeadLetters()
}

async function retryDeadLetter(id) {
  await ElMessageBox.confirm('确定重试该死信任务？', '提示', { type: 'warning' })
  const { data } = await client.post(`/api/dead-letters/${id}/retry`)
  if (data.code === 200) { ElMessage.success('重试成功') } else { ElMessage.error(data.msg) }
  fetchDeadLetters()
}

onMounted(fetchDeadLetters)
</script>
