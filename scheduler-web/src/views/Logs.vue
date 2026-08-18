<template>
  <el-card>
    <template #header>执行日志</template>
    <el-form inline style="margin-bottom:15px">
      <el-form-item label="状态">
        <el-select v-model="filters.status" clearable placeholder="全部" @change="fetchLogs">
          <el-option v-for="s in ['SUCCESS','FAILED','RUNNING','DISPATCHED','WAITING','DEAD']" :key="s" :value="s" :label="s" />
        </el-select>
      </el-form-item>
    </el-form>
    <el-table :data="logs" v-loading="loading" stripe @row-click="showDetail">
      <el-table-column prop="id" label="ID" width="80" />
      <el-table-column prop="taskId" label="任务ID" width="80" />
      <el-table-column prop="triggerTime" label="触发时间" width="180" />
      <el-table-column prop="workerId" label="Worker" />
      <el-table-column label="分片" width="80"><template #default="{ row }">{{ row.shardIndex }}/{{ row.shardTotal }}</template></el-table-column>
      <el-table-column label="状态" width="120">
        <template #default="{ row }">
          <el-tag :type="statusType(row.status)">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="retryRound" label="重试轮次" width="90" />
    </el-table>
    <el-pagination style="margin-top:15px" :current-page="page" :page-size="20" :total="total"
      @current-change="p => { page = p; fetchLogs() }" layout="total, prev, pager, next" />

    <el-dialog v-model="dialogVisible" title="日志详情" width="600">
      <p><b>错误信息：</b>{{ detail.errorMsg || '无' }}</p>
      <p><b>执行日志：</b></p>
      <pre style="background:#f5f5f5;padding:10px;border-radius:4px;max-height:300px;overflow:auto">{{ detail.execLog || '无' }}</pre>
    </el-dialog>
  </el-card>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import client from '../api/client'

const logs = ref([])
const loading = ref(false)
const page = ref(1)
const total = ref(0)
const filters = ref({ status: '' })
const dialogVisible = ref(false)
const detail = ref({})

function statusType(s) {
  return { SUCCESS: 'success', FAILED: 'danger', DEAD: 'danger', TIMEOUT: 'danger', RUNNING: 'warning', DISPATCHED: 'info', WAITING: 'info' }[s] || ''
}

async function fetchLogs() {
  loading.value = true
  try {
    const params = { pageNum: page.value, pageSize: 20 }
    if (filters.value.status) params.status = filters.value.status
    const { data } = await client.get('/api/logs', { params })
    if (data.code === 200) { logs.value = data.data.records; total.value = data.data.total }
  } finally { loading.value = false }
}

function showDetail(row) { detail.value = row; dialogVisible.value = true }

onMounted(fetchLogs)
</script>
