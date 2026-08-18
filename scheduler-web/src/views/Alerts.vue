<template>
  <el-card>
    <template #header>告警记录</template>
    <el-table :data="alerts" v-loading="loading" stripe>
      <el-table-column prop="id" label="ID" width="80" />
      <el-table-column label="类型" width="140">
        <template #default="{ row }">
          <el-tag :type="tagType(row.alertType)">{{ row.alertType }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="content" label="内容" />
      <el-table-column prop="createTime" label="时间" width="180" />
    </el-table>
    <el-pagination style="margin-top:15px" :current-page="page" :page-size="20" :total="total"
      @current-change="p => { page = p; fetchAlerts() }" layout="total, prev, pager, next" />
  </el-card>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import client from '../api/client'

const alerts = ref([])
const loading = ref(false)
const page = ref(1)
const total = ref(0)

function tagType(t) {
  return { TASK_FAIL: 'danger', WORKER_OFFLINE: 'warning', LEADER_SWITCH: 'info', DEAD_LETTER: 'danger', QUEUE_BACKLOG: 'warning' }[t] || ''
}

async function fetchAlerts() {
  loading.value = true
  try {
    const { data } = await client.get('/api/alerts', { params: { pageNum: page.value, pageSize: 20 } })
    if (data.code === 200) { alerts.value = data.data.records; total.value = data.data.total }
  } finally { loading.value = false }
}

onMounted(fetchAlerts)
</script>
