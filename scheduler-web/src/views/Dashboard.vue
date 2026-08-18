<template>
  <div>
    <el-row :gutter="20" style="margin-bottom:20px">
      <el-col :span="6" v-for="card in cards" :key="card.title">
        <el-card shadow="hover">
          <div style="font-size:14px;color:#909399">{{ card.title }}</div>
          <div style="font-size:28px;font-weight:bold;margin-top:8px" :style="{color: card.color}">{{ card.value }}</div>
        </el-card>
      </el-col>
    </el-row>
    <el-row :gutter="20">
      <el-col :span="16">
        <el-card header="最近 1 小时执行量">
          <div ref="lineChartRef" style="height:300px"></div>
        </el-card>
      </el-col>
      <el-col :span="8">
        <el-card header="执行状态分布">
          <div ref="pieChartRef" style="height:300px"></div>
        </el-card>
      </el-col>
    </el-row>
    <el-row :gutter="20" style="margin-top:20px">
      <el-col :span="12">
        <el-card header="Leader 状态">
          <p>NodeId: <el-tag>{{ summary.leaderNodeId }}</el-tag></p>
          <p>是否 Leader: <el-tag :type="summary.isLeader ? 'success' : 'info'">{{ summary.isLeader ? '是' : '否' }}</el-tag></p>
        </el-card>
      </el-col>
      <el-col :span="12">
        <el-card header="在线 Worker">
          <el-table :data="summary.workers || []" size="small">
            <el-table-column prop="workerId" label="ID" />
            <el-table-column prop="ip" label="IP" />
            <el-table-column prop="port" label="端口" />
            <el-table-column prop="runningCount" label="执行中" />
          </el-table>
        </el-card>
      </el-col>
    </el-row>
  </div>
</template>

<script setup>
import { ref, onMounted, computed, nextTick } from 'vue'
import * as echarts from 'echarts'
import client from '../api/client'

const summary = ref({})
const lineChartRef = ref(null)
const pieChartRef = ref(null)

const cards = computed(() => [
  { title: '在线 Worker', value: summary.value.onlineWorkers || 0, color: '#409eff' },
  { title: '今日执行', value: summary.value.todayTotal || 0, color: '#67c23a' },
  { title: '成功率', value: ((summary.value.todaySuccessRate || 1) * 100).toFixed(0) + '%', color: '#e6a23c' },
  { title: '死信数', value: summary.value.deadCount || 0, color: '#f56c6c' },
])

async function fetchSummary() {
  try {
    const { data } = await client.get('/api/metrics/summary')
    if (data.code === 200) summary.value = data.data
  } catch (e) { /* ignore */ }
}

function renderCharts() {
  if (!summary.value.recentHour) return
  // 折线图
  if (lineChartRef.value) {
    const chart = echarts.init(lineChartRef.value)
    const recent = summary.value.recentHour || []
    chart.setOption({
      tooltip: { trigger: 'axis' },
      xAxis: { type: 'category', data: recent.map(r => r.minute?.substring(11)) },
      yAxis: { type: 'value' },
      series: [
        { name: '成功', type: 'line', data: recent.map(r => r.SUCCESS || 0), areaStyle: {}, itemStyle: { color: '#67c23a' } },
        { name: '失败', type: 'line', data: recent.map(r => r.FAILED || 0), areaStyle: {}, itemStyle: { color: '#f56c6c' } },
      ]
    })
  }
  // 饼图
  if (pieChartRef.value) {
    const chart = echarts.init(pieChartRef.value)
    const dist = summary.value.statusDistribution || {}
    chart.setOption({
      tooltip: { trigger: 'item' },
      series: [{
        type: 'pie', radius: '60%',
        data: Object.entries(dist).map(([k, v]) => ({ name: k, value: v })),
        emphasis: { itemStyle: { shadowBlur: 10 } }
      }]
    })
  }
}

onMounted(async () => {
  await fetchSummary()
  await nextTick()
  renderCharts()
  setInterval(fetchSummary, 30000)
})
</script>
