<template>
  <el-container style="height:100vh">
    <el-aside width="200px" style="background:#304156">
      <div style="color:#fff;text-align:center;padding:20px;font-size:18px;font-weight:bold">任务调度平台</div>
      <el-menu :default-active="$route.path" router background-color="#304156" text-color="#bfcbd9" active-text-color="#409eff">
        <el-menu-item index="/dashboard"><el-icon><DataBoard /></el-icon>监控大盘</el-menu-item>
        <el-menu-item index="/tasks"><el-icon><List /></el-icon>任务管理</el-menu-item>
        <el-menu-item index="/logs"><el-icon><Document /></el-icon>执行日志</el-menu-item>
        <el-menu-item index="/dead-letters"><el-icon><Warning /></el-icon>死信管理</el-menu-item>
        <el-menu-item index="/alerts"><el-icon><Bell /></el-icon>告警记录</el-menu-item>
      </el-menu>
    </el-aside>
    <el-container>
      <el-header style="display:flex;align-items:center;justify-content:flex-end;background:#fff;border-bottom:1px solid #e6e6e6">
        <span style="margin-right:15px">{{ auth.username }}</span>
        <el-button type="text" @click="handleLogout">退出</el-button>
      </el-header>
      <el-main style="background:#f0f2f5;padding:20px">
        <router-view />
      </el-main>
    </el-container>
  </el-container>
</template>

<script setup>
import { useRouter } from 'vue-router'
import { useAuthStore } from '../stores/auth'

const router = useRouter()
const auth = useAuthStore()

function handleLogout() {
  auth.logout()
  router.push('/login')
}
</script>
