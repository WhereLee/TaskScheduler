import { defineStore } from 'pinia'
import { ref } from 'vue'

export const useAuthStore = defineStore('auth', () => {
  const token = ref(localStorage.getItem('sched_token') || '')
  const username = ref(localStorage.getItem('sched_user') || '')

  function setAuth(t, u) {
    token.value = t
    username.value = u
    localStorage.setItem('sched_token', t)
    localStorage.setItem('sched_user', u)
  }

  function logout() {
    token.value = ''
    username.value = ''
    localStorage.removeItem('sched_token')
    localStorage.removeItem('sched_user')
  }

  return { token, username, setAuth, logout }
})
