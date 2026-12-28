<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { api, APIError, clearCSRFToken } from '@/api/client'
import { Permissions } from '@/auth/generated-permissions'
import SecretInput from '@/components/SecretInput.vue'
import UserOrderList from '@/components/UserOrderList.vue'
import UserResourceAccessPanel from '@/components/UserResourceAccessPanel.vue'
import { authorizationResourceOptions, resourceStatusLabel, resourceTypeLabel } from '@/resource-access'
import { useAuthStore } from '@/stores/auth'
import type { AuthorizationRule, ListResponse, PermissionDefinition, ResourceAccessOptions, RoleSummary, UserSummary } from '@/types/api'

const auth = useAuthStore()
const users = ref<UserSummary[]>([]); const roles = ref<RoleSummary[]>([]); const selectedID = ref<number | null>(null)
const loading = ref(true); const saving = ref(false); const error = ref(''); const notice = ref('')
const createOpen = ref(false); const createForm = ref({ username: '', displayName: '', password: '', roleIDs: [] as number[] })
const editDisplayName = ref(''); const editRoleIDs = ref<number[]>([]); const resetPassword = ref(''); const currentPassword = ref('')
const permissionCatalog = ref<PermissionDefinition[]>([]); const editRules = ref<AuthorizationRule[]>([])
const resourceOptions = ref<ResourceAccessOptions | null>(null); const resourceRefreshKey = ref(0)
const selfPasswordSaved = ref(false)
const selectionVersion = ref(0)
const passwordSavingVersion = ref<number | null>(null)
const passwordError = ref('')
let disposed = false
const selected = computed(() => users.value.find(user => user.id === selectedID.value) ?? null)
const canEditAuthorization = computed(() => auth.can(Permissions.RolesAssign) && Boolean(selected.value) && !selected.value?.is_owner && selected.value?.id !== auth.user?.id)
const canResetPassword = computed(() => auth.can(Permissions.UsersUpdate) && Boolean(selected.value) && (!selected.value?.is_owner || selected.value.id === auth.user?.id))
const passwordInputsLocked = computed(() => saving.value && passwordSavingVersion.value === selectionVersion.value)
const passwordFormComplete = computed(() => Boolean(resetPassword.value && currentPassword.value))
const authorizationReadOnlyReason = computed(() => selected.value?.is_owner ? 'Owner 的授权受到保护，此处仅供查看。' : selected.value?.id === auth.user?.id ? '不能修改自己的授权，请由其他管理员调整。' : !auth.can(Permissions.RolesAssign) ? '当前账户仅可查看用户权限。' : '')

watch(selected, user => { editDisplayName.value = user?.display_name ?? ''; editRoleIDs.value = user?.roles.map(role => role.id) ?? []; editRules.value = (user?.authorization_rules ?? []).map(rule => ({ ...rule })); if (!user) clearPasswordDraft() }, { immediate: true })
watch(selectedID, () => { selectionVersion.value++; clearPasswordDraft(); resourceOptions.value = null; error.value = ''; notice.value = '' }, { flush: 'sync' })

watch([resetPassword, currentPassword], () => { passwordError.value = '' })

function clearPasswordDraft() { resetPassword.value = ''; currentPassword.value = ''; passwordError.value = '' }
function roleLabel(role: RoleSummary) { return `${role.name} · ${role.kind === 'system' ? '系统模板' : '自定义模板'}` }

async function load() {
  loading.value = users.value.length === 0; error.value = ''
  try {
    const userData = await api<ListResponse<UserSummary>>('/api/v1/users')
    users.value = userData.list
    roles.value = auth.can(Permissions.RolesRead) ? (await api<ListResponse<RoleSummary>>('/api/v1/roles')).list : []
    permissionCatalog.value = auth.can(Permissions.RolesRead) ? await api<PermissionDefinition[]>('/api/v1/permissions') : []
    if (!selectedID.value && users.value.length) selectedID.value = users.value[0]?.id ?? null
  } catch (reason) { error.value = message(reason) } finally { loading.value = false }
}

async function createUser() {
  saving.value = true; error.value = ''; notice.value = ''
  try {
    await api('/api/v1/users', { method: 'POST', body: JSON.stringify({ username: createForm.value.username, display_name: createForm.value.displayName, password: createForm.value.password, role_ids: createForm.value.roleIDs }) })
    createForm.value = { username: '', displayName: '', password: '', roleIDs: [] }; createOpen.value = false; notice.value = '用户已创建'; await load()
  } catch (reason) { error.value = message(reason) } finally { saving.value = false }
}

async function saveProfile() {
  if (!selected.value || saving.value || !auth.can(Permissions.UsersUpdate)) return
  const userID = selected.value.id; const version = selectionVersion.value
  await run(async () => {
    await api(`/api/v1/users/${userID}`, { method: 'PATCH', body: JSON.stringify({ display_name: editDisplayName.value }) })
    if (!disposed && selectedID.value === userID && version === selectionVersion.value) notice.value = '用户资料已保存'
  })
}
async function saveRoles() { if (!selected.value || !canEditAuthorization.value) return; const userID = selected.value.id; await run(async () => { await api(`/api/v1/users/${userID}/roles`, { method: 'PUT', body: JSON.stringify({ role_ids: editRoleIDs.value }) }); notice.value = '角色分配已更新'; if (selectedID.value === userID) resourceRefreshKey.value++ }) }
function addAuthorizationRule() { const code = permissionCatalog.value[0]?.code; if (!code) return; editRules.value.push({ permission_code: code, effect: 'allow', resource_type: '', resource_id: '' }) }
function removeAuthorizationRule(index: number) { editRules.value.splice(index, 1) }
async function saveAuthorizationRules() { if (!selected.value || !canEditAuthorization.value) return; const userID = selected.value.id; await run(async () => { await api(`/api/v1/users/${userID}/authorization-rules`, { method: 'PUT', body: JSON.stringify({ rules: editRules.value.map(rule => ({ ...rule, resource_id: rule.resource_type ? rule.resource_id : '' })) }) }); notice.value = '用户直接授权已更新，拒绝规则优先于角色和允许规则'; if (selectedID.value === userID) resourceRefreshKey.value++ }) }
function onResourceOptions(userID: number, options: ResourceAccessOptions) { if (selectedID.value === userID) resourceOptions.value = options }
function ruleOptions(rule: AuthorizationRule) { return rule.resource_type ? authorizationResourceOptions(resourceOptions.value, rule.resource_type, rule.resource_id) : [] }
function changeRuleResourceType(rule: AuthorizationRule) { rule.resource_id = '' }
function canChooseRuleResource(rule: AuthorizationRule, id: string, deleted: boolean, status: string) { return id === rule.resource_id || (!deleted && !['restricted', 'unavailable'].includes(status)) }
async function toggleEnabled() { if (!selected.value) return; const action = selected.value.status === 'active' ? 'disable' : 'enable'; await run(async () => { await api(`/api/v1/users/${selected.value?.id}/${action}`, { method: 'POST', body: '{}' }); notice.value = action === 'disable' ? '用户已停用' : '用户已启用' }) }
async function resetUserPassword() {
  if (!selected.value || !canResetPassword.value || saving.value || !passwordFormComplete.value) return
  const userID = selected.value.id; const version = selectionVersion.value; const actorID = auth.user?.id
  const isCurrentTarget = () => !disposed && selectedID.value === userID && version === selectionVersion.value
  saving.value = true; passwordSavingVersion.value = version; passwordError.value = ''; error.value = ''; notice.value = ''
  try {
    await api(`/api/v1/users/${userID}/reset-password`, { method: 'POST', body: JSON.stringify({ password: resetPassword.value, current_password: currentPassword.value }) })
    if (userID === actorID && (!auth.user || auth.user.id === actorID)) {
      auth.user = null; clearCSRFToken()
      if (!disposed) { clearPasswordDraft(); createForm.value.password = ''; selfPasswordSaved.value = true }
      return
    }
    if (isCurrentTarget()) {
      clearPasswordDraft()
      notice.value = '新密码已保存，目标用户现有会话已撤销'
    }
  } catch (reason) {
    if (isCurrentTarget()) {
      passwordError.value = reason instanceof APIError && reason.errorCode === 'INVALID_CREDENTIALS'
        ? '当前登录账号的 Server 密码不正确，请重新输入。'
        : message(reason)
    }
  }
  finally { passwordSavingVersion.value = null; if (!disposed) saving.value = false }
}
async function deleteUser() {
  const user = selected.value
  if (!user || !window.confirm(`确认删除用户 ${user.username}？\n\n该用户将退出所有设备，订阅、个人计划任务、收藏和播放记录将被删除。已入库的媒体文件和下载任务记录会保留。\n\n此操作不可撤销。`)) return
  await run(async () => {
    await api(`/api/v1/users/${user.id}`, { method: 'DELETE', body: '{}' })
    selectedID.value = null
    notice.value = '用户已删除'
  })
}

async function run(action: () => Promise<void>) { saving.value = true; error.value = ''; notice.value = ''; try { await action(); if (!disposed) await load() } catch (reason) { if (!disposed) error.value = message(reason) } finally { if (!disposed) saving.value = false } }
function message(reason: unknown) { return reason instanceof Error ? reason.message : '操作失败' }
onMounted(load)
onBeforeUnmount(() => { disposed = true; selectionVersion.value++; clearPasswordDraft(); createForm.value.password = '' })
</script>

<template>
  <section v-if="selfPasswordSaved" class="panel" role="status"><h2 class="mt-0">新密码已保存</h2><p class="text-muted">你的现有会话已撤销，请使用新密码重新登录。</p><a class="btn-primary" href="/login">重新登录</a></section>
  <section v-else>
    <div class="flex flex-wrap items-end justify-between gap-4"><div><h2 class="m-0 text-2xl font-800">账户</h2><p class="page-description mt-2">选择用户后，可单独调整角色、资源名单和直接授权。新用户默认全部资源开放，仍需具备相应功能权限。</p></div><button v-if="auth.can(Permissions.UsersCreate)" class="btn-primary" @click="createOpen = !createOpen">{{ createOpen ? '取消创建' : '创建用户' }}</button></div>
    <p v-if="error" class="semantic-error mt-5 p-3 text-sm" role="alert">{{ error }}</p><p v-if="notice" class="semantic-success mt-5 p-3 text-sm" role="status">{{ notice }}</p>
    <form v-if="createOpen" class="panel mt-6 grid gap-4 md:grid-cols-2 xl:grid-cols-4" @submit.prevent="createUser">
      <div><label class="label">用户名</label><input v-model="createForm.username" class="input" required minlength="3" maxlength="64" /></div>
      <div><label class="label">显示名称</label><input v-model="createForm.displayName" class="input" maxlength="128" /></div>
      <div><label class="label">初始密码</label><SecretInput v-model="createForm.password" class="input" required minlength="8" maxlength="128" autocomplete="new-password" /></div>
      <div><label class="label">角色</label><select v-if="auth.can(Permissions.RolesRead)" v-model="createForm.roleIDs" class="input min-h-11" multiple><option v-for="role in roles.filter(item => item.active)" :key="role.id" :value="role.id">{{ roleLabel(role) }}</option></select><p v-else class="text-subtle m-0 text-sm">未授予角色查看权限时，新账户使用默认只读角色。</p></div>
      <button class="btn-primary md:col-span-2 xl:col-span-4" :disabled="saving">创建账户</button>
    </form>
    <div v-if="loading" class="text-subtle mt-8">正在加载用户…</div>
    <div v-else-if="users.length === 0" class="text-subtle panel mt-8">尚无用户。</div>
    <div v-else class="mt-7 grid gap-5 xl:grid-cols-[minmax(16rem,.55fr)_minmax(32rem,1.45fr)]">
      <UserOrderList
        v-slot="{ user }"
        v-model="users"
        v-model:saving="saving"
        :can-sort="auth.can(Permissions.UsersRead) && auth.can(Permissions.UsersUpdate)"
      >
        <button
          type="button" class="semantic-list-item min-w-0 flex-1 p-3 text-left"
          :class="{ 'semantic-list-item--selected': selectedID === user.id }"
          :aria-pressed="selectedID === user.id"
          @click="selectedID = user.id"
        >
          <span class="flex items-center justify-between gap-3">
            <strong class="break-words min-w-0">{{ user.display_name }}</strong>
            <span class="status-chip" :class="user.status === 'active' ? 'status-chip--ready' : ''">{{ user.is_owner ? 'OWNER' : user.status }}</span>
          </span>
          <span class="text-subtle mt-1 block break-words text-xs">@{{ user.username }} · {{ user.roles.map(roleLabel).join('、') || '无角色' }}</span>
        </button>
      </UserOrderList>
      <section v-if="selected" class="panel">
        <div class="flex items-start justify-between gap-4"><div><h2 class="m-0">{{ selected.display_name }}</h2><p class="text-subtle mt-1 text-sm">@{{ selected.username }} · 创建于 {{ new Date(selected.created_at).toLocaleString() }}</p></div><span v-if="selected.is_owner" class="status-chip status-chip--planned">实例 Owner</span></div>
        <div class="mt-6 grid gap-5 md:grid-cols-2">
          <form class="space-y-3" @submit.prevent="saveProfile"><div><label class="label" for="user-display-name">显示名称</label><input id="user-display-name" v-model="editDisplayName" class="input" :disabled="!auth.can(Permissions.UsersUpdate) || saving" /></div><p class="text-subtle m-0 text-xs">保存资料仅更新显示名称，修改密码请点击下方“保存新密码”。</p><button v-if="auth.can(Permissions.UsersUpdate)" class="btn-secondary w-full" :disabled="saving">保存资料</button></form>
          <form v-if="auth.can(Permissions.RolesRead)" class="space-y-3" @submit.prevent="saveRoles"><div><label class="label">角色（功能权限并集）</label><select v-model="editRoleIDs" class="input min-h-28" multiple :disabled="!canEditAuthorization || saving"><option v-for="role in roles.filter(item => item.active)" :key="role.id" :value="role.id">{{ roleLabel(role) }} · {{ role.code }}</option></select></div><button v-if="auth.can(Permissions.RolesAssign)" class="btn-secondary w-full" :disabled="saving || !canEditAuthorization">保存角色</button></form>
        </div>
        <form v-if="canResetPassword" class="semantic-divider mt-6 border-t pt-5" aria-labelledby="user-password-title" @submit.prevent="resetUserPassword">
          <h3 id="user-password-title" class="mt-0 text-sm">修改密码</h3>
          <p class="text-subtle text-xs">保存后，{{ selected.username }} 的现有登录会话会被撤销。</p>
          <div class="grid gap-3 md:grid-cols-2">
            <div>
              <label class="label" for="user-new-password">账号 {{ selected.username }} 的新密码</label>
              <SecretInput id="user-new-password" v-model="resetPassword" class="input" minlength="8" maxlength="128" required autocomplete="new-password" placeholder="输入至少 8 位的新密码" :disabled="passwordInputsLocked" :reset-key="selectionVersion" />
            </div>
            <div>
              <label class="label" for="user-current-password">当前登录账号<template v-if="auth.user?.username">（{{ auth.user.username }}）</template>的 Server 密码</label>
              <SecretInput id="user-current-password" v-model="currentPassword" class="input" required autocomplete="current-password" placeholder="输入你登录 OhMyCine Server 用的密码" aria-describedby="user-password-feedback" :disabled="passwordInputsLocked" :reset-key="selectionVersion" />
            </div>
          </div>
          <p v-if="passwordError" id="user-password-feedback" class="semantic-error mb-0 mt-3 p-3 text-sm" role="alert">{{ passwordError }}</p>
          <p v-else id="user-password-feedback" class="text-muted mb-0 mt-3 text-xs" role="status">
            <template v-if="!currentPassword">请填写你登录 OhMyCine Server 使用的密码，以确认这次修改。</template>
            <template v-else-if="!resetPassword">请填写所选账号的新密码。</template>
            <template v-else>新密码尚未保存，请点击“保存新密码”。</template>
          </p>
          <button type="submit" class="btn-primary mt-3" :disabled="saving || !passwordFormComplete">保存新密码</button>
        </form>
        <section class="semantic-divider mt-6 border-t pt-5" aria-labelledby="user-permissions-title">
          <h3 id="user-permissions-title" class="mb-4 mt-0 text-lg">权限设置</h3>
          <UserResourceAccessPanel :key="selected.id" :user-id="selected.id" :editable="canEditAuthorization" :read-only-reason="authorizationReadOnlyReason" :refresh-key="resourceRefreshKey" :busy="saving" @options="onResourceOptions" />
        </section>
        <form class="semantic-divider mt-6 border-t pt-5" @submit.prevent="saveAuthorizationRules">
          <div class="flex flex-wrap items-start justify-between gap-3"><div><h3 class="m-0 text-sm">直接功能授权（高级）</h3><p class="text-subtle mt-1 text-xs">保留原有允许与拒绝规则。资源名单不授予功能权限，直接允许也不能绕过名单；拒绝始终优先。</p></div><button v-if="auth.can(Permissions.RolesAssign)" class="btn-secondary" type="button" :disabled="!canEditAuthorization || saving || !permissionCatalog.length" @click="addAuthorizationRule">添加规则</button></div>
          <div v-if="editRules.length" class="mt-4 space-y-3">
            <fieldset v-for="(rule, index) in editRules" :key="index" class="m-0 grid min-w-0 gap-2 rounded-lg border border-[var(--border-subtle)] p-3 md:grid-cols-2" :disabled="!canEditAuthorization || saving">
              <legend class="text-subtle px-1 text-xs">规则 {{ index + 1 }}</legend>
              <label><span class="label">功能权限</span><select v-model="rule.permission_code" class="input"><option v-if="!permissionCatalog.some(item => item.code === rule.permission_code)" :value="rule.permission_code">{{ rule.permission_code }}</option><option v-for="permission in permissionCatalog" :key="permission.code" :value="permission.code">{{ permission.name }} · {{ permission.code }}</option></select></label>
              <label><span class="label">授权效果</span><select v-model="rule.effect" class="input"><option value="allow">允许</option><option value="deny">拒绝</option></select></label>
              <label><span class="label">资源范围</span><select v-model="rule.resource_type" class="input" @change="changeRuleResourceType(rule)"><option value="">全局</option><option value="media_library">媒体库</option><option value="downloader">下载器</option><option value="site">站点</option></select></label>
              <label v-if="rule.resource_type"><span class="label">资源名称</span><select v-model="rule.resource_id" class="input" required :disabled="!resourceOptions"><option value="" disabled>{{ resourceOptions ? '请选择资源' : '正在读取资源名称…' }}</option><option v-for="option in ruleOptions(rule)" :key="option.id" :value="option.id" :disabled="!canChooseRuleResource(rule, option.id, option.deleted, option.status)">{{ option.name }} · {{ resourceTypeLabel(option.type) }} · {{ resourceStatusLabel(option) }}</option></select></label>
              <p v-else class="text-subtle mb-0 mt-7 text-xs">此规则适用于该功能的全部资源。</p>
              <button v-if="auth.can(Permissions.RolesAssign)" class="btn-danger justify-self-start" type="button" @click="removeAuthorizationRule(index)">移除规则</button>
            </fieldset>
          </div><p v-else class="text-subtle mt-4 text-sm">未配置直接规则，完全继承角色权限。</p>
          <button v-if="auth.can(Permissions.RolesAssign)" class="btn-secondary mt-4" :disabled="saving || !canEditAuthorization || editRules.some(rule => Boolean(rule.resource_type) && !rule.resource_id)">保存直接授权</button>
        </form>
        <div class="semantic-divider mt-6 flex flex-wrap gap-3 border-t pt-5"><button v-if="selected.status === 'active' && auth.can(Permissions.UsersDisable)" class="btn-danger" :disabled="saving || selected.is_owner || selected.id === auth.user?.id" @click="toggleEnabled">停用账户</button><button v-else-if="selected.status === 'disabled' && auth.can(Permissions.UsersUpdate)" class="btn-secondary" :disabled="saving || selected.id === auth.user?.id" @click="toggleEnabled">启用账户</button><button v-if="auth.can(Permissions.UsersDelete)" class="btn-danger" :disabled="saving || selected.is_owner || selected.id === auth.user?.id" @click="deleteUser">删除账户</button></div>
      </section>
    </div>
  </section>
</template>
