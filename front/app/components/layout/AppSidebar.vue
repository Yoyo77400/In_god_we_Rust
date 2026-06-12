<template>
  <aside
    class="sticky top-0 h-screen flex flex-col bg-[#0f1117] border-r border-white/6 overflow-hidden z-50 shrink-0"
    :style="{ width: isExpanded ? '220px' : '72px', transition: 'width 0.3s ease' }"
    @mouseenter="onMouseEnter"
    @mouseleave="onMouseLeave"
  >
    <!-- Brand -->
    <div
      class="flex items-center gap-3 shrink-0 px-[17px] pt-5 pb-4 cursor-pointer"
      @click="togglePin"
    >
      <NuxtLink
        to="/encherir"
        class="block w-[34px] h-[34px] rounded-full bg-[#f2ff00] shadow-[0_0_20px_rgba(242,255,0,0.35)] shrink-0"
        aria-label="Accueil enchères"
        @click.stop
      />
      <span
        v-show="isExpanded"
        class="ethnocentric text-foreground text-lg font-bold whitespace-nowrap"
        title="In God We Rust"
      >
        IGWR
      </span>
    </div>

    <nav class="flex flex-col gap-1 px-[17px]" aria-label="Navigation enchères">
      <NuxtLink
        v-for="item in mainItems"
        :key="item.to"
        :to="item.to"
        class="sidebar-link"
        :class="isExpanded ? 'px-2' : 'justify-center'"
        :title="item.label"
      >
        <Icon :name="item.icon" class="text-xl shrink-0" />
        <span v-show="isExpanded" class="text-sm whitespace-nowrap">{{ item.label }}</span>
      </NuxtLink>
    </nav>
  </aside>
</template>

<script setup lang="ts">
interface SidebarItem {
  label: string
  to: string
  icon: string
}

const isExpanded = ref(false)
const isPinned = ref(false)

function togglePin() {
  isPinned.value = !isPinned.value
  isExpanded.value = isPinned.value
}

function onMouseEnter() {
  isExpanded.value = true
}

function onMouseLeave() {
  if (!isPinned.value) {
    isExpanded.value = false
  }
}

const mainItems: SidebarItem[] = [
  { label: 'Enchérir', to: '/encherir', icon: 'ph:gavel' },
  { label: 'Enchères', to: '/encheres', icon: 'ph:list-magnifying-glass' },
  { label: 'Gagnants', to: '/gagnants', icon: 'ph:trophy' },
  { label: 'Monitoring', to: '/monitoring', icon: 'ph:pulse' },
]
</script>

<style scoped>
.sidebar-link {
  display: flex;
  align-items: center;
  gap: 0.75rem;
  height: 42px;
  border-radius: 8px;
  background: transparent;
  color: rgba(255, 255, 255, 0.7);
  text-decoration: none;
  cursor: pointer;
  transition: all 0.2s ease;
  flex-shrink: 0;
}

.sidebar-link:hover {
  color: #ffffff;
  background: rgba(255, 255, 255, 0.06);
}

.sidebar-link.router-link-active {
  color: #ffffff;
  background: rgba(255, 255, 255, 0.08);
}
</style>
