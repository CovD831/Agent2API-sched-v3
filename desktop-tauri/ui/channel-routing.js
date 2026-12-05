/* Agent2API · 统一路由中心（三视图真融合：路由编排 / 供给与 IP 池 / 排障与回放） */
/* global wbApp, wbI18n, wbProviders, wbConfirm */

(() => {
  const PAGE_KEY = 'routing';
  const HOST_ID = 'page-channel-routing';
  const VIEW_STORAGE_KEY = 'workbuddy-routing-view-v2';
  const VALID_VIEWS = ['orchestrate', 'supply', 'diagnose'];
  const MAX_RULES = 256;
  const MAX_CHANNELS = 64;
  const MAX_WEIGHT = 10000;
  const WEIGHT_PRESETS = [100, 70, 50, 30, 10];
  const MATCH_LABELS = { exact: '精确', prefix: '前缀', glob: '通配符', default: '兜底' };
  const TIER_PILLS = [
    { tier: 0, label: '主力 T0' },
    { tier: 1, label: '备用 T1' },
    { tier: 2, label: '兜底 T2' },
  ];

  const t = (text, vars) => (window.wbI18n?.t ? window.wbI18n.t(text, vars) : String(text || ''));
  const esc = value => (window.wbApp?.esc
    ? window.wbApp.esc(value)
    : String(value ?? '').replace(/[&<>"']/g, ch => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
    }[ch])));
  const toast = (msg, type = 'ok') => window.wbApp?.toast?.(msg, type);

  function describeError(error) {
    if (!error) return t('操作失败');
    if (typeof error === 'string') return error;
    if (error instanceof Error && error.message) return error.message;
    if (typeof error === 'object' && typeof error.message === 'string' && error.message) return error.message;
    return String(error);
  }

  async function apiRequest(method, path, body) {
    const internals = window.__TAURI_INTERNALS__;
    if (internals && typeof internals.invoke === 'function') {
      return internals.invoke('api_request', {
        request: { method, path, body: body === undefined ? null : body },
      });
    }
    const headers = { Accept: 'application/json' };
    try {
      const extra = await window.workbuddyDesktop?.directCredentials?.();
      if (extra && typeof extra === 'object') Object.assign(headers, extra);
    } catch { /* 退回同源 cookie */ }
    const init = { method, headers, credentials: 'same-origin' };
    if (body !== undefined && body !== null) {
      headers['Content-Type'] = 'application/json';
      init.body = JSON.stringify(body);
    }
    const res = await fetch(path, init);
    const json = await res.json().catch(() => null);
    if (!res.ok || (json && json.success === false)) {
      throw new Error((json && (json.error || json.message)) || `HTTP ${res.status}`);
    }
    return json && Object.prototype.hasOwnProperty.call(json, 'data') ? json.data : json;
  }

  function deepClone(v) { try { return JSON.parse(JSON.stringify(v)); } catch { return v; } }
  function isPlainObject(v) { return Boolean(v) && typeof v === 'object' && !Array.isArray(v); }
  function toInt(v, fb = 0) { const n = Number(v); return Number.isFinite(n) ? Math.trunc(n) : fb; }

  // ─── 治理策略元数据（按供应商聚合使用）──────────────────────

  const GOV_SPECS = [
    {
      key: 'accountDailyCap',
      shortTag: '日限',
      title: '自然日上限',
      desc: '按北京时间零点重置，限制单账号每日请求数 / Token / 净有效 Token。',
      topEnabled: false,
      defaultRule: () => ({
        default: 200,
        defaultHard: 260,
        unsubscribed: 60,
        maxDailyTokens: 0,
        maxDailyEffectiveTokens: 1600000,
        softDrain: true,
      }),
      fields: [
        { path: 'default', label: '日请求软限 (0=不限)', type: 'number', min: 0 },
        { path: 'defaultHard', label: '日请求硬刹车', type: 'number', min: 0 },
        { path: 'unsubscribed', label: '未订阅号日限', type: 'number', min: 0 },
        { path: 'maxDailyTokens', label: '日总 Token 上限', type: 'number', min: 0 },
        { path: 'maxDailyEffectiveTokens', label: '日净有效 Token 上限', type: 'number', min: 0 },
        { path: 'softDrain', label: '软排水（保老会话）', type: 'bool' },
      ],
    },
    {
      key: 'providerShareTarget',
      shortTag: '份额',
      title: '滚动份额封顶',
      desc: '限制该供应商在滚动窗口内的全局转发占比（如 85%），避免单渠道过载；分时段规则可在高级 JSON 调整。',
      topEnabled: true,
      defaultRule: () => ({ default: 85, windowMinutes: 15, preserveSticky: true }),
      fields: [
        { path: 'default', label: '最大份额 % (100=不限)', type: 'number', min: 0, max: 100 },
        { path: 'windowMinutes', label: '滚动窗口 (分钟)', type: 'number', min: 1, max: 1440 },
        { path: 'preserveSticky', label: '封顶时保留老会话粘滞', type: 'bool' },
      ],
    },
    {
      key: 'accountSleepShift',
      shortTag: '作息',
      title: '拟人化作息与睡眠轮班',
      desc: '给账号分配夜间睡眠、日内小憩与每周休假，并保障最少在线保底账号数。',
      topEnabled: true,
      defaultRule: () => ({
        enabled: true,
        sleepHours: 8,
        windowStartBjHour: 0,
        windowSpanHours: 11,
        minActiveAccounts: 20,
        offDaysPerWeek: 1,
        softDrainGraceMinutes: 15,
        alignBackgroundTasks: true,
      }),
      fields: [
        { path: 'sleepHours', label: '每日睡眠 (小时)', type: 'number', min: 0, max: 20 },
        { path: 'windowStartBjHour', label: '入睡起始 (北京时)', type: 'number', min: 0, max: 23 },
        { path: 'windowSpanHours', label: '分散跨度 (小时)', type: 'number', min: 1, max: 24 },
        { path: 'minActiveAccounts', label: '最少在线保底账号', type: 'number', min: 0 },
        { path: 'offDaysPerWeek', label: '每周休假天数', type: 'number', min: 0, max: 6 },
        { path: 'softDrainGraceMinutes', label: '软排水宽限 (分钟)', type: 'number', min: 0 },
        { path: 'alignBackgroundTasks', label: '休眠期静默签到/查余额', type: 'bool' },
      ],
    },
    {
      key: 'accountUsageRhythm',
      shortTag: '节律',
      title: '使用节律与疲劳长休眠',
      desc: '限制单号小时软/硬上限、活跃-休息波段与连续活跃疲劳长休。',
      topEnabled: true,
      defaultRule: () => ({
        enabled: true,
        maxPerHour: 40,
        hardMaxPerHour: 70,
        burstMinutes: 25,
        restMinutes: 15,
        maxActiveSpanMinutes: 180,
        fatigueRestMinutes: 120,
        minIntervalMs: 1500,
        minActiveAccounts: 20,
      }),
      fields: [
        { path: 'maxPerHour', label: '每小时软限', type: 'number', min: 0 },
        { path: 'hardMaxPerHour', label: '每小时硬限', type: 'number', min: 0 },
        { path: 'burstMinutes', label: '单波活跃 (分钟)', type: 'number', min: 0 },
        { path: 'restMinutes', label: '单波休息 (分钟)', type: 'number', min: 0 },
        { path: 'maxActiveSpanMinutes', label: '疲劳触发跨度 (分)', type: 'number', min: 0 },
        { path: 'fatigueRestMinutes', label: '疲劳长休 (分钟)', type: 'number', min: 0 },
        { path: 'minIntervalMs', label: '最小请求间隔 (ms)', type: 'number', min: 0 },
        { path: 'minActiveAccounts', label: '最少在线保底账号', type: 'number', min: 0 },
      ],
    },
  ];

  function readInitialView() {
    try {
      const saved = localStorage.getItem(VIEW_STORAGE_KEY);
      if (saved && VALID_VIEWS.includes(saved)) return saved;
    } catch { /* 忽略 */ }
    return 'orchestrate';
  }

  function rememberView(view) {
    try { localStorage.setItem(VIEW_STORAGE_KEY, view); } catch { /* 忽略 */ }
  }

  // ─── 统一状态 ───────────────────────────────────────────────

  const model = {
    view: readInitialView(), // 'orchestrate' | 'supply' | 'diagnose'
    diagnoseSub: 'resolve',  // 'resolve' | 'replay'
    classicOverlay: '',      // '' | 'special' | 'errors'（按需打开原版错误处理/特殊路由/虚拟组）

    loading: false,
    saving: false,
    loaded: false,
    loadError: '',
    saveError: '',
    conflictError: false,

    // View 1: 路由编排（全局策略 + 渠道路由规则）
    globalRouting: {
      routingStrategy: 'order',
      routingSticky: 'auto',
      routingFailoverBackoff: true,
      routingSink: true,
      routingBreakerEnabled: false,
      routingBreakerThreshold: 5,
      routingBreakerTimeoutSeconds: 60,
      routingBreakerSuccessThreshold: 2,
    },
    globalRoutingSnapshot: '',
    savingGlobal: false,

    revision: '',
    serverSnapshot: '',
    draft: { enabled: false, rules: [] },
    availableProviders: [],
    selectedOrchestrate: 'rule:0', // '__global__' | 'rule:<idx>'
    ruleSearch: '',
    clearStickyOnSave: true,
    showAdvanced: false,
    quickModel: '',
    quickMatchType: 'prefix',
    quickBusy: false,
    inlineResolveModel: '',
    inlineResolveResult: null,
    inlineResolveError: '',
    inlineResolveBusy: false,

    // View 2: 供给与 IP 池（按供应商聚合 + 全部 IP 池）
    selectedSupply: '__pool__', // '__pool__' | '<providerId>'
    ipLoading: false,
    ipError: '',
    proxyPoolItems: [],
    proxyAccounts: [],
    distProvider: 'all',
    distMode: 'fill_unassigned',
    distOnlyEnabled: true,
    distBusy: false,
    distPreview: null,
    showBatchImport: false,
    batchImportText: '',
    batchImportBusy: false,
    testingAll: false,
    testAllStop: false,
    testAllProgress: '',
    testingProxyId: '',
    busyProxyId: '',

    govLoading: false,
    govError: '',
    govConfigs: {},
    govProvidersProbe: {},
    govDrafts: {},
    govServerSnapshots: {},
    govJsonKey: '', // 若展开某项高级 JSON 编辑器
    govJsonText: '',
    govSaving: false,

    // View 3: 排障 & 回放
    resolveInput: '',
    resolveLoading: false,
    resolveError: '',
    resolveResult: null,
    probeLoading: false,
    probeError: '',
    probe: null,
    customProviders: [],
    customBusyId: '',
  };

  let hostListenersBound = false;
  let pollTimer = null;
  let replayWrapped = false;

  // ─── 渠道路由归一化与校验 ────────────────────────────────────

  function normalizeTarget(raw) {
    const provider = String(raw?.provider || '').trim().toLowerCase();
    const priority = toInt(raw?.priority, 0);
    const weightNum = Number(raw?.weight);
    const weight = Number.isFinite(weightNum) ? Math.max(0, Math.min(MAX_WEIGHT, Math.trunc(weightNum))) : 100;
    const upstreamModel = typeof raw?.upstreamModel === 'string' && raw.upstreamModel.trim() ? raw.upstreamModel.trim() : '';
    const ignoreLowCache = raw?.ignoreLowCache === true ? true : raw?.ignoreLowCache === false ? false : null;
    return { provider, priority, weight, enabled: raw?.enabled !== false, upstreamModel, ignoreLowCache };
  }

  function normalizeRule(raw, idx) {
    const id = String(raw?.id || `rule-${idx + 1}`).trim() || `rule-${idx + 1}`;
    const name = String(raw?.name || '').trim();
    const pattern = String(raw?.pattern || '').trim();
    const rawMatch = String(raw?.matchType || '').trim();
    const matchType = ['exact', 'prefix', 'glob', 'default'].includes(rawMatch)
      ? rawMatch
      : (!pattern || pattern === '*' || pattern.toLowerCase() === 'default')
        ? 'default'
        : (pattern.includes('*') || pattern.includes('?')) ? 'glob' : 'exact';
    return {
      id,
      name,
      enabled: raw?.enabled !== false,
      matchType,
      pattern: matchType === 'default' && !pattern ? '*' : pattern,
      priority: toInt(raw?.priority, 0),
      ignoreLowCache: raw?.ignoreLowCache === true,
      channels: Array.isArray(raw?.channels) ? raw.channels.map(normalizeTarget) : [],
    };
  }

  function normalizeConfig(raw) {
    return {
      enabled: raw?.enabled === true,
      rules: Array.isArray(raw?.rules) ? raw.rules.map(normalizeRule) : [],
    };
  }

  function serializeForPayload(cfg) {
    return {
      enabled: cfg.enabled === true,
      rules: cfg.rules.map(rule => ({
        id: String(rule.id || '').trim(),
        name: String(rule.name || '').trim(),
        enabled: rule.enabled !== false,
        matchType: rule.matchType || 'exact',
        pattern: rule.matchType === 'default' && !String(rule.pattern || '').trim() ? '*' : String(rule.pattern || '').trim(),
        priority: toInt(rule.priority, 0),
        ignoreLowCache: rule.ignoreLowCache === true,
        channels: (rule.channels || []).map(ch => {
          const item = {
            provider: String(ch.provider || '').trim().toLowerCase(),
            priority: toInt(ch.priority, 0),
            weight: toInt(ch.weight, 100),
            enabled: ch.enabled !== false,
          };
          const um = String(ch.upstreamModel || '').trim();
          if (um) item.upstreamModel = um;
          if (ch.ignoreLowCache === true || ch.ignoreLowCache === false) item.ignoreLowCache = ch.ignoreLowCache;
          return item;
        }),
      })),
    };
  }

  function snapshotString(cfg) { return JSON.stringify(serializeForPayload(cfg)); }
  function isDirty() { return model.loaded && snapshotString(model.draft) !== model.serverSnapshot; }
  function isGlobalDirty() { return Boolean(model.globalRoutingSnapshot) && JSON.stringify(model.globalRouting) !== model.globalRoutingSnapshot; }

  function selectedRuleIndex() {
    if (!model.selectedOrchestrate.startsWith('rule:')) return -1;
    const idx = Number(model.selectedOrchestrate.slice(5));
    return Number.isInteger(idx) && idx >= 0 && idx < model.draft.rules.length ? idx : -1;
  }

  function ruleUsesAdvanced(rule) {
    if (!rule) return false;
    if (rule.ignoreLowCache || Number(rule.priority) !== 0) return true;
    return (rule.channels || []).some(ch => Boolean(ch.upstreamModel) || ch.ignoreLowCache !== null || ![0, 1, 2].includes(Number(ch.priority)));
  }

  // ─── 供应商目录、模型清单与实时健康索引 ──────────────────────

  function allProviderOptions() {
    const map = new Map();
    const put = (id, info) => {
      const key = String(id || '').trim().toLowerCase();
      if (!key) return;
      const prev = map.get(key) || { id: key, label: key, accountCount: 0, custom: key.startsWith('custom-'), enabled: true };
      map.set(key, {
        id: key,
        label: info.label || prev.label || key,
        accountCount: Number.isFinite(info.accountCount) ? info.accountCount : prev.accountCount,
        custom: info.custom ?? prev.custom,
        enabled: info.enabled ?? prev.enabled,
      });
    };
    for (const p of model.availableProviders || []) put(p.id, { label: p.label, accountCount: Number(p.accountCount) || 0, custom: p.custom === true });
    for (const p of (window.wbProviders?.all?.() || [])) put(p.id, { label: p.label, accountCount: Number(p.count) || 0, custom: false });
    const customs = model.customProviders.length ? model.customProviders : (window.wbProviders?.customList?.() || []);
    for (const cp of customs) put(cp.id, { label: cp.name || cp.id, custom: true, enabled: cp.enabled !== false });
    for (const p of (model.probe?.providers || [])) put(p.provider, { accountCount: Number(p.total_nodes) || 0 });
    for (const rule of model.draft.rules || []) {
      for (const ch of rule.channels || []) {
        if (ch.provider && !map.has(ch.provider.toLowerCase())) put(ch.provider, { label: ch.provider, accountCount: 0 });
      }
    }
    return [...map.values()].sort((a, b) => {
      if ((b.accountCount > 0) !== (a.accountCount > 0)) return b.accountCount > 0 ? 1 : -1;
      if (a.custom !== b.custom) return a.custom ? 1 : -1;
      return a.label.localeCompare(b.label, 'zh-CN');
    });
  }

  function providerLabel(id) {
    const key = String(id || '').trim().toLowerCase();
    if (!key) return '';
    const opt = allProviderOptions().find(item => item.id === key);
    return (opt && opt.label) || window.wbProviders?.labelOf?.(key) || key;
  }

  function knownModels() {
    const set = new Set();
    const sessionModels = window.wbApp?.getState?.()?.session?.models;
    if (Array.isArray(sessionModels)) {
      for (const m of sessionModels) {
        const id = typeof m === 'string' ? m : m?.id;
        if (id && typeof id === 'string') set.add(id.trim());
      }
    }
    for (const rule of model.draft.rules || []) {
      if (rule.matchType === 'exact' && rule.pattern) set.add(rule.pattern.trim());
    }
    return [...set].filter(Boolean).sort((a, b) => a.localeCompare(b));
  }

  /** 汇总单个提供商的实时调度态、治理清醒数、IP 分布态与通道熔断态 */
  function providerLiveStatus(providerId) {
    const key = String(providerId || '').trim().toLowerCase();
    const probeProv = (model.probe?.providers || []).find(p => String(p.provider || '').toLowerCase() === key) || null;
    const govProv = model.govProvidersProbe?.[key] || model.probe?.governance?.providers?.[key] || null;
    const groups = Array.isArray(probeProv?.proxy_groups) ? probeProv.proxy_groups : [];
    const directNodes = groups.filter(g => !g.proxy_group || String(g.proxy_group).toLowerCase() === 'direct').reduce((a, g) => a + (Number(g.routable_nodes) || 0), 0);
    const ipGroupCount = groups.filter(g => g.proxy_group && String(g.proxy_group).toLowerCase() !== 'direct').length;
    const degradedIps = groups.filter(g => g.wave_degraded).length;
    const openChannels = (model.probe?.channels || []).filter(c => String(c.provider || '').toLowerCase() === key && c.state === 'open').length;
    const demotedChannels = (model.probe?.channels || []).filter(c => String(c.provider || '').toLowerCase() === key && c.state === 'demoted').length;
    const total = probeProv ? Number(probeProv.total_nodes) || 0 : (allProviderOptions().find(o => o.id === key)?.accountCount || 0);
    const routable = probeProv ? Number(probeProv.enabled_routable) || 0 : 0;
    const awake = govProv && Number.isFinite(govProv.awakeActive) ? Number(govProv.awakeActive) : routable;
    const enabledPool = (model.proxyPoolItems || []).filter(it => it.enabled !== false && it.sourceEnabled !== false).length;
    return {
      key,
      total,
      routable,
      awake,
      inflight: Number(probeProv?.inflight) || 0,
      ttftMs: Number(probeProv?.mean_ewma_ttft_ms) || 0,
      waveDegraded: probeProv?.wave_degraded === true,
      groups,
      ipGroupCount,
      directNodes,
      degradedIps,
      enabledPool,
      openChannels,
      demotedChannels,
      govProv,
      probeProv,
    };
  }

  function ruleAlertLevel(rule) {
    if (!rule || !rule.enabled) return '';
    let level = '';
    for (const ch of (rule.channels || [])) {
      if (!ch.enabled || !ch.provider) continue;
      const st = providerLiveStatus(ch.provider);
      if (st.openChannels > 0 || st.degradedIps > 0) return 'danger';
      if (st.routable === 0 || (st.directNodes > 0 && st.enabledPool > 0) || st.demotedChannels > 0) level = 'warn';
    }
    return level;
  }

  function validateDraft(cfg) {
    const errors = [];
    const rules = cfg.rules || [];
    if (rules.length > MAX_RULES) errors.push(`规则数量不能超过 ${MAX_RULES} 条`);
    const seenIds = new Set();
    rules.forEach((rule, idx) => {
      const label = rule.name || rule.pattern || rule.id || `#${idx + 1}`;
      const id = String(rule.id || '').trim();
      if (!id) errors.push(`规则「${label}」缺少规则标识 id`);
      else if (id.length > 128 || !/^[A-Za-z0-9._-]+$/.test(id)) errors.push(`规则标识「${id}」无效：仅允许 ASCII 字母、数字与 -_.`);
      else if (seenIds.has(id.toLowerCase())) errors.push(`规则标识「${id}」重复`);
      else seenIds.add(id.toLowerCase());
      if (rule.matchType !== 'default' && !String(rule.pattern || '').trim()) errors.push(`规则「${label}」的匹配模式不能为空`);
      const channels = rule.channels || [];
      if (channels.length > MAX_CHANNELS) errors.push(`规则「${label}」渠道数不能超过 ${MAX_CHANNELS} 个`);
      const seenProviders = new Set();
      let enabledCount = 0;
      for (const ch of channels) {
        const prov = String(ch.provider || '').trim().toLowerCase();
        if (!prov) { errors.push(`规则「${label}」存在未选择提供商的渠道行`); continue; }
        if (seenProviders.has(prov)) errors.push(`规则「${label}」内提供商「${providerLabel(prov)}」重复`);
        else seenProviders.add(prov);
        const w = Number(ch.weight);
        if (ch.enabled) {
          if (!Number.isInteger(w) || w < 1 || w > MAX_WEIGHT) errors.push(`规则「${label}」中「${providerLabel(prov)}」权重须为 1~${MAX_WEIGHT} 整数`);
          enabledCount += 1;
        } else if (!Number.isInteger(w) || w < 0 || w > MAX_WEIGHT) {
          errors.push(`规则「${label}」中「${providerLabel(prov)}」权重不能超过 ${MAX_WEIGHT}`);
        }
      }
      if (rule.enabled && enabledCount === 0) errors.push(`已启用的规则「${label}」至少需要 1 个启用的渠道`);
    });
    return errors;
  }

  function tierGroupsForRule(rule) {
    const enabled = (rule?.channels || []).filter(ch => ch.enabled && ch.provider);
    const tiers = new Map();
    for (const ch of enabled) {
      const tier = toInt(ch.priority, 0);
      if (!tiers.has(tier)) tiers.set(tier, []);
      tiers.get(tier).push(ch);
    }
    return [...tiers.entries()].sort((a, b) => a[0] - b[0]).map(([tier, items]) => {
      const sum = items.reduce((acc, item) => acc + Math.max(0, Number(item.weight) || 0), 0);
      return {
        tier,
        totalWeight: sum,
        items: items.map(item => ({
          ...item,
          pct: sum > 0 ? Math.round((Math.max(0, Number(item.weight) || 0) / sum) * 1000) / 10 : 0,
        })),
      };
    });
  }

  function compactRuleSummary(rule) {
    const groups = tierGroupsForRule(rule);
    if (!groups.length) return t('无启用渠道');
    return groups.map(group => {
      const body = group.items.map(item => `${providerLabel(item.provider)}${group.items.length > 1 ? ` ${Math.round(item.pct)}%` : ''}`).join(' + ');
      return `T${group.tier}: ${body}`;
    }).join(' → ');
  }

  function formatPct(v) { const n = Number(v); return Number.isFinite(n) ? `${n.toFixed(n % 1 === 0 ? 0 : 1)}%` : '—'; }
  function formatMs(v) { const n = Number(v); return (!Number.isFinite(n) || n <= 0) ? '—' : (n >= 1000 ? `${(n / 1000).toFixed(2)}s` : `${Math.round(n)}ms`); }
  function formatRemaining(untilMs, nowMs) {
    const diff = Number(untilMs) - nowMs;
    if (!Number.isFinite(diff) || diff <= 0) return '—';
    const secs = Math.ceil(diff / 1000);
    return secs < 60 ? `${secs}s` : `${Math.floor(secs / 60)}m${secs % 60 ? `${secs % 60}s` : ''}`;
  }

  // ─── 视图模式切换与原版回放/特殊规则按需桥接 ──────────────────

  function isUsingClassicSurface() {
    return Boolean(model.classicOverlay) || (model.view === 'diagnose' && model.diagnoseSub === 'replay');
  }

  function syncRoutingView() {
    const container = document.querySelector('.content-inner');
    if (!container) return;
    if (window.wbApp?.currentPage === PAGE_KEY) {
      container.dataset.routingView = isUsingClassicSurface() ? 'classic' : 'hub';
    } else {
      delete container.dataset.routingView;
    }
  }

  function ensureHost() {
    let section = document.getElementById(HOST_ID);
    if (section && section.isConnected) {
      syncRoutingView();
      return section;
    }
    const container = document.querySelector('.content-inner');
    if (!container) return null;
    section = document.createElement('section');
    section.id = HOST_ID;
    section.className = 'cr-hub-host';
    section.dataset.routingHub = '1';
    container.appendChild(section);
    hostListenersBound = false;
    bindHostListeners(section);
    syncRoutingView();
    return section;
  }

  /** 切换原版 React 面板内部的「路由配置 / 请求回放」模式，避免用户再多点一次 */
  function syncClassicInternalMode(wantReplay) {
    window.requestAnimationFrame(() => {
      const bar = document.querySelector('.page[data-page="routing"] .routing-page-bar');
      if (bar) {
        const targetLabel = wantReplay ? '请求回放' : '路由配置';
        const btn = [...bar.querySelectorAll('button, [role="radio"]')].find(el => (el.textContent || '').includes(targetLabel));
        if (btn && btn.getAttribute('aria-checked') !== 'true' && btn.dataset.pressed !== 'true') {
          btn.click();
        }
      }
      window.dispatchEvent(new Event('resize'));
    });
  }

  function switchView(nextView, { persist = true, refresh = true } = {}) {
    if (!VALID_VIEWS.includes(nextView)) return;
    model.view = nextView;
    model.classicOverlay = '';
    if (persist) rememberView(nextView);
    ensureHost();
    syncRoutingView();
    render();
    if (!refresh) return;
    if (nextView === 'supply') {
      void Promise.all([loadIpPool({ silent: true }), loadGovernance({ silent: true }), loadProbeAndCustom({ silent: true })]);
    } else if (nextView === 'diagnose') {
      if (model.diagnoseSub === 'replay') {
        void window.wbRoutingPanel?.load?.();
        syncClassicInternalMode(true);
      } else {
        void loadProbeAndCustom({ silent: true });
      }
    }
  }

  function openSupplyForProvider(providerId) {
    model.view = 'supply';
    model.classicOverlay = '';
    model.selectedSupply = providerId || '__pool__';
    model.distProvider = providerId || 'all';
    model.distPreview = null;
    model.govJsonKey = '';
    rememberView('supply');
    ensureHost();
    syncRoutingView();
    render();
    void Promise.all([loadIpPool({ silent: true }), loadGovernance({ silent: true }), loadProbeAndCustom({ silent: true })]);
  }

  function openClassicOverlay(kind) {
    model.classicOverlay = kind; // 'special' | 'errors'
    ensureHost();
    syncRoutingView();
    render();
    void window.wbRoutingPanel?.load?.();
    syncClassicInternalMode(false);
    if (kind === 'errors') {
      window.requestAnimationFrame(() => window.dispatchEvent(new Event('wb:routing-errors-open')));
    }
  }

  function hookClassicDeepLinks() {
    if (replayWrapped) return;
    const panel = window.wbRoutingPanel;
    if (!panel || typeof panel.openReplay !== 'function') return;
    const orig = panel.openReplay.bind(panel);
    panel.openReplay = async function (...args) {
      model.view = 'diagnose';
      model.diagnoseSub = 'replay';
      model.classicOverlay = '';
      ensureHost();
      syncRoutingView();
      render();
      return orig(...args);
    };
    replayWrapped = true;
  }

  // ─── 诊断汇总与顶栏芯片 ─────────────────────────────────────

  function ipDiagnostics() {
    const accounts = model.proxyAccounts || [];
    const poolById = new Map((model.proxyPoolItems || []).map(item => [item.id, item]));
    let enabledAcc = 0, boundValid = 0, direct = 0, rotate = 0, broken = 0;
    for (const acc of accounts) {
      if (acc.enabled === false) continue;
      enabledAcc += 1;
      const cfg = acc?.proxy?.config;
      const err = acc?.proxy?.error;
      const src = String(cfg?.source || '').toLowerCase();
      if (err) broken += 1;
      else if (!cfg || src === 'direct') direct += 1;
      else if (src === 'rotate') rotate += 1;
      else if (src === 'pool') {
        const entry = poolById.get(cfg.proxyId);
        if (!entry || entry.enabled === false) broken += 1;
        else boundValid += 1;
      } else boundValid += 1;
    }
    let degradedGroups = 0;
    for (const prov of (model.probe?.providers || [])) {
      for (const g of (prov.proxy_groups || [])) {
        if (g.wave_degraded) degradedGroups += 1;
      }
    }
    const enabledProxies = (model.proxyPoolItems || []).filter(item => item.enabled !== false && item.sourceEnabled !== false).length;
    return { totalProxies: (model.proxyPoolItems || []).length, enabledProxies, enabledAcc, boundValid, direct, rotate, broken, degradedGroups };
  }

  function topbarChips() {
    if (!model.loaded) return [];
    const activeRules = (model.draft.rules || []).filter(r => r.enabled).length;
    const chips = [
      {
        text: model.draft.enabled ? t('渠道路由 · {n} 条规则', { n: activeRules }) : t('全局路由生效中'),
        kind: model.draft.enabled && activeRules > 0 ? 'ok' : 'warn',
        dot: true,
      },
    ];
    const ip = ipDiagnostics();
    if (ip.totalProxies > 0 || ip.degradedGroups > 0) {
      chips.push({
        text: ip.degradedGroups > 0
          ? t('IP 池 · {n} 组降级', { n: ip.degradedGroups })
          : t('IP 池 · {en}/{all} 可用', { en: ip.enabledProxies, all: ip.totalProxies }),
        kind: ip.degradedGroups > 0 ? 'bad' : ip.enabledProxies > 0 ? 'ok' : 'warn',
        optional: true,
        dot: true,
      });
    }
    return chips;
  }

  // ─── 数据加载 ───────────────────────────────────────────────

  async function loadChannelsAndGlobal({ preserveDirty = false } = {}) {
    model.loading = true;
    model.loadError = '';
    render();
    try {
      const [chData, globalData] = await Promise.all([
        apiRequest('GET', '/api/routing/channels'),
        apiRequest('GET', '/api/routing').catch(() => null),
      ]);
      model.availableProviders = Array.isArray(chData?.availableProviders) ? chData.availableProviders : [];
      model.revision = String(chData?.revision || '');
      const nextCfg = normalizeConfig(chData);
      const nextSnap = snapshotString(nextCfg);
      if (!preserveDirty || !isDirty()) {
        model.draft = nextCfg;
        model.serverSnapshot = nextSnap;
        model.conflictError = false;
        if (model.selectedOrchestrate.startsWith('rule:')) {
          const idx = selectedRuleIndex();
          if (idx < 0) model.selectedOrchestrate = model.draft.rules.length ? 'rule:0' : '__global__';
        } else if (model.selectedOrchestrate !== '__global__') {
          model.selectedOrchestrate = model.draft.rules.length ? 'rule:0' : '__global__';
        }
      }
      if (globalData && typeof globalData === 'object') {
        const nextGlobal = {
          routingStrategy: globalData.routingStrategy || 'order',
          routingSticky: globalData.routingSticky || 'auto',
          routingFailoverBackoff: globalData.routingFailoverBackoff !== false,
          routingSink: globalData.routingSink !== false,
          routingBreakerEnabled: globalData.routingBreakerEnabled === true,
          routingBreakerThreshold: toInt(globalData.routingBreakerThreshold, 5),
          routingBreakerTimeoutSeconds: toInt(globalData.routingBreakerTimeoutSeconds, 60),
          routingBreakerSuccessThreshold: toInt(globalData.routingBreakerSuccessThreshold, 2),
        };
        if (!preserveDirty || !isGlobalDirty()) {
          model.globalRouting = nextGlobal;
          model.globalRoutingSnapshot = JSON.stringify(nextGlobal);
        }
      }
      model.loaded = true;
      if (!model.resolveInput) {
        const firstModel = knownModels()[0] || model.draft.rules[0]?.pattern || '';
        if (firstModel && firstModel !== '*') model.resolveInput = firstModel;
      }
    } catch (error) {
      model.loadError = describeError(error);
    } finally {
      model.loading = false;
      render();
      window.wbApp?.renderTopbarStatus?.();
    }
  }

  async function loadProbeAndCustom({ silent = false } = {}) {
    if (!silent) { model.probeLoading = true; model.probeError = ''; render(); }
    try {
      const [probe, customRes] = await Promise.all([
        apiRequest('GET', '/api/routing/scheduler'),
        apiRequest('GET', '/api/custom-providers').catch(() => null),
      ]);
      model.probe = probe || null;
      if (customRes && Array.isArray(customRes.providers)) model.customProviders = customRes.providers;
      model.probeError = '';
    } catch (error) {
      model.probeError = describeError(error);
    } finally {
      model.probeLoading = false;
      if (window.wbApp?.currentPage === PAGE_KEY) {
        render();
        window.wbApp?.renderTopbarStatus?.();
      }
    }
  }

  async function loadIpPool({ silent = false } = {}) {
    if (!silent) { model.ipLoading = true; model.ipError = ''; render(); }
    try {
      const [poolRes, proxiesRes] = await Promise.all([
        apiRequest('GET', '/api/proxies/pool'),
        apiRequest('GET', '/api/proxies').catch(() => null),
      ]);
      model.proxyPoolItems = Array.isArray(poolRes?.items) ? poolRes.items : [];
      if (proxiesRes && Array.isArray(proxiesRes.accounts)) model.proxyAccounts = proxiesRes.accounts;
      model.ipError = '';
    } catch (error) {
      model.ipError = describeError(error);
    } finally {
      model.ipLoading = false;
      if (window.wbApp?.currentPage === PAGE_KEY) {
        render();
        window.wbApp?.renderTopbarStatus?.();
      }
    }
  }

  function hydrateGovDraft(key, entry) {
    const raw = entry?.value;
    const spec = GOV_SPECS.find(s => s.key === key);
    if (!spec) return;
    let obj;
    if (isPlainObject(raw)) obj = deepClone(raw);
    else if (key === 'accountDailyCap' && Number.isFinite(Number(raw)) && Number(raw) > 0) obj = { officeace: { default: Math.trunc(Number(raw)) } };
    else obj = spec.topEnabled ? { enabled: false, providers: {} } : {};
    if (spec.topEnabled && !isPlainObject(obj.providers)) obj.providers = {};
    model.govDrafts[key] = obj;
    model.govServerSnapshots[key] = JSON.stringify(obj);
  }

  async function loadGovernance({ silent = false, forceDraft = false } = {}) {
    if (!silent) { model.govLoading = true; model.govError = ''; render(); }
    try {
      const res = await apiRequest('GET', '/api/governance');
      model.govConfigs = isPlainObject(res?.configs) ? res.configs : {};
      model.govProvidersProbe = isPlainObject(res?.providers) ? res.providers : {};
      for (const spec of GOV_SPECS) {
        if (forceDraft || !model.govDrafts[spec.key]) hydrateGovDraft(spec.key, model.govConfigs[spec.key]);
      }
      model.govError = '';
    } catch (error) {
      model.govError = describeError(error);
    } finally {
      model.govLoading = false;
      if (window.wbApp?.currentPage === PAGE_KEY) render();
    }
  }

  async function load() {
    hookClassicDeepLinks();
    ensureHost();
    syncRoutingView();
    await Promise.all([
      loadChannelsAndGlobal({ preserveDirty: true }),
      loadProbeAndCustom({ silent: Boolean(model.probe) }),
      loadIpPool({ silent: model.proxyPoolItems.length > 0 }),
      loadGovernance({ silent: Object.keys(model.govConfigs).length > 0 }),
    ]);
    if (model.view === 'diagnose' && model.diagnoseSub === 'replay') syncClassicInternalMode(true);
    startPoll();
  }

  function leave() {
    stopPoll();
    model.testAllStop = true;
    const container = document.querySelector('.content-inner');
    if (container) delete container.dataset.routingView;
  }

  function startPoll() {
    stopPoll();
    pollTimer = window.setInterval(() => {
      if (document.hidden || window.wbApp?.currentPage !== PAGE_KEY) return;
      if (!isUsingClassicSurface()) void loadProbeAndCustom({ silent: true });
    }, 10000);
  }

  function stopPoll() {
    if (pollTimer !== null) { window.clearInterval(pollTimer); pollTimer = null; }
  }

  // ─── 写操作：全局策略 / 渠道路由 / 供应商防封聚合保存 ─────────

  async function saveGlobalRouting() {
    if (model.savingGlobal) return;
    model.savingGlobal = true;
    render();
    try {
      const res = await apiRequest('PUT', '/api/routing', model.globalRouting);
      if (res && typeof res === 'object') {
        model.globalRouting = {
          routingStrategy: res.routingStrategy || model.globalRouting.routingStrategy,
          routingSticky: res.routingSticky || model.globalRouting.routingSticky,
          routingFailoverBackoff: res.routingFailoverBackoff !== false,
          routingSink: res.routingSink !== false,
          routingBreakerEnabled: res.routingBreakerEnabled === true,
          routingBreakerThreshold: toInt(res.routingBreakerThreshold, 5),
          routingBreakerTimeoutSeconds: toInt(res.routingBreakerTimeoutSeconds, 60),
          routingBreakerSuccessThreshold: toInt(res.routingBreakerSuccessThreshold, 2),
        };
        model.globalRoutingSnapshot = JSON.stringify(model.globalRouting);
      }
      toast(t('全局调度与保护策略已保存生效'), 'ok');
    } catch (error) {
      toast(t('保存全局策略失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.savingGlobal = false;
      render();
    }
  }

  async function saveDraft() {
    if (model.saving) return;
    const errors = validateDraft(model.draft);
    if (errors.length) { model.saveError = errors[0]; toast(errors[0], 'err'); render(); return; }
    model.saving = true;
    model.saveError = '';
    model.conflictError = false;
    render();
    try {
      const payload = serializeForPayload(model.draft);
      payload.clearSticky = model.clearStickyOnSave;
      if (model.revision) payload.revision = model.revision;
      const res = await apiRequest('PUT', '/api/routing/channels', payload);
      model.availableProviders = Array.isArray(res?.availableProviders) ? res.availableProviders : model.availableProviders;
      model.revision = String(res?.revision || '');
      model.draft = normalizeConfig(res);
      model.serverSnapshot = snapshotString(model.draft);
      if (model.selectedOrchestrate.startsWith('rule:') && selectedRuleIndex() < 0) {
        model.selectedOrchestrate = model.draft.rules.length ? 'rule:0' : '__global__';
      }
      const cleared = Number(res?.clearedSticky) || 0;
      toast(cleared > 0 ? t('路由已保存生效（已清 {n} 条粘滞会话）', { n: cleared }) : t('路由已保存生效'), 'ok');
      if (model.resolveInput && model.resolveResult) void runResolve(model.resolveInput, { target: 'tab' });
      if (model.inlineResolveModel && model.inlineResolveResult) void runResolve(model.inlineResolveModel, { target: 'inline' });
      void loadProbeAndCustom({ silent: true });
    } catch (error) {
      const msg = describeError(error);
      model.saveError = msg;
      model.conflictError = msg.includes('已在其他位置修改');
      toast(t('保存失败：{error}', { error: msg }), 'err');
    } finally {
      model.saving = false;
      render();
      window.wbApp?.renderTopbarStatus?.();
    }
  }

  function govProviderContainer(spec, draft) {
    if (!spec.topEnabled) return draft;
    if (!isPlainObject(draft.providers)) draft.providers = {};
    return draft.providers;
  }

  function providerHasGovRule(spec, prov) {
    const draft = model.govDrafts[spec.key];
    if (!draft) return false;
    if (spec.topEnabled && draft.enabled === false) {
      // 即使总开关关着，若已有规则也看规则是否启用
      const box = isPlainObject(draft.providers) ? draft.providers : {};
      return isPlainObject(box[prov]) && box[prov].enabled !== false && draft.enabled === true;
    }
    const box = govProviderContainer(spec, draft);
    const rule = box[prov];
    if (!isPlainObject(rule)) return false;
    return rule.enabled !== false;
  }

  function providerActiveGovTags(prov) {
    const tags = [];
    for (const spec of GOV_SPECS) {
      const cfg = model.govConfigs[spec.key];
      const eff = cfg?.effective;
      const provMap = isPlainObject(eff?.providers) ? eff.providers : {};
      if (cfg?.active && provMap[prov]) tags.push(spec.shortTag);
    }
    return tags;
  }

  function isGovDirtyForAny() {
    return GOV_SPECS.some(spec =>
      model.govDrafts[spec.key] && JSON.stringify(model.govDrafts[spec.key]) !== model.govServerSnapshots[spec.key]
    );
  }

  async function saveProviderGovernanceAll() {
    if (model.govSaving) return;
    const changedSpecs = GOV_SPECS.filter(spec =>
      model.govDrafts[spec.key] && JSON.stringify(model.govDrafts[spec.key]) !== model.govServerSnapshots[spec.key]
    );
    if (!changedSpecs.length) {
      toast(t('当前没有待保存的防封治理修改'), 'ok');
      return;
    }
    model.govSaving = true;
    render();
    try {
      for (const spec of changedSpecs) {
        const draft = deepClone(model.govDrafts[spec.key]);
        // 若某策略下所有提供商规则都已清空，则顺带关闭/清空该策略
        const box = govProviderContainer(spec, draft);
        const remainingProvs = Object.keys(box).filter(k => isPlainObject(box[k]));
        let val = draft;
        if (remainingProvs.length === 0) {
          val = null;
        } else if (spec.topEnabled) {
          draft.enabled = true;
        }
        const res = await apiRequest('PUT', `/api/governance/${encodeURIComponent(spec.key)}`, { value: val });
        if (isPlainObject(res?.configs)) model.govConfigs = res.configs;
        if (isPlainObject(res?.providers)) model.govProvidersProbe = res.providers;
        hydrateGovDraft(spec.key, model.govConfigs[spec.key]);
      }
      toast(t('已保存 {n} 项防封治理策略并 0ms 热生效', { n: changedSpecs.length }), 'ok');
      void loadProbeAndCustom({ silent: true });
    } catch (error) {
      toast(t('保存治理策略失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.govSaving = false;
      render();
    }
  }

  async function saveRawGovJson(key) {
    if (!key || model.govSaving) return;
    let parsed;
    try {
      parsed = JSON.parse(model.govJsonText || 'null');
    } catch (error) {
      toast(t('JSON 语法错误：{error}', { error: describeError(error) }), 'err');
      return;
    }
    model.govSaving = true;
    render();
    try {
      const res = await apiRequest('PUT', `/api/governance/${encodeURIComponent(key)}`, { value: parsed });
      if (isPlainObject(res?.configs)) model.govConfigs = res.configs;
      if (isPlainObject(res?.providers)) model.govProvidersProbe = res.providers;
      hydrateGovDraft(key, model.govConfigs[key]);
      model.govJsonKey = '';
      toast(t('{key} 已保存并立即生效', { key }), 'ok');
      void loadProbeAndCustom({ silent: true });
    } catch (error) {
      toast(t('保存失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.govSaving = false;
      render();
    }
  }

  // ─── 快捷建规 / 渠道编辑 ────────────────────────────────────

  function nextUniqueRuleId(base) {
    const existing = new Set((model.draft.rules || []).map(r => String(r.id || '').toLowerCase()));
    const cleanBase = String(base || 'rule').replace(/[^A-Za-z0-9._-]+/g, '-').replace(/^-+|-+$/g, '') || 'rule';
    if (!existing.has(cleanBase.toLowerCase())) return cleanBase;
    for (let i = 1; i < 9999; i += 1) {
      const cand = `${cleanBase}-${i}`;
      if (!existing.has(cand.toLowerCase())) return cand;
    }
    return `rule-${Date.now().toString(36)}`;
  }

  function pickDefaultProvider(usedSet) {
    const opts = allProviderOptions();
    const found = opts.find(opt => !usedSet.has(opt.id) && opt.accountCount > 0 && opt.enabled !== false)
      || opts.find(opt => !usedSet.has(opt.id))
      || opts[0];
    return found ? found.id : '';
  }

  async function quickCreateRule() {
    const pattern = String(model.quickModel || '').trim();
    const matchType = model.quickMatchType || 'prefix';
    if (!pattern) { toast(t('请先输入模型名或前缀（如 glm-5 或 claude-）'), 'warn'); return; }
    model.quickBusy = true;
    render();
    try {
      const models = knownModels();
      const sampleModel = matchType === 'exact' ? pattern : (models.find(m => m.toLowerCase().startsWith(pattern.toLowerCase())) || pattern);
      let candidates = [];
      try {
        const res = await apiRequest('GET', `/api/routing/channels/resolve?model=${encodeURIComponent(sampleModel)}`);
        const fromEff = (Array.isArray(res?.effectiveChannels) ? res.effectiveChannels : []).filter(c => Number(c.accountCount) > 0).map(c => String(c.provider || '').toLowerCase());
        const fromCat = (Array.isArray(res?.catalogProviders) ? res.catalogProviders : []).map(p => String(p || '').toLowerCase());
        candidates = [...new Set([...fromEff, ...fromCat])].filter(Boolean);
      } catch { /* fallback */ }
      if (!candidates.length) candidates = allProviderOptions().filter(o => o.accountCount > 0 && o.enabled !== false).map(o => o.id);
      const channels = candidates.map((prov, idx) => normalizeTarget({ provider: prov, priority: idx === 0 ? 0 : 1, weight: 100, enabled: true }));
      const rule = normalizeRule({
        id: nextUniqueRuleId(pattern.replace(/[^A-Za-z0-9._-]+/g, '-')),
        name: `${pattern} ${matchType === 'prefix' ? '系列分流' : '路由'}`,
        enabled: true,
        matchType,
        pattern,
        priority: 0,
        ignoreLowCache: false,
        channels,
      }, model.draft.rules.length);
      model.draft.rules.push(rule);
      model.draft.enabled = true;
      model.selectedOrchestrate = `rule:${model.draft.rules.length - 1}`;
      model.quickModel = '';
      model.inlineResolveModel = sampleModel;
      model.inlineResolveResult = null;
      model.saveError = '';
      toast(t('已自动填入 {n} 个候选渠道，调好主备/权重后点「保存生效」', { n: channels.length }), 'ok');
    } finally {
      model.quickBusy = false;
      render();
    }
  }

  function addRule(preset) {
    const defaultProv = pickDefaultProvider(new Set());
    const rule = normalizeRule({
      id: nextUniqueRuleId(preset?.id || `rule-${model.draft.rules.length + 1}`),
      name: preset?.name || '',
      enabled: true,
      matchType: preset?.matchType || 'exact',
      pattern: preset?.pattern || '',
      priority: 0,
      ignoreLowCache: false,
      channels: defaultProv ? [{ provider: defaultProv, priority: 0, weight: 100, enabled: true }] : [],
    }, model.draft.rules.length);
    model.draft.rules.push(rule);
    if (!model.draft.enabled && model.draft.rules.length === 1) model.draft.enabled = true;
    model.selectedOrchestrate = `rule:${model.draft.rules.length - 1}`;
    model.inlineResolveResult = null;
    model.inlineResolveError = '';
    model.saveError = '';
    render();
  }

  function duplicateRule(index) {
    const src = model.draft.rules[index];
    if (!src) return;
    const copy = normalizeRule(deepClone(src), model.draft.rules.length);
    copy.id = nextUniqueRuleId(`${src.id}-copy`);
    copy.name = src.name ? `${src.name} (副本)` : '';
    model.draft.rules.splice(index + 1, 0, copy);
    model.selectedOrchestrate = `rule:${index + 1}`;
    model.saveError = '';
    render();
  }

  function deleteRule(index) {
    if (index < 0 || index >= model.draft.rules.length) return;
    model.draft.rules.splice(index, 1);
    model.selectedOrchestrate = model.draft.rules.length
      ? `rule:${Math.min(index, model.draft.rules.length - 1)}`
      : '__global__';
    model.inlineResolveResult = null;
    model.inlineResolveError = '';
    model.saveError = '';
    render();
  }

  function addChannelToSelected() {
    const idx = selectedRuleIndex();
    const rule = idx >= 0 ? model.draft.rules[idx] : null;
    if (!rule) return;
    const used = new Set((rule.channels || []).map(ch => String(ch.provider || '').toLowerCase()));
    const provider = pickDefaultProvider(used);
    const nextTier = rule.channels.length ? toInt(rule.channels[rule.channels.length - 1].priority, 0) : 0;
    rule.channels.push(normalizeTarget({ provider, priority: nextTier, weight: 100, enabled: true }));
    model.saveError = '';
    render();
  }

  function removeChannelFromSelected(chIdx) {
    const idx = selectedRuleIndex();
    const rule = idx >= 0 ? model.draft.rules[idx] : null;
    if (!rule || chIdx < 0 || chIdx >= rule.channels.length) return;
    rule.channels.splice(chIdx, 1);
    model.saveError = '';
    render();
  }

  function equalizeTierWeights(tier) {
    const idx = selectedRuleIndex();
    const rule = idx >= 0 ? model.draft.rules[idx] : null;
    if (!rule) return;
    for (const ch of rule.channels) {
      if (ch.enabled && toInt(ch.priority, 0) === tier) ch.weight = 100;
    }
    render();
  }

  function discardDraft() {
    try {
      model.draft = normalizeConfig(JSON.parse(model.serverSnapshot));
      if (model.selectedOrchestrate.startsWith('rule:') && selectedRuleIndex() < 0) {
        model.selectedOrchestrate = model.draft.rules.length ? 'rule:0' : '__global__';
      }
      model.saveError = '';
      model.conflictError = false;
      render();
    } catch { void loadChannelsAndGlobal({ preserveDirty: false }); }
  }

  // ─── IP 池操作：批量导入 / 测速 / 分摊 ───────────────────────

  function parseProxyBatchText(text) {
    const lines = String(text || '').split(/\r?\n/);
    const items = [];
    const errors = [];
    lines.forEach((rawLine, lineIdx) => {
      const line = rawLine.trim();
      if (!line || line.startsWith('#')) return;
      let customName = '';
      let body = line;
      if (line.includes('|')) {
        const idx = line.indexOf('|');
        customName = line.slice(0, idx).trim();
        body = line.slice(idx + 1).trim();
      }
      let protocol = 'http', host = '', port = 0, username = '', password = '';
      if (!body.includes('://') && body.split(':').length === 4) {
        const [h, p, u, pw] = body.split(':');
        host = h.trim(); port = Number(p.trim()); username = u.trim(); password = pw.trim();
      } else {
        const candidate = body.includes('://') ? body : `http://${body}`;
        try {
          const parsed = new URL(candidate);
          protocol = parsed.protocol.replace(':', '').toLowerCase();
          if (protocol === 'https') protocol = 'http';
          if (protocol === 'socks' || protocol === 'socks5h') protocol = 'socks5';
          host = parsed.hostname.replace(/^\[|\]$/g, '');
          port = Number(parsed.port);
          username = decodeURIComponent(parsed.username || '');
          password = decodeURIComponent(parsed.password || '');
        } catch {
          errors.push(`第 ${lineIdx + 1} 行格式无法识别：${line}`);
          return;
        }
      }
      if (!host || !Number.isInteger(port) || port < 1 || port > 65535) { errors.push(`第 ${lineIdx + 1} 行地址或端口无效：${line}`); return; }
      if (protocol !== 'http' && protocol !== 'socks5') { errors.push(`第 ${lineIdx + 1} 行仅支持 http / socks5`); return; }
      items.push({ name: (customName || `${host}:${port}`).slice(0, 60), protocol, host, port, username, password });
    });
    return { items, errors };
  }

  async function submitBatchProxyImport() {
    if (model.batchImportBusy) return;
    const { items, errors } = parseProxyBatchText(model.batchImportText);
    if (errors.length) { toast(errors[0], 'err'); return; }
    if (!items.length) { toast(t('请至少粘贴一条代理地址'), 'warn'); return; }
    model.batchImportBusy = true;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool', { items });
      if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
      const added = res?.imported?.added?.length || 0;
      const dup = res?.imported?.duplicates?.length || 0;
      const errs = res?.imported?.errors?.length || 0;
      toast(t('批量导入完成：新增 {a} 条，跳过重复 {d} 条{e}', { a: added, d: dup, e: errs ? `，失败 ${errs} 条` : '' }), errs ? 'warn' : 'ok');
      model.batchImportText = '';
      model.showBatchImport = false;
      await loadIpPool({ silent: true });
    } catch (error) {
      toast(t('批量导入失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.batchImportBusy = false;
      render();
    }
  }

  async function runDistribute({ dryRun, providerOverride }) {
    if (model.distBusy) return;
    const targetProv = providerOverride !== undefined ? providerOverride : model.distProvider;
    if (!dryRun && model.distMode === 'direct' && window.wbConfirm?.ask) {
      const ok = await window.wbConfirm.ask({
        title: t('确认恢复直连'),
        html: t('将把所选范围的账号全部改为直连（不再经过代理池）。确定继续？'),
        okText: t('确认恢复直连'),
        okClass: 'danger',
      });
      if (!ok) return;
    }
    model.distBusy = true;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool/distribute', {
        provider: targetProv || 'all',
        mode: model.distMode,
        onlyEnabledAccounts: model.distOnlyEnabled,
        dryRun,
      });
      model.distPreview = res;
      if (!dryRun) {
        if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
        toast(t('分配完成：更新 {u} 个账号，保留 {s} 个账号', { u: Number(res?.updatedAccounts) || 0, s: Number(res?.skippedAccounts) || 0 }), 'ok');
        try { await window.wbApp?.refresh?.(); } catch { /* 忽略 */ }
        await Promise.all([loadIpPool({ silent: true }), loadProbeAndCustom({ silent: true })]);
      }
    } catch (error) {
      toast(t('IP 分配失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.distBusy = false;
      render();
    }
  }

  async function testSingleProxy(id) {
    if (!id || model.testingProxyId) return;
    model.testingProxyId = id;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool/test', { id });
      if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
      toast(res?.success ? t('测速通过：出口 IP {ip} ({ms}ms)', { ip: res.ip || '—', ms: res.durationMs ?? res.duration_ms ?? '—' }) : t('测速失败：{err}', { err: res?.error || '连接失败' }), res?.success ? 'ok' : 'err');
    } catch (error) {
      toast(t('测速异常：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.testingProxyId = '';
      render();
    }
  }

  async function testAllProxies() {
    if (model.testingAll) { model.testAllStop = true; return; }
    const targets = (model.proxyPoolItems || []).filter(item => item.enabled !== false && item.sourceEnabled !== false);
    if (!targets.length) { toast(t('没有已启用的代理可测速'), 'warn'); return; }
    model.testingAll = true;
    model.testAllStop = false;
    let okCount = 0, failCount = 0;
    try {
      for (let i = 0; i < targets.length; i += 1) {
        if (model.testAllStop) break;
        const item = targets[i];
        model.testAllProgress = `${i + 1}/${targets.length}`;
        model.testingProxyId = item.id;
        render();
        try {
          const res = await apiRequest('POST', '/api/proxies/pool/test', { id: item.id });
          if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
          if (res?.success) okCount += 1;
          else failCount += 1;
        } catch { failCount += 1; }
      }
      toast(t('全池测速完成：通过 {ok} 条，失败 {fail} 条', { ok: okCount, fail: failCount }), failCount ? 'warn' : 'ok');
    } finally {
      model.testingAll = false;
      model.testAllStop = false;
      model.testingProxyId = '';
      model.testAllProgress = '';
      render();
    }
  }

  async function toggleProxyEnabled(id, enabled) {
    if (!id || model.busyProxyId) return;
    model.busyProxyId = id;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool/enable', { id, enabled });
      if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
      toast(enabled ? t('已启用该代理') : t('已停用该代理'), 'ok');
      await loadIpPool({ silent: true });
    } catch (error) {
      toast(t('切换代理状态失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.busyProxyId = '';
      render();
    }
  }

  async function disableFailedProxies() {
    const failed = (model.proxyPoolItems || []).filter(it => it.enabled !== false && it.sourceEnabled !== false && it.lastTest && it.lastTest.success === false);
    if (!failed.length) { toast(t('当前没有测速失败的启用代理'), 'ok'); return; }
    let done = 0;
    for (const item of failed) {
      try { await apiRequest('POST', '/api/proxies/pool/enable', { id: item.id, enabled: false }); done += 1; } catch { /* next */ }
    }
    toast(t('已一键停用 {n} 条失败代理，可立即点「仅补齐直连/失效号」迁移原绑定账号', { n: done }), 'ok');
    await loadIpPool({ silent: false });
  }

  async function syncClashPool() {
    if (model.ipLoading) return;
    model.ipLoading = true;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool/sync-clash', {});
      if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
      toast(res?.syncError ? t('Clash 同步提示：{err}', { err: res.syncError }) : t('已同步 Clash Verge 出口'), res?.syncError ? 'warn' : 'ok');
    } catch (error) {
      toast(t('同步 Clash 失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.ipLoading = false;
      render();
    }
  }

  async function removeProxyItem(id, name) {
    if (!id || model.busyProxyId) return;
    if (window.wbConfirm?.ask) {
      const ok = await window.wbConfirm.ask({
        title: t('删除代理'),
        html: t('确定删除代理「<strong>{name}</strong>」？', { name: esc(name || id) }),
        okText: t('删除'),
        okClass: 'danger',
      });
      if (!ok) return;
    }
    model.busyProxyId = id;
    render();
    try {
      const res = await apiRequest('POST', '/api/proxies/pool/remove', { id });
      if (Array.isArray(res?.items)) model.proxyPoolItems = res.items;
      toast(t('代理已删除'), 'ok');
      await loadIpPool({ silent: true });
    } catch (error) {
      toast(t('删除失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.busyProxyId = '';
      render();
    }
  }

  // ─── 试算 / 粘滞 / 外模中转站 ───────────────────────────────

  async function runResolve(modelName, { target = 'tab' } = {}) {
    const trimmed = String(modelName || '').trim();
    if (!trimmed) { toast(t('请输入要试算的模型名'), 'warn'); return; }
    if (target === 'inline') { model.inlineResolveModel = trimmed; model.inlineResolveBusy = true; model.inlineResolveError = ''; render(); }
    else { model.resolveInput = trimmed; model.resolveLoading = true; model.resolveError = ''; render(); }
    try {
      const data = await apiRequest('GET', `/api/routing/channels/resolve?model=${encodeURIComponent(trimmed)}`);
      if (target === 'inline') model.inlineResolveResult = data;
      else model.resolveResult = data;
    } catch (error) {
      const msg = describeError(error);
      if (target === 'inline') { model.inlineResolveError = msg; model.inlineResolveResult = null; }
      else { model.resolveError = msg; model.resolveResult = null; }
    } finally {
      if (target === 'inline') model.inlineResolveBusy = false;
      else model.resolveLoading = false;
      render();
    }
  }

  async function clearSticky(modelName) {
    const isAll = !modelName;
    if (isAll && window.wbConfirm?.ask) {
      const ok = await window.wbConfirm.ask({
        title: t('清除全部粘滞会话'),
        html: t('将解除当前所有模型的会话粘滞绑定，后续请求立即按最新路由权重重新分配。确定继续？'),
        okText: t('全部清除'),
        okClass: 'danger',
      });
      if (!ok) return;
    }
    try {
      const res = await apiRequest('POST', '/api/routing/sticky/clear', isAll ? { all: true } : { model: modelName });
      const count = Number(res?.cleared) || 0;
      toast(isAll ? t('已清除全部 {n} 条粘滞会话', { n: count }) : t('已清除 {model} 的 {n} 条粘滞会话', { model: modelName, n: count }), 'ok');
      void loadProbeAndCustom({ silent: true });
    } catch (error) {
      toast(t('清除粘滞失败：{error}', { error: describeError(error) }), 'err');
    }
  }

  async function toggleCustomProvider(providerId, nextEnabled) {
    if (!providerId || model.customBusyId) return;
    model.customBusyId = providerId;
    render();
    try {
      await apiRequest('POST', '/api/custom-providers/update', { id: providerId, enabled: nextEnabled });
      toast(nextEnabled ? t('已启用中转站') : t('已停用中转站'), 'ok');
      try { await window.wbProviders?.refreshCustom?.(); } catch { /* 忽略 */ }
      try { await window.wbApp?.refresh?.(); } catch { /* 忽略 */ }
      await Promise.all([loadChannelsAndGlobal({ preserveDirty: true }), loadProbeAndCustom({ silent: true })]);
    } catch (error) {
      toast(t('切换失败：{error}', { error: describeError(error) }), 'err');
    } finally {
      model.customBusyId = '';
      render();
    }
  }

  // ─── 局部增量更新（输入/拖动滑块不丢光标）────────────────────

  function renderTierVizHtml(rule) {
    const groups = tierGroupsForRule(rule);
    if (!groups.length) {
      return `<div class="cr-tier-viz"><div class="cr-tier-viz-title"><span>${esc(t('生效分流预览'))}</span><span class="muted">${esc(t('当前没有已启用的渠道'))}</span></div></div>`;
    }
    const rows = groups.map((group, gi) => {
      const segs = group.items.map((item, idx) => {
        const width = group.totalWeight > 0 ? Math.max(8, item.pct) : (100 / group.items.length);
        return `<div class="cr-tier-seg cr-seg-${idx % 6}" style="width:${width}%" title="${esc(`${providerLabel(item.provider)} · 权重 ${item.weight} (${item.pct}%)`)}">${esc(`${providerLabel(item.provider)} ${Math.round(item.pct)}%`)}</div>`;
      }).join('');
      const eqBtn = group.items.length > 1
        ? `<button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" data-action="equalize-tier" data-tier="${group.tier}">${esc(t('均分'))}</button>`
        : '';
      return `<div class="cr-tier-row">
        <span class="cr-tier-label">Tier ${group.tier}</span>
        <div class="cr-tier-bar">${segs}</div>
        ${eqBtn}
        <span class="cr-field-hint">${esc(gi === 0 ? t('主力优先') : t('故障转移'))}</span>
      </div>`;
    }).join('');
    return `<div class="cr-tier-viz">
      <div class="cr-tier-viz-title"><span>${esc(t('生效分流预览（主力优先 · 同层平滑加权）'))}</span><span class="muted">${esc(t('共 {n} 层', { n: groups.length }))}</span></div>
      ${rows}
    </div>`;
  }

  function syncComputedUiInPlace() {
    const root = document.getElementById(HOST_ID);
    if (!root) return;
    const dirty = isDirty();
    const errors = validateDraft(model.draft);
    const saveBtn = root.querySelector('[data-action="save-draft"]');
    if (saveBtn) {
      saveBtn.disabled = model.saving || (!dirty && !model.saveError) || errors.length > 0;
      saveBtn.textContent = model.saving ? t('保存中…') : t('保存生效');
    }
    const discardBtn = root.querySelector('[data-action="discard-draft"]');
    if (discardBtn) discardBtn.style.display = dirty ? '' : 'none';
    const validationSlot = root.querySelector('[data-role="validation-slot"]');
    if (validationSlot) validationSlot.innerHTML = renderErrorBannerHtml(errors);

    const idx = selectedRuleIndex();
    const rule = idx >= 0 ? model.draft.rules[idx] : null;
    if (!rule) return;
    const railItem = root.querySelector(`.cr-rail-item[data-rule-idx="${idx}"]`);
    if (railItem) {
      const patEl = railItem.querySelector('.cr-rail-item-title');
      if (patEl) patEl.textContent = rule.pattern || t('(未填匹配模式)');
      const sumEl = railItem.querySelector('.cr-rail-item-sub');
      if (sumEl) sumEl.textContent = compactRuleSummary(rule);
    }
    const groups = tierGroupsForRule(rule);
    const pctByProv = new Map();
    for (const g of groups) for (const it of g.items) pctByProv.set(it.provider, it.pct);
    rule.channels.forEach((ch, ci) => {
      const pctEl = root.querySelector(`[data-role="ch-pct-${ci}"]`);
      if (pctEl) pctEl.textContent = ch.enabled && ch.provider && pctByProv.has(ch.provider) ? `${Math.round(pctByProv.get(ch.provider))}%` : '—';
    });
    const vizSlot = root.querySelector('[data-role="tier-viz-slot"]');
    if (vizSlot) vizSlot.innerHTML = renderTierVizHtml(rule);
  }

  // ─── 共享错误条与试算结果渲染 ───────────────────────────────

  function renderErrorBannerHtml(validationErrors) {
    const parts = [];
    if (model.loadError) parts.push(`<div class="cr-banner is-error"><span>${esc(t('读取失败：{error}', { error: model.loadError }))}</span><button type="button" class="cr-btn cr-btn-xs" data-action="reload-all">${esc(t('重试'))}</button></div>`);
    if (model.saveError) parts.push(`<div class="cr-banner is-error"><span>${esc(model.saveError)}</span>${model.conflictError ? `<button type="button" class="cr-btn cr-btn-xs" data-action="force-reload">${esc(t('拉取最新配置'))}</button>` : ''}</div>`);
    if (validationErrors.length) parts.push(`<div class="cr-banner is-warn"><span>${esc(t('配置待修正：{msg}', { msg: validationErrors[0] }))}${validationErrors.length > 1 ? esc(t('（另有 {n} 项）', { n: validationErrors.length - 1 })) : ''}</span></div>`);
    return parts.join('');
  }

  function renderResolveResultHtml(res) {
    if (!res) return '';
    const sourceBadge = res.source === 'channelRouting'
      ? `<span class="cr-pill is-primary">${esc(t('命中渠道路由'))}</span>`
      : res.source === 'routingProfile'
        ? `<span class="cr-pill is-info">${esc(t('回落单模型配置'))}</span>`
        : `<span class="cr-pill">${esc(t('回落全局默认'))}</span>`;
    const matchedInfo = res.matchedRule ? `<span class="cr-pill">${esc(MATCH_LABELS[res.matchedRule.matchType] || res.matchedRule.matchType)} · <code>${esc(res.matchedRule.pattern)}</code></span>` : '';
    const channels = Array.isArray(res.effectiveChannels) ? res.effectiveChannels : [];
    const tierMap = new Map();
    for (const ch of channels) {
      const tier = Number(ch.priorityTier) || 0;
      if (!tierMap.has(tier)) tierMap.set(tier, []);
      tierMap.get(tier).push(ch);
    }
    const tiers = [...tierMap.entries()].sort((a, b) => a[0] - b[0]);
    const tierCards = tiers.length ? tiers.map(([tier, items]) => {
      const eligibleSum = items.filter(it => it.eligible).reduce((acc, it) => acc + Math.max(0, Number(it.weight) || 0), 0);
      const rows = items.map(it => {
        const share = it.eligible && eligibleSum > 0 ? `${Math.round((Math.max(0, Number(it.weight) || 0) / eligibleSum) * 1000) / 10}%` : '0%';
        const h = it.channelHealth || {};
        const st = String(h.state || 'healthy');
        const cls = st === 'open' ? 'is-danger' : st === 'demoted' ? 'is-warn' : 'is-ok';
        const lbl = st === 'open' ? t('熔断') : st === 'demoted' ? t('降权') : t('健康');
        return `<tr class="${it.eligible ? '' : 'is-disabled'}">
          <td><strong>${esc(it.providerLabel || it.provider)}</strong><span class="cr-mono-sub">${esc(it.provider)}</span></td>
          <td class="mono">${it.weight} <span class="muted">(${esc(share)})</span></td>
          <td>${it.upstreamModel ? `<code>${esc(it.upstreamModel)}</code>` : `<span class="muted">${esc(t('原样'))}</span>`}</td>
          <td class="mono">${Number(it.routableAccounts) || 0} / ${Number(it.accountCount) || 0}</td>
          <td><span class="cr-pill ${cls}">${esc(lbl)}</span></td>
          <td>${it.eligible ? `<span class="cr-pill is-ok">${esc(t('可调度'))}</span>` : `<span class="cr-pill is-warn">${esc(it.reason || t('不可用'))}</span>`}</td>
        </tr>`;
      }).join('');
      return `<div class="cr-tier-card">
        <div class="cr-tier-card-head"><span>Tier ${tier}</span><span class="muted">${esc(t('有效权重和 {w}', { w: eligibleSum }))}</span></div>
        <div class="cr-table-wrap"><table class="cr-table"><thead><tr>
          <th>${esc(t('渠道'))}</th><th>${esc(t('权重 / 占比'))}</th><th>${esc(t('上游模型'))}</th><th>${esc(t('可路由账号'))}</th><th>${esc(t('健康'))}</th><th>${esc(t('判定'))}</th>
        </tr></thead><tbody>${rows}</tbody></table></div>
      </div>`;
    }).join('') : `<div class="cr-empty">${esc(t('没有匹配到可转发此模型的候选渠道'))}</div>`;

    return `<div class="cr-resolve-result">
      <div class="cr-title-row">
        <code>${esc(res.model)}</code>${sourceBadge}${matchedInfo}
        <span class="spacer"></span>
        <button type="button" class="cr-btn cr-btn-xs" data-action="clear-model-sticky" data-model="${esc(res.model)}">${esc(t('清除该模型粘滞'))}</button>
      </div>
      ${tierCards}
    </div>`;
  }

  // ─── 视图一：路由编排（全局策略 + 模型路由规则 + 就地实时态）───

  function renderGlobalPolicyCard() {
    const g = model.globalRouting;
    const gDirty = isGlobalDirty();
    const activeSticky = Number(model.probe?.active_sticky_sessions) || 0;
    const activeRules = (model.draft.rules || []).filter(r => r.enabled).length;
    return `<div class="cr-stack">
      <div class="cr-card">
        <div class="cr-card-head">
          <div class="cr-title-row">
            <h3>${esc(t('规则化渠道路由总开关'))}</h3>
            <span class="cr-pill ${model.draft.enabled && activeRules > 0 ? 'is-ok' : 'is-warn'}">
              ${esc(model.draft.enabled ? t('已启用 · {n} 条生效规则', { n: activeRules }) : t('已关闭 · 全部走默认队列'))}
            </span>
          </div>
          <label class="cr-switch">
            <input type="checkbox" data-field="global-enabled" ${model.draft.enabled ? 'checked' : ''}>
            <span>${esc(t('启用渠道路由'))}</span>
          </label>
        </div>
        <div class="cr-card-body">
          <div class="cr-field-hint">${esc(t('开启后，命中左侧模型/前缀规则的请求优先按规则里的 Tier 主备与权重比例派发；未命中任何规则的模型自动按下方全局调度策略走。'))}</div>
        </div>
      </div>

      <div class="cr-card">
        <div class="cr-card-head">
          <div class="cr-title-row">
            <h3>${esc(t('全局账号调度与异常保护'))}</h3>
            ${gDirty ? `<span class="cr-pill is-warn">${esc(t('有未保存修改'))}</span>` : `<span class="cr-pill is-ok">${esc(t('已同步'))}</span>`}
          </div>
          <div class="cr-title-row">
            <button type="button" class="cr-btn cr-btn-danger cr-btn-xs" data-action="clear-all-sticky">${esc(t('清全部粘滞 ({n})', { n: activeSticky }))}</button>
            <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="save-global-routing" ${model.savingGlobal || !gDirty ? 'disabled' : ''}>${esc(model.savingGlobal ? t('保存中…') : t('保存全局策略'))}</button>
          </div>
        </div>
        <div class="cr-card-body">
          <div class="cr-form-grid-2">
            <div class="cr-field">
              <label>${esc(t('同渠道账号选路策略'))}</label>
              <select class="cr-select" data-global-field="routingStrategy">
                <option value="order" ${g.routingStrategy === 'order' ? 'selected' : ''}>${esc(t('顺序优先（优先消耗靠前账号）'))}</option>
                <option value="provider" ${g.routingStrategy === 'provider' ? 'selected' : ''}>${esc(t('家内轮询（渠道按优先级，内部轮换账号）'))}</option>
                <option value="rotate" ${g.routingStrategy === 'rotate' ? 'selected' : ''}>${esc(t('负载均衡（逐请求均匀轮换）'))}</option>
              </select>
            </div>
            <div class="cr-field">
              <label>${esc(t('会话粘滞档位（Prompt Cache 亲和）'))}</label>
              <select class="cr-select" data-global-field="routingSticky">
                <option value="auto" ${g.routingSticky === 'auto' ? 'selected' : ''}>${esc(t('自动（推荐，按会话自动保持原账号）'))}</option>
                <option value="session" ${g.routingSticky === 'session' ? 'selected' : ''}>${esc(t('长会话粘滞（6 小时内同会话锁同一账号）'))}</option>
                <option value="turn" ${g.routingSticky === 'turn' ? 'selected' : ''}>${esc(t('仅单轮（跨轮次重新选号）'))}</option>
                <option value="off" ${g.routingSticky === 'off' ? 'selected' : ''}>${esc(t('关闭（每条请求独立选号）'))}</option>
              </select>
            </div>
          </div>

          <div class="cr-toolbar-row" style="margin-top:12px;padding-top:12px;border-top:1px solid var(--hairline)">
            <label class="cr-switch">
              <input type="checkbox" data-global-field="routingFailoverBackoff" ${g.routingFailoverBackoff ? 'checked' : ''}>
              <span>${esc(t('失败退避（出错账号短暂冷却后再试）'))}</span>
            </label>
            <label class="cr-switch">
              <input type="checkbox" data-global-field="routingSink" ${g.routingSink ? 'checked' : ''}>
              <span>${esc(t('429 限流垫底（排到队尾 30 分钟后自动恢复）'))}</span>
            </label>
            <label class="cr-switch">
              <input type="checkbox" data-global-field="routingBreakerEnabled" ${g.routingBreakerEnabled ? 'checked' : ''}>
              <span>${esc(t('启用账号熔断器'))}</span>
            </label>
          </div>

          ${g.routingBreakerEnabled ? `<div class="cr-form-grid-3" style="margin-top:12px">
            <div class="cr-field">
              <label>${esc(t('连续失败触发熔断 (1~20)'))}</label>
              <input type="number" class="cr-input cr-input-sm cr-input-mono" min="1" max="20" data-global-field="routingBreakerThreshold" value="${g.routingBreakerThreshold}">
            </div>
            <div class="cr-field">
              <label>${esc(t('熔断冷却时长 / 秒 (10~600)'))}</label>
              <input type="number" class="cr-input cr-input-sm cr-input-mono" min="10" max="600" data-global-field="routingBreakerTimeoutSeconds" value="${g.routingBreakerTimeoutSeconds}">
            </div>
            <div class="cr-field">
              <label>${esc(t('试探恢复成功次数 (1~10)'))}</label>
              <input type="number" class="cr-input cr-input-sm cr-input-mono" min="1" max="10" data-global-field="routingBreakerSuccessThreshold" value="${g.routingBreakerSuccessThreshold}">
            </div>
          </div>` : ''}
        </div>
      </div>
    </div>`;
  }

  function renderLiveStatusPills(providerId) {
    if (!providerId) return `<span class="muted">—</span>`;
    const st = providerLiveStatus(providerId);
    const pills = [];
    // 1. 清醒/可路由账号胶囊
    const accCls = st.total === 0 || st.routable === 0 ? 'is-danger' : st.awake < st.total ? 'is-warn' : 'is-ok';
    const accText = st.total === 0 ? t('无账号') : t('清醒 {a}/{t}', { a: st.awake, t: st.total });
    pills.push(`<span class="cr-pill ${accCls}" title="${esc(t('点击前往该渠道供给与防封治理'))}" data-action="goto-supply-prov" data-prov="${esc(providerId)}" style="cursor:pointer">${esc(accText)}</span>`);

    // 2. IP 池出口态胶囊（点击直达该渠道 IP 分摊）
    if (st.degradedIps > 0) {
      pills.push(`<span class="cr-pill is-danger cr-pill-link" data-action="goto-supply-prov" data-prov="${esc(providerId)}">${esc(t('IP 浪涌降级'))}</span>`);
    } else if (st.directNodes > 0 && st.enabledPool > 0) {
      pills.push(`<span class="cr-pill is-warn cr-pill-link" data-action="goto-supply-prov" data-prov="${esc(providerId)}">${esc(t('直连 {n} 号', { n: st.directNodes }))}</span>`);
    } else if (st.ipGroupCount > 0) {
      pills.push(`<span class="cr-pill is-info cr-pill-link" data-action="goto-supply-prov" data-prov="${esc(providerId)}">${esc(t('{n} 个 IP', { n: st.ipGroupCount }))}</span>`);
    }

    // 3. 通道熔断/延迟胶囊
    if (st.openChannels > 0) {
      pills.push(`<span class="cr-pill is-danger">${esc(t('熔断'))}</span>`);
    } else if (st.demotedChannels > 0) {
      pills.push(`<span class="cr-pill is-warn">${esc(t('降权'))}</span>`);
    } else if (st.ttftMs > 0) {
      pills.push(`<span class="cr-pill">${esc(formatMs(st.ttftMs))}</span>`);
    }
    return `<div class="cr-live-pills">${pills.join('')}</div>`;
  }

  function renderOrchestrateView(modelsList, providerOpts) {
    const rules = model.draft.rules || [];
    const keyword = model.ruleSearch.trim().toLowerCase();
    const filtered = rules.map((rule, idx) => ({ rule, idx })).filter(({ rule }) => {
      if (!keyword) return true;
      return `${rule.id} ${rule.name} ${rule.pattern} ${rule.channels.map(c => c.provider).join(' ')}`.toLowerCase().includes(keyword);
    });
    const isGlobalSelected = model.selectedOrchestrate === '__global__';
    const curIdx = selectedRuleIndex();
    const curRule = curIdx >= 0 ? rules[curIdx] : null;
    const stickyLabels = { auto: '自动粘滞', session: '会话长粘', turn: '单轮', off: '无粘滞' };

    const quickBar = `<div class="cr-quick-bar">
      <span class="cr-quick-label">${esc(t('⚡ 一键按模型建规'))}</span>
      <input type="text" class="cr-input cr-input-sm cr-input-mono" list="cr-known-models" style="width:210px" data-field="quick-model" placeholder="${esc(t('输入模型或前缀，如 glm-5'))}" value="${esc(model.quickModel)}">
      <select class="cr-select cr-select-sm" data-field="quick-match-type">
        <option value="prefix" ${model.quickMatchType === 'prefix' ? 'selected' : ''}>${esc(t('前缀匹配（整系列）'))}</option>
        <option value="exact" ${model.quickMatchType === 'exact' ? 'selected' : ''}>${esc(t('精确匹配（单模型）'))}</option>
      </select>
      <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" style="height:26px;padding:0 10px" data-action="quick-create-rule" ${model.quickBusy ? 'disabled' : ''}>
        ${esc(model.quickBusy ? t('扫描中…') : t('自动填好候选渠道'))}
      </button>
      <span class="cr-field-hint">${esc(t('自动识别所有提供该模型的渠道，无需手工逐条添加'))}</span>
    </div>`;

    const railRulesHtml = filtered.length ? filtered.map(({ rule, idx }) => {
      const selected = idx === curIdx;
      const alertLvl = ruleAlertLevel(rule);
      const matchLabel = MATCH_LABELS[rule.matchType] || rule.matchType;
      return `<div class="cr-rail-item ${selected ? 'is-selected' : ''} ${rule.enabled ? '' : 'is-off'}" data-action="select-rule" data-rule-idx="${idx}">
        <div class="cr-rail-item-top">
          <span class="cr-pill ${rule.matchType === 'exact' ? 'is-primary' : rule.matchType === 'prefix' ? 'is-info' : ''}">${esc(matchLabel)}</span>
          <span class="cr-rail-item-title cr-input-mono">${esc(rule.pattern || t('(未填模式)'))}</span>
          ${alertLvl ? `<span class="cr-tab-dot ${alertLvl === 'danger' ? 'is-danger' : ''}" title="${esc(t('该规则下存在通道或 IP 告警'))}"></span>` : ''}
          <label class="cr-switch" data-stop="1" title="${esc(t('快速启停'))}">
            <input type="checkbox" data-action="toggle-rule-rail" data-rule-idx="${idx}" ${rule.enabled ? 'checked' : ''}>
          </label>
        </div>
        <div class="cr-rail-item-sub">${esc(compactRuleSummary(rule))}</div>
        <div class="cr-rail-item-meta">
          <span>${esc(rule.name || rule.id)}</span>
          <span>${rule.channels.filter(c => c.enabled).length}/${rule.channels.length}</span>
        </div>
      </div>`;
    }).join('') : `<div class="cr-empty" style="padding:14px">${esc(rules.length ? t('无匹配规则') : t('尚无模型规则'))}</div>`;

    let rightHtml = '';
    if (isGlobalSelected || !curRule) {
      rightHtml = renderGlobalPolicyCard();
    } else {
      const adv = model.showAdvanced;
      const hasAdv = ruleUsesAdvanced(curRule);
      const groups = tierGroupsForRule(curRule);
      const pctByProv = new Map();
      for (const g of groups) for (const it of g.items) pctByProv.set(it.provider, it.pct);

      const chRows = (curRule.channels || []).map((ch, chIdx) => {
        const optsHtml = providerOpts.map(opt => {
          const suffix = opt.enabled === false ? t('（已停用）') : opt.accountCount > 0 ? ` (${opt.accountCount})` : t('（无账号）');
          return `<option value="${esc(opt.id)}" ${opt.id === ch.provider ? 'selected' : ''}>${esc(opt.label)}${esc(suffix)}</option>`;
        }).join('');
        const pctText = ch.enabled && ch.provider && pctByProv.has(ch.provider) ? `${Math.round(pctByProv.get(ch.provider))}%` : '—';
        const ignoreVal = ch.ignoreLowCache === true ? 'true' : ch.ignoreLowCache === false ? 'false' : 'inherit';
        const tierPillsHtml = TIER_PILLS.map(tp =>
          `<button type="button" class="cr-tier-btn ${Number(ch.priority) === tp.tier ? 'is-active' : ''}" data-action="set-ch-tier" data-ch-idx="${chIdx}" data-tier="${tp.tier}">${esc(tp.label)}</button>`
        ).join('');
        const presetBtns = WEIGHT_PRESETS.map(w =>
          `<button type="button" class="cr-preset-btn" data-action="set-ch-weight" data-ch-idx="${chIdx}" data-weight="${w}">${w}</button>`
        ).join('');
        return `<tr class="${ch.enabled ? '' : 'is-disabled'}">
          <td><label class="cr-switch" title="${esc(t('一键上下架此渠道'))}"><input type="checkbox" data-field="ch-enabled" data-ch-idx="${chIdx}" ${ch.enabled ? 'checked' : ''}></label></td>
          <td style="min-width:155px">
            <select class="cr-select cr-select-sm" style="width:100%" data-field="ch-provider" data-ch-idx="${chIdx}">
              ${ch.provider ? '' : `<option value="">${esc(t('请选择提供商'))}</option>`}${optsHtml}
            </select>
          </td>
          <td style="white-space:nowrap">
            <div class="cr-tier-btns">
              ${tierPillsHtml}
              ${adv ? `<input type="number" class="cr-input cr-input-sm cr-input-mono" style="width:52px" step="1" data-field="ch-priority" data-ch-idx="${chIdx}" value="${ch.priority}">` : ''}
            </div>
          </td>
          <td style="min-width:195px">
            <div class="cr-weight-cell">
              <input type="range" class="cr-range" min="1" max="100" step="1" data-field="ch-weight-range" data-ch-idx="${chIdx}" value="${Math.min(100, Math.max(1, Number(ch.weight) || 1))}">
              <input type="number" class="cr-input cr-input-sm cr-input-mono" style="width:58px" min="0" max="${MAX_WEIGHT}" step="1" data-field="ch-weight" data-ch-idx="${chIdx}" value="${ch.weight}">
              <span class="cr-weight-pct" data-role="ch-pct-${chIdx}">${esc(pctText)}</span>
            </div>
            <div class="cr-preset-row">${presetBtns}</div>
          </td>
          <td style="min-width:150px">${renderLiveStatusPills(ch.provider)}</td>
          ${adv ? `
            <td style="min-width:125px"><input type="text" class="cr-input cr-input-sm cr-input-mono" style="width:100%" placeholder="${esc(t('原样转发'))}" data-field="ch-upstream" data-ch-idx="${chIdx}" value="${esc(ch.upstreamModel || '')}"></td>
            <td style="width:94px"><select class="cr-select cr-select-sm" style="width:100%" data-field="ch-ignore-low-cache" data-ch-idx="${chIdx}">
              <option value="inherit" ${ignoreVal === 'inherit' ? 'selected' : ''}>${esc(t('跟随'))}</option>
              <option value="true" ${ignoreVal === 'true' ? 'selected' : ''}>${esc(t('忽略'))}</option>
              <option value="false" ${ignoreVal === 'false' ? 'selected' : ''}>${esc(t('启用'))}</option>
            </select></td>
          ` : ''}
          <td style="width:36px"><button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" data-action="remove-channel" data-ch-idx="${chIdx}">✕</button></td>
        </tr>`;
      }).join('');

      const suggestedInline = model.inlineResolveModel
        || (curRule.matchType === 'exact' ? curRule.pattern : '')
        || modelsList.find(m => curRule.matchType === 'prefix' && curRule.pattern && m.toLowerCase().startsWith(curRule.pattern.toLowerCase()))
        || modelsList[0] || '';

      rightHtml = `<div class="cr-card">
        <div class="cr-card-head">
          <div class="cr-title-row">
            <h3>${esc(curRule.name || curRule.pattern || t('编辑规则'))}</h3>
            <label class="cr-switch">
              <input type="checkbox" data-field="rule-enabled" ${curRule.enabled ? 'checked' : ''}>
              <span>${esc(curRule.enabled ? t('已启用') : t('已停用'))}</span>
            </label>
          </div>
          <div class="cr-title-row">
            <button type="button" class="cr-btn cr-btn-xs" data-action="toggle-advanced">
              ${esc(adv ? t('收起高级') : t('高级选项'))}${!adv && hasAdv ? '<span class="cr-tab-dot"></span>' : ''}
            </button>
            <button type="button" class="cr-btn cr-btn-xs" data-action="duplicate-rule" data-rule-idx="${curIdx}">${esc(t('复制'))}</button>
            <button type="button" class="cr-btn cr-btn-danger cr-btn-xs" data-action="delete-rule" data-rule-idx="${curIdx}">${esc(t('删除'))}</button>
          </div>
        </div>
        <div class="cr-card-body">
          <div class="cr-form-grid-3">
            <div class="cr-field">
              <label>${esc(t('匹配方式'))}</label>
              <select class="cr-select" data-field="rule-match-type">
                <option value="exact" ${curRule.matchType === 'exact' ? 'selected' : ''}>${esc(t('精确匹配 (exact)'))}</option>
                <option value="prefix" ${curRule.matchType === 'prefix' ? 'selected' : ''}>${esc(t('前缀匹配 (prefix)'))}</option>
                <option value="glob" ${curRule.matchType === 'glob' ? 'selected' : ''}>${esc(t('通配符 (glob)'))}</option>
                <option value="default" ${curRule.matchType === 'default' ? 'selected' : ''}>${esc(t('全局兜底 (default)'))}</option>
              </select>
            </div>
            <div class="cr-field">
              <label>${esc(t('模型匹配模式'))}</label>
              <input type="text" class="cr-input cr-input-mono" list="cr-known-models" data-field="rule-pattern" ${curRule.matchType === 'default' ? 'disabled' : ''} placeholder="${esc(curRule.matchType === 'prefix' ? '如：glm-5' : '如：glm-5.3')}" value="${esc(curRule.pattern)}">
            </div>
            <div class="cr-field">
              <label>${esc(t('备注名（可选）'))}</label>
              <input type="text" class="cr-input" data-field="rule-name" placeholder="${esc(t('如：GLM 主备 7:3'))}" value="${esc(curRule.name)}">
            </div>
          </div>

          ${adv ? `<div class="cr-adv-box"><div class="cr-form-grid-3">
            <div class="cr-field"><label>${esc(t('规则 ID（唯一 ASCII）'))}</label><input type="text" class="cr-input cr-input-mono" data-field="rule-id" value="${esc(curRule.id)}"></div>
            <div class="cr-field"><label>${esc(t('同级决胜优先级（小优先）'))}</label><input type="number" class="cr-input cr-input-mono" data-field="rule-priority" step="1" value="${curRule.priority}"></div>
            <div class="cr-field" style="justify-content:flex-end"><label class="cr-switch" style="height:30px"><input type="checkbox" data-field="rule-ignore-low-cache" ${curRule.ignoreLowCache ? 'checked' : ''}><span>${esc(t('忽略 LowCache 降权'))}</span></label></div>
          </div></div>` : ''}

          <div data-role="tier-viz-slot">${renderTierVizHtml(curRule)}</div>

          <div class="cr-card-head" style="padding:13px 0 8px;border-bottom:0">
            <h3>${esc(t('承接渠道与实时状态（点击 IP / 账号胶囊直达该渠道治理）'))}</h3>
            <button type="button" class="cr-btn cr-btn-xs" data-action="add-channel">${esc(t('+ 添加渠道'))}</button>
          </div>

          <div class="cr-table-wrap">
            <table class="cr-table">
              <thead><tr>
                <th style="width:42px">${esc(t('启用'))}</th>
                <th>${esc(t('提供商'))}</th>
                <th>${esc(t('主 / 备档位'))}</th>
                <th>${esc(t('权重 / 同层占比'))}</th>
                <th>${esc(t('实时态（账号 · IP · 健康）'))}</th>
                ${adv ? `<th>${esc(t('上游模型'))}</th><th>${esc(t('LowCache'))}</th>` : ''}
                <th></th>
              </tr></thead>
              <tbody>${chRows || `<tr><td colspan="${adv ? 8 : 6}"><div class="cr-empty">${esc(t('暂无渠道，点右上角「+ 添加渠道」'))}</div></td></tr>`}</tbody>
            </table>
          </div>

          <div class="cr-inline-resolve">
            <span class="cr-field-hint" style="font-weight:600;color:var(--text-2)">${esc(t('验证当前生效路由'))}</span>
            <input type="text" class="cr-input cr-input-sm cr-input-mono" list="cr-known-models" style="width:220px" data-field="inline-resolve-model" placeholder="${esc(t('如 glm-5.3'))}" value="${esc(suggestedInline)}">
            <button type="button" class="cr-btn cr-btn-xs" data-action="run-inline-resolve" ${model.inlineResolveBusy ? 'disabled' : ''}>${esc(model.inlineResolveBusy ? t('试算中…') : t('试算命中'))}</button>
            ${isDirty() ? `<span class="cr-field-hint" style="color:var(--warn)">${esc(t('请先点右上角「保存生效」再试算新规则'))}</span>` : ''}
          </div>
          ${model.inlineResolveError ? `<div class="cr-banner is-error" style="margin-top:8px"><span>${esc(model.inlineResolveError)}</span></div>` : ''}
          ${model.inlineResolveResult ? renderResolveResultHtml(model.inlineResolveResult) : ''}
        </div>
      </div>`;
    }

    return `<div class="cr-stack">
      ${quickBar}
      <div class="cr-master-detail">
        <div class="cr-card">
          <div class="cr-rail-section-label"><span>${esc(t('基础'))}</span></div>
          <div style="padding:0 10px 6px">
            <div class="cr-rail-item ${isGlobalSelected ? 'is-selected' : ''}" data-action="select-global">
              <div class="cr-rail-item-top">
                <span class="cr-rail-item-title">${esc(t('全局策略与默认兜底'))}</span>
                <span class="cr-pill ${model.draft.enabled ? 'is-ok' : ''}">${esc(model.draft.enabled ? t('规则开') : t('默认'))}</span>
              </div>
              <div class="cr-rail-item-meta">
                <span>${esc(stickyLabels[model.globalRouting.routingSticky] || model.globalRouting.routingSticky)}</span>
                <span>${model.globalRouting.routingBreakerEnabled ? esc(t('熔断开')) : esc(t('熔断关'))}</span>
              </div>
            </div>
          </div>

          <div class="cr-rail-section-label">
            <span>${esc(t('模型路由规则 ({n})', { n: rules.length }))}</span>
            <button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" data-action="add-rule">${esc(t('+ 空白'))}</button>
          </div>
          <div class="cr-rail-tools">
            <input type="text" class="cr-input cr-input-sm" data-field="rule-search" placeholder="${esc(t('筛选模型 / 渠道…'))}" value="${esc(model.ruleSearch)}">
          </div>
          <div class="cr-rail-list">${railRulesHtml}</div>

          <div class="cr-rail-foot">
            <button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" style="justify-content:flex-start" data-action="open-classic-special">${esc(t('错误处理 / 视觉·标题·压缩 / 虚拟组 →'))}</button>
          </div>
        </div>
        ${rightHtml}
      </div>
    </div>`;
  }

  // ─── 视图二：供给与 IP 池（按供应商聚合 + 全部代理池）────────

  function renderDistributeBar(fixedProvider, providerOpts) {
    const provSelect = fixedProvider
      ? `<span class="cr-pill is-primary">${esc(t('仅作用：{name}', { name: providerLabel(fixedProvider) }))}</span>`
      : `<select class="cr-select" data-field="dist-provider">
          <option value="all" ${model.distProvider === 'all' ? 'selected' : ''}>${esc(t('全部提供商'))}</option>
          ${providerOpts.filter(o => o.accountCount > 0).map(o => `<option value="${esc(o.id)}" ${model.distProvider === o.id ? 'selected' : ''}>${esc(o.label)} (${o.accountCount})</option>`).join('')}
        </select>`;

    const previewHtml = model.distPreview ? (() => {
      const p = model.distPreview;
      const chips = (p.distribution || []).map(d =>
        `<span class="cr-pill ${d.addedCount > 0 ? 'is-primary' : ''}">${esc(d.label)}: ${d.beforeCount} → ${d.afterCount}${d.addedCount > 0 ? ` (+${d.addedCount})` : ''}</span>`
      ).join('');
      return `<div class="cr-dist-preview">
        <div class="cr-title-row">
          <strong>${esc(p.dryRun ? t('分配预览（未写入）') : t('已完成分配'))}</strong>
          <span class="cr-pill is-info">${esc(t('命中 {m} · 更新 {u} · 保留 {s}', { m: p.matchedAccounts, u: p.updatedAccounts, s: p.skippedAccounts }))}</span>
          ${p.dryRun && p.updatedAccounts > 0
            ? `<button type="button" class="cr-btn cr-btn-primary cr-btn-xs" style="margin-left:auto" data-action="apply-distribute" data-prov="${esc(fixedProvider || '')}" ${model.distBusy ? 'disabled' : ''}>${esc(t('确认写入生效'))}</button>`
            : ''}
        </div>
        ${chips ? `<div class="cr-dist-chips">${chips}</div>` : ''}
      </div>`;
    })() : '';

    return `<div class="cr-toolbar-row">
      ${provSelect}
      <select class="cr-select" data-field="dist-mode" style="min-width:240px">
        <option value="fill_unassigned" ${model.distMode === 'fill_unassigned' ? 'selected' : ''}>${esc(t('仅补齐直连/失效号（推荐，不动老号）'))}</option>
        <option value="even" ${model.distMode === 'even' ? 'selected' : ''}>${esc(t('全部均匀固定分摊到各启用 IP'))}</option>
        <option value="rotate" ${model.distMode === 'rotate' ? 'selected' : ''}>${esc(t('全部切为 IP 池动态轮询'))}</option>
        <option value="direct" ${model.distMode === 'direct' ? 'selected' : ''}>${esc(t('全部恢复直连'))}</option>
      </select>
      <label class="cr-check">
        <input type="checkbox" data-field="dist-only-enabled" ${model.distOnlyEnabled ? 'checked' : ''}>
        <span>${esc(t('仅启用账号'))}</span>
      </label>
      <button type="button" class="cr-btn" data-action="preview-distribute" data-prov="${esc(fixedProvider || '')}" ${model.distBusy ? 'disabled' : ''}>${esc(t('先看预览'))}</button>
      <button type="button" class="cr-btn cr-btn-primary" data-action="apply-distribute" data-prov="${esc(fixedProvider || '')}" ${model.distBusy ? 'disabled' : ''}>${esc(model.distBusy ? t('处理中…') : t('一键应用'))}</button>
    </div>${previewHtml}`;
  }

  function renderGlobalPoolRight(providerOpts) {
    const ip = ipDiagnostics();
    const needAttention = (ip.direct > 0 || ip.broken > 0) && ip.enabledProxies > 0;
    const failedTestCount = (model.proxyPoolItems || []).filter(it => it.enabled !== false && it.sourceEnabled !== false && it.lastTest && it.lastTest.success === false).length;

    const poolRows = (model.proxyPoolItems || []).map(item => {
      const enabled = item.enabled !== false && item.sourceEnabled !== false;
      const busy = model.busyProxyId === item.id || model.testingProxyId === item.id;
      const usedCount = Array.isArray(item.usedBy) ? item.usedBy.length : 0;
      const lt = item.lastTest || null;
      let testBadge = `<span class="muted">${esc(t('未测速'))}</span>`;
      if (model.testingProxyId === item.id) testBadge = `<span class="cr-pill is-info">${esc(t('测速中…'))}</span>`;
      else if (lt) testBadge = lt.success
        ? `<span class="cr-pill is-ok">${esc(lt.ip || t('通'))}${lt.durationMs ? ` · ${lt.durationMs}ms` : ''}</span>`
        : `<span class="cr-pill is-danger" title="${esc(lt.error || '')}">${esc(t('失败'))}${lt.error ? ` · ${esc(String(lt.error).slice(0, 26))}` : ''}</span>`;
      const addr = item.host && item.port ? `${item.protocol || 'http'}://${item.host}:${item.port}` : (item.label || '—');
      return `<tr class="${enabled ? '' : 'is-disabled'}">
        <td><label class="cr-switch"><input type="checkbox" data-action="toggle-proxy" data-proxy-id="${esc(item.id)}" ${enabled ? 'checked' : ''} ${busy ? 'disabled' : ''}></label></td>
        <td><strong>${esc(item.name || item.id)}</strong><span class="cr-mono-sub">${esc(addr)}</span></td>
        <td><span class="cr-pill">${esc(item.source === 'clash' ? 'Clash' : t('手动'))}</span></td>
        <td class="mono">${usedCount}</td>
        <td>${testBadge}</td>
        <td style="white-space:nowrap">
          <button type="button" class="cr-btn cr-btn-xs" data-action="test-proxy" data-proxy-id="${esc(item.id)}" ${busy ? 'disabled' : ''}>${esc(t('测速'))}</button>
          ${item.source !== 'clash' ? `<button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" data-action="remove-proxy" data-proxy-id="${esc(item.id)}" data-proxy-name="${esc(item.name || item.id)}" ${busy ? 'disabled' : ''}>✕</button>` : ''}
        </td>
      </tr>`;
    }).join('');

    return `<div class="cr-stack">
      <div class="cr-kpi-grid">
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('代理池可用 / 总数'))}</div><div class="cr-kpi-value">${ip.enabledProxies} / ${ip.totalProxies}</div><div class="cr-kpi-sub">${esc(t('已启用出口代理'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('固定 IP / 轮询账号'))}</div><div class="cr-kpi-value">${ip.boundValid} / ${ip.rotate}</div><div class="cr-kpi-sub">${esc(t('共 {n} 个启用账号', { n: ip.enabledAcc }))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('直连 / 失效代理账号'))}</div><div class="cr-kpi-value" style="${(ip.direct + ip.broken) > 0 && ip.enabledProxies > 0 ? 'color:var(--warn)' : ''}">${ip.direct} / ${ip.broken}</div><div class="cr-kpi-sub">${esc(t('可一键补齐'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('浪涌降级 IP 组'))}</div><div class="cr-kpi-value" style="${ip.degradedGroups > 0 ? 'color:var(--danger)' : ''}">${ip.degradedGroups}</div><div class="cr-kpi-sub">${esc(t('自动检测出口限流'))}</div></div>
      </div>

      ${needAttention ? `<div class="cr-banner is-warn">
        <span>${esc(t('全池发现 {d} 个直连账号、{b} 个绑定了停用/失效代理的账号，可一键补齐到 {p} 条可用 IP（不动已绑定老号）。', { d: ip.direct, b: ip.broken, p: ip.enabledProxies }))}</span>
        <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="quick-fix-unassigned" ${model.distBusy ? 'disabled' : ''}>${esc(t('⚡ 一键预览补齐'))}</button>
      </div>` : ''}

      <div class="cr-card">
        <div class="cr-card-head">
          <h3>${esc(t('全局一键分摊账号到 IP 池'))}</h3>
          <span class="muted">${esc(t('点左侧具体供应商可单独查看并管理该渠道的 IP 与防封策略'))}</span>
        </div>
        <div class="cr-card-body">${renderDistributeBar('', providerOpts)}</div>
      </div>

      <div class="cr-card">
        <div class="cr-card-head">
          <h3>${esc(t('共享代理池库存 ({n})', { n: model.proxyPoolItems.length }))}</h3>
          <div class="cr-title-row">
            <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="toggle-batch-import">${esc(model.showBatchImport ? t('收起导入') : t('+ 批量粘贴导入'))}</button>
            <button type="button" class="cr-btn cr-btn-xs" data-action="test-all-proxies">${esc(model.testingAll ? t('停止 ({p})', { p: model.testAllProgress }) : t('一键全池测速'))}</button>
            ${failedTestCount > 0 ? `<button type="button" class="cr-btn cr-btn-danger cr-btn-xs" data-action="disable-failed-proxies">${esc(t('停用 {n} 条失败', { n: failedTestCount }))}</button>` : ''}
            <button type="button" class="cr-btn cr-btn-xs" data-action="sync-clash">${esc(t('同步 Clash'))}</button>
          </div>
        </div>
        ${model.showBatchImport ? `<div class="cr-card-body" style="border-bottom:1px solid var(--hairline);background:var(--surface-2)">
          <div class="cr-field">
            <label>${esc(t('每行一条（支持 http://user:pass@ip:port、socks5://ip:port、ip:port:user:pass 或 名称|地址）'))}</label>
            <textarea class="cr-textarea cr-input-mono" data-field="batch-import-text" placeholder="HK-01|http://user:pass@1.2.3.4:8080&#10;socks5://5.6.7.8:1080&#10;9.10.11.12:8080:user:pass">${esc(model.batchImportText)}</textarea>
          </div>
          <div class="cr-title-row" style="margin-top:8px">
            <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="submit-batch-import" ${model.batchImportBusy ? 'disabled' : ''}>${esc(model.batchImportBusy ? t('导入中…') : t('解析并批量入池（自动去重）'))}</button>
          </div>
        </div>` : ''}
        <div class="cr-table-wrap">
          <table class="cr-table">
            <thead><tr>
              <th style="width:44px">${esc(t('启用'))}</th><th>${esc(t('名称 / 地址'))}</th><th>${esc(t('来源'))}</th><th>${esc(t('已绑账号'))}</th><th>${esc(t('最近测速'))}</th><th>${esc(t('操作'))}</th>
            </tr></thead>
            <tbody>${poolRows || `<tr><td colspan="6"><div class="cr-empty">${esc(t('代理池为空，点右上角「+ 批量粘贴导入」或「同步 Clash」添加'))}</div></td></tr>`}</tbody>
          </table>
        </div>
      </div>
    </div>`;
  }

  function renderProviderSupplyRight(provId, providerOpts) {
    const st = providerLiveStatus(provId);
    const customRec = (model.customProviders || []).find(cp => cp.id === provId) || null;
    const gov = st.govProv || {};
    const sb = gov.sleepBreakdown || {};
    const rb = gov.rhythmBreakdown || {};
    const govDirty = isGovDirtyForAny();

    const groupRows = (st.groups || []).map(g => {
      const isDirect = !g.proxy_group || String(g.proxy_group).toLowerCase() === 'direct';
      return `<tr>
        <td>${isDirect ? `<span class="cr-pill is-warn">${esc(t('直连 (direct)'))}</span>` : `<span class="cr-pill is-info">${esc(g.proxy_group)}</span>`}</td>
        <td class="mono">${Number(g.routable_nodes) || 0}</td>
        <td class="mono">${Number(g.inflight) || 0}</td>
        <td class="mono">${Number(g.recent_dispatches_60s || 0).toFixed(1)}</td>
        <td class="mono">${Number(g.total_dispatched) || 0}</td>
        <td>${g.wave_degraded ? `<span class="cr-pill is-danger">${esc(t('浪涌降级'))}</span>` : `<span class="cr-pill is-ok">${esc(t('正常'))}</span>`}</td>
      </tr>`;
    }).join('');

    const govBlocks = GOV_SPECS.map(spec => {
      const draft = model.govDrafts[spec.key] || (spec.topEnabled ? { enabled: false, providers: {} } : {});
      const box = govProviderContainer(spec, draft);
      const isOn = isPlainObject(box[provId]) && (!spec.topEnabled || draft.enabled !== false) && box[provId].enabled !== false;
      const ruleObj = isPlainObject(box[provId]) ? box[provId] : {};
      const inputsHtml = isOn ? `<div class="cr-gov-section-body"><div class="cr-gov-inputs">
        ${spec.fields.map(f => {
          const attr = `${esc(spec.key)}|${esc(provId)}|${esc(f.path)}`;
          if (f.type === 'bool') {
            return `<div class="cr-field" style="justify-content:flex-end"><label class="cr-check" style="height:26px"><input type="checkbox" data-gov-field="${attr}" ${ruleObj[f.path] === true ? 'checked' : ''}><span>${esc(t(f.label))}</span></label></div>`;
          }
          return `<div class="cr-field"><label>${esc(t(f.label))}</label><input type="number" class="cr-input cr-input-sm cr-input-mono" ${f.min !== undefined ? `min="${f.min}"` : ''} ${f.max !== undefined ? `max="${f.max}"` : ''} data-gov-field="${attr}" value="${esc(ruleObj[f.path] ?? 0)}"></div>`;
        }).join('')}
      </div></div>` : '';

      return `<div class="cr-gov-section ${isOn ? 'is-on' : ''}">
        <div class="cr-gov-section-head">
          <label class="cr-switch">
            <input type="checkbox" data-action="toggle-prov-gov" data-gov-key="${esc(spec.key)}" data-prov="${esc(provId)}" ${isOn ? 'checked' : ''}>
            <strong style="color:var(--text)">${esc(t(spec.title))}</strong>
          </label>
          <span class="cr-field-hint" style="flex:1">${esc(t(spec.desc))}</span>
          <button type="button" class="cr-btn cr-btn-ghost cr-btn-xs" data-action="open-gov-json" data-gov-key="${esc(spec.key)}">${esc(t('高级 JSON'))}</button>
        </div>
        ${inputsHtml}
      </div>`;
    }).join('');

    const rawJsonDrawer = model.govJsonKey ? `<div class="cr-card">
      <div class="cr-card-head">
        <h3>${esc(t('高级 JSON 编辑'))} · <code>${esc(model.govJsonKey)}</code></h3>
        <div class="cr-title-row">
          <button type="button" class="cr-btn cr-btn-xs" data-action="close-gov-json">${esc(t('取消'))}</button>
          <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="save-gov-json" ${model.govSaving ? 'disabled' : ''}>${esc(model.govSaving ? t('保存中…') : t('保存 JSON 立即生效'))}</button>
        </div>
      </div>
      <div class="cr-card-body">
        <textarea class="cr-textarea cr-input-mono" style="min-height:180px" data-field="gov-json-text">${esc(model.govJsonText)}</textarea>
      </div>
    </div>` : '';

    return `<div class="cr-stack">
      <div class="cr-card">
        <div class="cr-card-head">
          <div class="cr-title-row">
            <h3>${esc(providerLabel(provId))}</h3>
            <span class="cr-pill">${esc(provId)}</span>
            ${customRec ? `<span class="cr-pill is-info">${esc(customRec.protocol || 'custom')}</span>` : ''}
          </div>
          <div class="cr-title-row">
            ${customRec ? `<label class="cr-switch">
              <input type="checkbox" data-action="toggle-custom-provider" data-provider-id="${esc(customRec.id)}" ${customRec.enabled !== false ? 'checked' : ''} ${model.customBusyId === customRec.id ? 'disabled' : ''}>
              <span>${esc(customRec.enabled !== false ? t('中转站已启用') : t('中转站已停用'))}</span>
            </label>` : ''}
            <button type="button" class="cr-btn cr-btn-xs" data-action="goto-accounts">${esc(t('账号页 →'))}</button>
            <button type="button" class="cr-btn cr-btn-xs" data-action="goto-gateway">${esc(t('模型管理 →'))}</button>
          </div>
        </div>
      </div>

      <div class="cr-kpi-grid">
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('有效母池 / 总账号'))}</div><div class="cr-kpi-value">${gov.eligible ?? st.routable} / ${st.total}</div><div class="cr-kpi-sub">${esc(t('空壳剔除 {n}', { n: gov.ineligibleExcluded || 0 }))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('当前清醒可用'))}</div><div class="cr-kpi-value" style="color:var(--ok)">${st.awake}</div><div class="cr-kpi-sub">${esc(t('日限 {d} · 休眠 {s} · 节律 {r}', { d: (gov.dailyCapHard || 0) + (gov.dailyCapSoft || 0), s: (sb.offDay || 0) + (sb.nightSleep || 0) + (sb.intradayBreak || 0), r: (rb.hardCeiling || 0) + (rb.fatigueResting || 0) + (rb.resting || 0) }))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('出口 IP 组 / 直连号'))}</div><div class="cr-kpi-value" style="${st.degradedIps > 0 ? 'color:var(--danger)' : (st.directNodes > 0 && st.enabledPool > 0 ? 'color:var(--warn)' : '')}">${st.ipGroupCount} / ${st.directNodes}</div><div class="cr-kpi-sub">${st.degradedIps > 0 ? esc(t('{n} 组浪涌降级', { n: st.degradedIps })) : esc(t('波段正常'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('均值 TTFT / 并发'))}</div><div class="cr-kpi-value">${esc(formatMs(st.ttftMs))}</div><div class="cr-kpi-sub">${esc(t('当前并发 {n}', { n: st.inflight }))}</div></div>
      </div>

      <div class="cr-card">
        <div class="cr-card-head">
          <h3>${esc(t('该渠道的出口 IP 分布与一键均摊'))}</h3>
          <button type="button" class="cr-btn cr-btn-xs" data-action="goto-pool-import">${esc(t('+ 管理/批量导入代理 →'))}</button>
        </div>
        <div class="cr-card-body">
          ${renderDistributeBar(provId, providerOpts)}
          <div class="cr-table-wrap" style="margin-top:12px">
            <table class="cr-table">
              <thead><tr>
                <th>${esc(t('出口代理组'))}</th><th>${esc(t('可路由账号'))}</th><th>${esc(t('并发'))}</th><th>${esc(t('近 60s 派发'))}</th><th>${esc(t('累计派发'))}</th><th>${esc(t('波段状态'))}</th>
              </tr></thead>
              <tbody>${groupRows || `<tr><td colspan="6"><div class="cr-empty">${esc(t('该供应商当前暂无活跃代理组遥测'))}</div></td></tr>`}</tbody>
            </table>
          </div>
        </div>
      </div>

      ${rawJsonDrawer}

      <div class="cr-card">
        <div class="cr-card-head">
          <div class="cr-title-row">
            <h3>${esc(t('该渠道防封治理四件套（0ms 热生效）'))}</h3>
            ${govDirty ? `<span class="cr-pill is-warn">${esc(t('有未保存修改'))}</span>` : `<span class="cr-pill">${esc(t('已同步'))}</span>`}
          </div>
          <div class="cr-title-row">
            <button type="button" class="cr-btn cr-btn-xs" data-action="reload-gov">${esc(t('重置'))}</button>
            <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="save-prov-gov" ${model.govSaving || !govDirty ? 'disabled' : ''}>${esc(model.govSaving ? t('保存中…') : t('保存该渠道治理'))}</button>
          </div>
        </div>
        <div class="cr-card-body">
          <div class="cr-gov-accordion">${govBlocks}</div>
        </div>
      </div>
    </div>`;
  }

  function renderSupplyView(providerOpts) {
    const ip = ipDiagnostics();
    const isPool = model.selectedSupply === '__pool__';
    const provItemsHtml = providerOpts.map(opt => {
      const selected = model.selectedSupply === opt.id;
      const st = providerLiveStatus(opt.id);
      const govTags = providerActiveGovTags(opt.id);
      const ipPill = st.degradedIps > 0
        ? `<span class="cr-pill is-danger">${esc(t('降级'))}</span>`
        : st.directNodes > 0 && st.enabledPool > 0
          ? `<span class="cr-pill is-warn">${esc(t('直连 {n}', { n: st.directNodes }))}</span>`
          : st.ipGroupCount > 0
            ? `<span class="cr-pill is-info">${esc(t('{n} IP', { n: st.ipGroupCount }))}</span>`
            : '';
      return `<div class="cr-rail-item ${selected ? 'is-selected' : ''} ${opt.enabled === false ? 'is-off' : ''}" data-action="select-supply" data-supply-id="${esc(opt.id)}">
        <div class="cr-rail-item-top">
          <span class="cr-rail-item-title">${esc(opt.label)}</span>
          ${ipPill}
        </div>
        <div class="cr-rail-item-meta">
          <span>${esc(t('清醒 {a}/{t}', { a: st.awake, t: st.total }))}</span>
          <span>${govTags.length ? esc(govTags.join('·')) : esc(opt.custom ? t('外模中转') : t('未设防封'))}</span>
        </div>
      </div>`;
    }).join('');

    const rightHtml = isPool
      ? renderGlobalPoolRight(providerOpts)
      : renderProviderSupplyRight(model.selectedSupply, providerOpts);

    return `<div class="cr-master-detail">
      <div class="cr-card">
        <div class="cr-rail-section-label"><span>${esc(t('共享出口库存'))}</span></div>
        <div style="padding:0 10px 6px">
          <div class="cr-rail-item ${isPool ? 'is-selected' : ''}" data-action="select-supply" data-supply-id="__pool__">
            <div class="cr-rail-item-top">
              <span class="cr-rail-item-title">${esc(t('全部 IP 代理池'))}</span>
              <span class="cr-pill ${ip.enabledProxies > 0 ? 'is-ok' : 'is-warn'}">${ip.enabledProxies}/${ip.totalProxies}</span>
            </div>
            <div class="cr-rail-item-meta">
              <span>${esc(t('批量导入 / 测速 / 全局分摊'))}</span>
              ${(ip.direct + ip.broken) > 0 && ip.enabledProxies > 0 ? `<span style="color:var(--warn)">${esc(t('待补 {n}', { n: ip.direct + ip.broken }))}</span>` : ''}
            </div>
          </div>
        </div>
        <div class="cr-rail-section-label"><span>${esc(t('按供应商管理 ({n})', { n: providerOpts.length }))}</span></div>
        <div class="cr-rail-list">${provItemsHtml}</div>
      </div>
      ${rightHtml}
    </div>`;
  }

  // ─── 视图三：排障 & 回放 ────────────────────────────────────

  function renderDiagnoseResolveView(modelsList) {
    const probe = model.probe;
    const nowMs = Number(probe?.sampled_at_ms) || Date.now();
    const channels = Array.isArray(probe?.channels) ? probe.channels : [];
    const chipsHtml = modelsList.slice(0, 20).map(m =>
      `<button type="button" class="cr-model-chip" data-action="pick-resolve-model" data-model="${esc(m)}">${esc(m)}</button>`
    ).join('');

    const chRows = channels.map(ch => {
      const st = String(ch.state || 'healthy');
      const cls = st === 'open' ? 'is-danger' : st === 'demoted' ? 'is-warn' : 'is-ok';
      const label = st === 'open' ? t('熔断') : st === 'demoted' ? t('降权') : t('健康');
      const until = st === 'open' ? ch.open_until_ms : st === 'demoted' ? ch.demote_until_ms : 0;
      const cacheBadge = ch.cache_telemetry_observed
        ? `<span class="cr-pill is-ok">${formatPct(ch.sticky_cache_pct_10m)} (${ch.sticky_cache_samples_10m || 0})</span>`
        : `<span class="cr-pill" title="${esc(t('上游未上报 cached_tokens，不触发 LowCache 误伤'))}">${esc(t('未上报'))}</span>`;
      return `<tr>
        <td><strong>${esc(providerLabel(ch.provider))}</strong><span class="cr-mono-sub">${esc(ch.provider)}</span></td>
        <td class="mono">${esc(ch.model)}</td>
        <td><span class="cr-pill ${cls}">${esc(label)}</span>${ch.reason ? `<span class="cr-mono-sub">${esc(ch.reason)}</span>` : ''}</td>
        <td class="mono">${until ? formatRemaining(until, nowMs) : '—'}</td>
        <td class="mono">${formatPct(ch.outage_fail_pct_60s)} (${ch.outage_samples_60s || 0})</td>
        <td class="mono">${formatMs(ch.p90_ttft_ms)} / ${formatMs(ch.ewma_ttft_ms)}</td>
        <td>${cacheBadge}</td>
      </tr>`;
    }).join('');

    return `<div class="cr-stack">
      <div class="cr-kpi-grid">
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('可路由 / 总槽位'))}</div><div class="cr-kpi-value">${probe ? `${Number(probe.enabled_routable_slots) || 0} / ${Number(probe.total_slots) || 0}` : '—'}</div><div class="cr-kpi-sub">${esc(t('调度池实时账号'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('进行中请求'))}</div><div class="cr-kpi-value">${probe ? Number(probe.total_inflight) || 0 : '—'}</div><div class="cr-kpi-sub">${esc(t('当前并发'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('累计调度派发'))}</div><div class="cr-kpi-value">${probe ? Number(probe.total_dispatched) || 0 : '—'}</div><div class="cr-kpi-sub">${esc(t('启动以来累计'))}</div></div>
        <div class="cr-kpi"><div class="cr-kpi-label">${esc(t('活跃粘滞会话'))}</div><div class="cr-kpi-value">${probe ? Number(probe.active_sticky_sessions) || 0 : '—'}</div><div class="cr-kpi-sub"><button type="button" class="cr-btn cr-btn-danger cr-btn-xs" style="margin-top:4px" data-action="clear-all-sticky">${esc(t('一键清全部粘滞'))}</button></div></div>
      </div>

      <div class="cr-card">
        <div class="cr-card-head">
          <h3>${esc(t('模型路由实时试算（Dry-Run）'))}</h3>
          <span class="muted">${esc(t('输入任意模型，查看最终命中的规则、Tier 比例、可用账号与拦截原因'))}</span>
        </div>
        <div class="cr-card-body">
          <div class="cr-resolve-bar">
            <input type="text" class="cr-input cr-input-mono" list="cr-known-models" data-field="resolve-input" placeholder="${esc(t('输入模型 ID，如 glm-5.3 / claude-sonnet-4-5'))}" value="${esc(model.resolveInput)}">
            <button type="button" class="cr-btn cr-btn-primary" data-action="run-resolve" ${model.resolveLoading ? 'disabled' : ''}>${esc(model.resolveLoading ? t('解析中…') : t('立即试算'))}</button>
          </div>
          ${chipsHtml ? `<div class="cr-model-chips">${chipsHtml}</div>` : ''}
          ${model.resolveError ? `<div class="cr-banner is-error" style="margin-top:10px"><span>${esc(model.resolveError)}</span></div>` : ''}
          ${model.resolveResult ? renderResolveResultHtml(model.resolveResult) : ''}
        </div>
      </div>

      <div class="cr-card">
        <div class="cr-card-head">
          <h3>${esc(t('通道熔断与缓存遥测（Provider × Model）'))}</h3>
          <button type="button" class="cr-btn cr-btn-xs" data-action="reload-probe" ${model.probeLoading ? 'disabled' : ''}>${esc(model.probeLoading ? t('刷新中…') : t('刷新探针'))}</button>
        </div>
        <div class="cr-table-wrap">
          <table class="cr-table">
            <thead><tr>
              <th>${esc(t('提供商'))}</th><th>${esc(t('模型'))}</th><th>${esc(t('通道态'))}</th><th>${esc(t('剩余窗口'))}</th><th>${esc(t('60s 失败率'))}</th><th>${esc(t('P90 / EWMA TTFT'))}</th><th>${esc(t('10m 缓存命中'))}</th>
            </tr></thead>
            <tbody>${chRows || `<tr><td colspan="7"><div class="cr-empty">${esc(t('近期暂无通道健康异常或采样记录'))}</div></td></tr>`}</tbody>
          </table>
        </div>
      </div>
    </div>`;
  }

  // ─── 顶层渲染入口 ───────────────────────────────────────────

  function render() {
    const host = ensureHost();
    if (!host) return;
    syncRoutingView();
    const dirty = isDirty();
    const validationErrors = validateDraft(model.draft);
    const modelsList = knownModels();
    const providerOpts = allProviderOptions();
    const ip = ipDiagnostics();
    const ipHasAlert = ip.degradedGroups > 0 || (ip.broken > 0 && ip.enabledProxies > 0);
    const classicSurface = isUsingClassicSurface();

    // 顶部统一 3 视图导航条（全视图同位置零跳动）
    let rightStripHtml = '';
    if (model.classicOverlay) {
      rightStripHtml = `<button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="close-classic-overlay">${esc(t('← 返回路由编排'))}</button>`;
    } else if (model.view === 'orchestrate') {
      rightStripHtml = `
        <label class="cr-check" title="${esc(t('保存生效后自动清理受影响模型的会话粘滞'))}">
          <input type="checkbox" data-field="clear-sticky-on-save" ${model.clearStickyOnSave ? 'checked' : ''}>
          <span>${esc(t('保存清粘滞'))}</span>
        </label>
        <button type="button" class="cr-btn cr-btn-xs" data-action="reload-all" ${model.loading ? 'disabled' : ''}>${esc(model.loading ? t('刷新中…') : t('刷新'))}</button>
        <button type="button" class="cr-btn cr-btn-xs" data-action="discard-draft" style="${dirty ? '' : 'display:none'}">${esc(t('放弃'))}</button>
        <button type="button" class="cr-btn cr-btn-primary cr-btn-xs" data-action="save-draft" ${model.saving || (!dirty && !model.saveError) || validationErrors.length > 0 ? 'disabled' : ''}>${esc(model.saving ? t('保存中…') : t('保存生效'))}</button>
      `;
    } else if (model.view === 'diagnose') {
      rightStripHtml = `<div class="cr-subpills">
        <button type="button" class="cr-subpill ${model.diagnoseSub === 'resolve' ? 'active' : ''}" data-action="switch-diagnose-sub" data-sub="resolve">${esc(t('实时试算 & 熔断'))}</button>
        <button type="button" class="cr-subpill ${model.diagnoseSub === 'replay' ? 'active' : ''}" data-action="switch-diagnose-sub" data-sub="replay">${esc(t('历史请求回放'))}</button>
      </div>`;
    } else {
      rightStripHtml = `<button type="button" class="cr-btn cr-btn-xs" data-action="reload-supply">${esc(t('刷新状态'))}</button>`;
    }

    const topStrip = `<div class="cr-top-strip">
      <div class="cr-tabs" role="tablist">
        <button type="button" class="cr-tab ${model.view === 'orchestrate' && !model.classicOverlay ? 'active' : ''}" data-action="switch-view" data-view="orchestrate">
          <span>${esc(t('路由编排'))}</span>
          <span class="cr-tab-count">${(model.draft.rules || []).length}</span>
          ${dirty ? '<span class="cr-tab-dot"></span>' : ''}
        </button>
        <button type="button" class="cr-tab ${model.view === 'supply' && !model.classicOverlay ? 'active' : ''}" data-action="switch-view" data-view="supply">
          <span>${esc(t('供给与 IP 池'))}</span>
          <span class="cr-tab-count">${ip.enabledProxies}/${ip.totalProxies}</span>
          ${ipHasAlert ? `<span class="cr-tab-dot ${ip.degradedGroups > 0 ? 'is-danger' : ''}"></span>` : ''}
        </button>
        <button type="button" class="cr-tab ${model.view === 'diagnose' && !model.classicOverlay ? 'active' : ''}" data-action="switch-view" data-view="diagnose">
          <span>${esc(t('排障 & 回放'))}</span>
        </button>
      </div>
      <div class="cr-top-actions">${rightStripHtml}</div>
    </div>`;

    if (classicSurface) {
      const banner = model.classicOverlay
        ? `<div class="cr-banner is-info">
            <span>${esc(t('进阶规则视图（错误处理 / 视觉·标题·压缩特殊路由 / 虚拟路由组）—— 常规模型主备与权重请点右上角返回「路由编排」。'))}</span>
          </div>`
        : '';
      host.innerHTML = `<div class="cr-root">${topStrip}${banner}</div>`;
      return;
    }

    const datalistHtml = `<datalist id="cr-known-models">${modelsList.map(m => `<option value="${esc(m)}"></option>`).join('')}</datalist>`;
    const bodyHtml = model.view === 'orchestrate'
      ? renderOrchestrateView(modelsList, providerOpts)
      : model.view === 'supply'
        ? renderSupplyView(providerOpts)
        : renderDiagnoseResolveView(modelsList);

    host.innerHTML = `<div class="cr-root">
      ${datalistHtml}
      ${topStrip}
      <div data-role="validation-slot">${renderErrorBannerHtml(validationErrors)}</div>
      ${bodyHtml}
    </div>`;
  }

  // ─── 事件委托 ───────────────────────────────────────────────

  function bindHostListeners(host) {
    if (hostListenersBound) return;
    hostListenersBound = true;

    host.addEventListener('click', event => {
      if (event.target.closest('[data-stop="1"]')) return;
      const target = event.target.closest('[data-action]');
      if (!target) return;
      const action = target.dataset.action;

      if (action === 'switch-view') { switchView(target.dataset.view); return; }
      if (action === 'switch-diagnose-sub') {
        const sub = target.dataset.sub;
        if (sub === 'resolve' || sub === 'replay') {
          model.diagnoseSub = sub;
          model.classicOverlay = '';
          ensureHost();
          syncRoutingView();
          render();
          if (sub === 'replay') { void window.wbRoutingPanel?.load?.(); syncClassicInternalMode(true); }
          else void loadProbeAndCustom({ silent: true });
        }
        return;
      }
      if (action === 'open-classic-special') { openClassicOverlay('special'); return; }
      if (action === 'close-classic-overlay') { model.classicOverlay = ''; syncRoutingView(); render(); return; }
      if (action === 'goto-supply-prov') { openSupplyForProvider(target.dataset.prov); return; }
      if (action === 'goto-pool-import') {
        model.selectedSupply = '__pool__';
        model.showBatchImport = true;
        render();
        return;
      }

      if (action === 'reload-all') {
        void Promise.all([
          loadChannelsAndGlobal({ preserveDirty: false }),
          loadProbeAndCustom({ silent: false }),
          loadIpPool({ silent: true }),
          loadGovernance({ silent: true, forceDraft: true }),
        ]);
        return;
      }
      if (action === 'reload-supply') {
        void Promise.all([loadIpPool({ silent: false }), loadGovernance({ silent: true, forceDraft: true }), loadProbeAndCustom({ silent: true })]);
        return;
      }
      if (action === 'force-reload') { void loadChannelsAndGlobal({ preserveDirty: false }); return; }
      if (action === 'reload-probe') { void loadProbeAndCustom({ silent: false }); return; }
      if (action === 'reload-gov') { void loadGovernance({ silent: false, forceDraft: true }); return; }
      if (action === 'discard-draft') { discardDraft(); return; }
      if (action === 'save-draft') { void saveDraft(); return; }
      if (action === 'save-global-routing') { void saveGlobalRouting(); return; }
      if (action === 'quick-create-rule') { void quickCreateRule(); return; }
      if (action === 'toggle-advanced') { model.showAdvanced = !model.showAdvanced; render(); return; }
      if (action === 'select-global') { model.selectedOrchestrate = '__global__'; render(); return; }
      if (action === 'add-rule') { addRule(); return; }
      if (action === 'select-rule') {
        const idx = Number(target.dataset.ruleIdx);
        if (Number.isInteger(idx) && idx >= 0 && idx < model.draft.rules.length) {
          model.selectedOrchestrate = `rule:${idx}`;
          model.inlineResolveModel = '';
          model.inlineResolveResult = null;
          model.inlineResolveError = '';
          render();
        }
        return;
      }
      if (action === 'duplicate-rule') { duplicateRule(Number(target.dataset.ruleIdx)); return; }
      if (action === 'delete-rule') { deleteRule(Number(target.dataset.ruleIdx)); return; }
      if (action === 'add-channel') { addChannelToSelected(); return; }
      if (action === 'remove-channel') { removeChannelFromSelected(Number(target.dataset.chIdx)); return; }
      if (action === 'set-ch-tier') {
        const idx = selectedRuleIndex();
        const rule = idx >= 0 ? model.draft.rules[idx] : null;
        const chIdx = Number(target.dataset.chIdx);
        const tier = Number(target.dataset.tier);
        if (rule && rule.channels[chIdx] && Number.isInteger(tier)) { rule.channels[chIdx].priority = tier; render(); }
        return;
      }
      if (action === 'set-ch-weight') {
        const idx = selectedRuleIndex();
        const rule = idx >= 0 ? model.draft.rules[idx] : null;
        const chIdx = Number(target.dataset.chIdx);
        const weight = Number(target.dataset.weight);
        if (rule && rule.channels[chIdx] && Number.isFinite(weight)) {
          rule.channels[chIdx].weight = weight;
          const numInput = host.querySelector(`input[data-field="ch-weight"][data-ch-idx="${chIdx}"]`);
          if (numInput) numInput.value = String(weight);
          const rangeInput = host.querySelector(`input[data-field="ch-weight-range"][data-ch-idx="${chIdx}"]`);
          if (rangeInput) rangeInput.value = String(Math.min(100, Math.max(1, weight)));
          syncComputedUiInPlace();
        }
        return;
      }
      if (action === 'equalize-tier') { equalizeTierWeights(Number(target.dataset.tier)); return; }
      if (action === 'run-inline-resolve') {
        const input = host.querySelector('input[data-field="inline-resolve-model"]');
        void runResolve(input ? input.value : model.inlineResolveModel, { target: 'inline' });
        return;
      }
      if (action === 'run-resolve') {
        const input = host.querySelector('input[data-field="resolve-input"]');
        void runResolve(input ? input.value : model.resolveInput, { target: 'tab' });
        return;
      }
      if (action === 'pick-resolve-model') { if (target.dataset.model) void runResolve(target.dataset.model, { target: 'tab' }); return; }
      if (action === 'clear-model-sticky') { if (target.dataset.model) void clearSticky(target.dataset.model); return; }
      if (action === 'clear-all-sticky') { void clearSticky(''); return; }
      if (action === 'goto-gateway') { window.wbApp?.showPage?.('gateway'); return; }
      if (action === 'goto-accounts') { window.wbApp?.showPage?.('accounts'); return; }

      // 供给与 IP 池动作
      if (action === 'select-supply') {
        const sid = target.dataset.supplyId || '__pool__';
        if (sid !== model.selectedSupply) {
          model.selectedSupply = sid;
          model.distProvider = sid === '__pool__' ? 'all' : sid;
          model.distPreview = null;
          model.govJsonKey = '';
          render();
        }
        return;
      }
      if (action === 'quick-fix-unassigned') {
        model.distProvider = 'all';
        model.distMode = 'fill_unassigned';
        model.distOnlyEnabled = true;
        void runDistribute({ dryRun: true, providerOverride: 'all' });
        return;
      }
      if (action === 'preview-distribute') {
        const fixedProv = target.dataset.prov || undefined;
        void runDistribute({ dryRun: true, providerOverride: fixedProv });
        return;
      }
      if (action === 'apply-distribute') {
        const fixedProv = target.dataset.prov || undefined;
        void runDistribute({ dryRun: false, providerOverride: fixedProv });
        return;
      }
      if (action === 'toggle-batch-import') { model.showBatchImport = !model.showBatchImport; render(); return; }
      if (action === 'submit-batch-import') { void submitBatchProxyImport(); return; }
      if (action === 'test-proxy') { void testSingleProxy(target.dataset.proxyId); return; }
      if (action === 'test-all-proxies') { void testAllProxies(); return; }
      if (action === 'disable-failed-proxies') { void disableFailedProxies(); return; }
      if (action === 'sync-clash') { void syncClashPool(); return; }
      if (action === 'remove-proxy') { void removeProxyItem(target.dataset.proxyId, target.dataset.proxyName); return; }

      // 供应商防封治理动作
      if (action === 'save-prov-gov') { void saveProviderGovernanceAll(); return; }
      if (action === 'open-gov-json') {
        const k = target.dataset.govKey;
        if (k) {
          model.govJsonKey = k;
          model.govJsonText = JSON.stringify(model.govDrafts[k] || {}, null, 2);
          render();
        }
        return;
      }
      if (action === 'close-gov-json') { model.govJsonKey = ''; render(); return; }
      if (action === 'save-gov-json') { void saveRawGovJson(model.govJsonKey); }
    });

    host.addEventListener('change', event => {
      const el = event.target;
      if (!el) return;
      if (el.dataset.action === 'toggle-rule-rail') {
        const idx = Number(el.dataset.ruleIdx);
        if (model.draft.rules[idx]) { model.draft.rules[idx].enabled = el.checked; render(); }
        return;
      }
      if (el.dataset.action === 'toggle-custom-provider') {
        if (el.dataset.providerId) void toggleCustomProvider(el.dataset.providerId, el.checked);
        return;
      }
      if (el.dataset.action === 'toggle-proxy') {
        if (el.dataset.proxyId) void toggleProxyEnabled(el.dataset.proxyId, el.checked);
        return;
      }
      if (el.dataset.action === 'toggle-prov-gov') {
        const key = el.dataset.govKey;
        const prov = el.dataset.prov;
        const spec = GOV_SPECS.find(s => s.key === key);
        if (spec && prov) {
          const draft = model.govDrafts[key] || (spec.topEnabled ? { enabled: true, providers: {} } : {});
          model.govDrafts[key] = draft;
          const box = govProviderContainer(spec, draft);
          if (el.checked) {
            if (spec.topEnabled) draft.enabled = true;
            box[prov] = isPlainObject(box[prov]) ? { ...box[prov], enabled: true } : spec.defaultRule();
          } else {
            delete box[prov];
          }
          render();
        }
        return;
      }
      if (el.dataset.globalField) {
        const k = el.dataset.globalField;
        model.globalRouting[k] = el.type === 'checkbox' ? el.checked : (el.type === 'number' ? toInt(el.value, 1) : el.value);
        render();
        return;
      }
      if (el.dataset.govField && el.type === 'checkbox') {
        const [key, prov, path] = el.dataset.govField.split('|');
        const spec = GOV_SPECS.find(s => s.key === key);
        if (spec && model.govDrafts[key]) {
          const box = govProviderContainer(spec, model.govDrafts[key]);
          if (isPlainObject(box[prov])) { box[prov][path] = el.checked; render(); }
        }
        return;
      }

      const field = el.dataset.field;
      if (!field) return;
      if (field === 'global-enabled') { model.draft.enabled = el.checked; render(); return; }
      if (field === 'clear-sticky-on-save') { model.clearStickyOnSave = el.checked; return; }
      if (field === 'quick-match-type') { model.quickMatchType = el.value; return; }
      if (field === 'dist-provider') { model.distProvider = el.value; model.distPreview = null; return; }
      if (field === 'dist-mode') { model.distMode = el.value; model.distPreview = null; return; }
      if (field === 'dist-only-enabled') { model.distOnlyEnabled = el.checked; model.distPreview = null; return; }

      const idx = selectedRuleIndex();
      const rule = idx >= 0 ? model.draft.rules[idx] : null;
      if (!rule) return;
      if (field === 'rule-match-type') {
        rule.matchType = el.value;
        if (rule.matchType === 'default') rule.pattern = '*';
        else if (rule.pattern === '*') rule.pattern = '';
        render();
        return;
      }
      if (field === 'rule-enabled') { rule.enabled = el.checked; render(); return; }
      if (field === 'rule-ignore-low-cache') { rule.ignoreLowCache = el.checked; syncComputedUiInPlace(); return; }
      const chIdx = Number(el.dataset.chIdx);
      const ch = Number.isInteger(chIdx) ? rule.channels[chIdx] : null;
      if (!ch) return;
      if (field === 'ch-enabled') {
        ch.enabled = el.checked;
        if (ch.enabled && (!Number.isInteger(ch.weight) || ch.weight < 1)) ch.weight = 100;
        render();
      } else if (field === 'ch-provider') {
        ch.provider = String(el.value || '').trim().toLowerCase();
        render();
      } else if (field === 'ch-ignore-low-cache') {
        ch.ignoreLowCache = el.value === 'true' ? true : el.value === 'false' ? false : null;
        syncComputedUiInPlace();
      }
    });

    host.addEventListener('input', event => {
      const el = event.target;
      if (!el) return;
      if (el.dataset.globalField && el.type === 'number') {
        model.globalRouting[el.dataset.globalField] = toInt(el.value, 1);
        const btn = host.querySelector('[data-action="save-global-routing"]');
        if (btn) btn.disabled = model.savingGlobal || !isGlobalDirty();
        return;
      }
      if (el.dataset.govField && el.type !== 'checkbox') {
        const [key, prov, path] = el.dataset.govField.split('|');
        const spec = GOV_SPECS.find(s => s.key === key);
        if (spec && model.govDrafts[key]) {
          const box = govProviderContainer(spec, model.govDrafts[key]);
          if (isPlainObject(box[prov])) {
            box[prov][path] = el.value === '' ? 0 : toInt(el.value, 0);
            const saveBtn = host.querySelector('[data-action="save-prov-gov"]');
            if (saveBtn) saveBtn.disabled = model.govSaving || !isGovDirtyForAny();
          }
        }
        return;
      }
      const field = el.dataset.field;
      if (!field) return;
      if (field === 'quick-model') { model.quickModel = el.value; return; }
      if (field === 'batch-import-text') { model.batchImportText = el.value; return; }
      if (field === 'gov-json-text') { model.govJsonText = el.value; return; }
      if (field === 'resolve-input') { model.resolveInput = el.value; return; }
      if (field === 'inline-resolve-model') { model.inlineResolveModel = el.value; return; }
      if (field === 'rule-search') {
        model.ruleSearch = el.value;
        const pos = el.selectionStart;
        render();
        const nextInput = host.querySelector('input[data-field="rule-search"]');
        if (nextInput) { nextInput.focus(); if (typeof pos === 'number') nextInput.setSelectionRange(pos, pos); }
        return;
      }
      const idx = selectedRuleIndex();
      const rule = idx >= 0 ? model.draft.rules[idx] : null;
      if (!rule) return;
      if (field === 'rule-name') { rule.name = el.value; syncComputedUiInPlace(); return; }
      if (field === 'rule-id') { rule.id = el.value; syncComputedUiInPlace(); return; }
      if (field === 'rule-pattern') { rule.pattern = el.value; syncComputedUiInPlace(); return; }
      if (field === 'rule-priority') { rule.priority = el.value === '' ? 0 : toInt(el.value, 0); syncComputedUiInPlace(); return; }
      const chIdx = Number(el.dataset.chIdx);
      const ch = Number.isInteger(chIdx) ? rule.channels[chIdx] : null;
      if (!ch) return;
      if (field === 'ch-priority') { ch.priority = el.value === '' ? 0 : toInt(el.value, 0); syncComputedUiInPlace(); }
      else if (field === 'ch-weight-range') {
        const v = toInt(el.value, 1);
        ch.weight = v;
        const numInput = host.querySelector(`input[data-field="ch-weight"][data-ch-idx="${chIdx}"]`);
        if (numInput) numInput.value = String(v);
        syncComputedUiInPlace();
      } else if (field === 'ch-weight') {
        const v = el.value === '' ? 0 : toInt(el.value, 0);
        ch.weight = v;
        const rangeInput = host.querySelector(`input[data-field="ch-weight-range"][data-ch-idx="${chIdx}"]`);
        if (rangeInput) rangeInput.value = String(Math.min(100, Math.max(1, v)));
        syncComputedUiInPlace();
      } else if (field === 'ch-upstream') { ch.upstreamModel = el.value; syncComputedUiInPlace(); }
    });

    host.addEventListener('keydown', event => {
      if (event.key !== 'Enter') return;
      const field = event.target?.dataset?.field;
      if (field === 'quick-model') { event.preventDefault(); void quickCreateRule(); }
      else if (field === 'resolve-input') { event.preventDefault(); void runResolve(event.target.value, { target: 'tab' }); }
      else if (field === 'inline-resolve-model') { event.preventDefault(); void runResolve(event.target.value, { target: 'inline' }); }
    });
  }

  window.addEventListener('wb:page', event => {
    if (event?.detail === PAGE_KEY) {
      hookClassicDeepLinks();
      ensureHost();
      syncRoutingView();
      if (isUsingClassicSurface()) window.requestAnimationFrame(() => window.dispatchEvent(new Event('resize')));
    } else {
      leave();
    }
  });

  window.addEventListener('wb:app-ready', () => { hookClassicDeepLinks(); });
  window.addEventListener('wb:routing-errors-open', () => {
    if (model.classicOverlay !== 'errors') openClassicOverlay('errors');
  });

  window.wbChannelRoutingPanel = {
    ensureHost,
    load,
    leave,
    switchView,
    openSupplyForProvider,
    topbarChips,
    render,
  };
})();
