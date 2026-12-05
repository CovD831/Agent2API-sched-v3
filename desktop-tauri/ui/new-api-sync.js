/* Agent2API · 对外发布中心（路线 A：全站分组编排器 —— 品牌 × 分组 × 多上游 × GroupGroupRatio × 峰谷定时） */
/* global wbI18n, wbToast, wbApp */
(() => {
  'use strict';

  const HOST_ID = 'page-new-api-publish';
  const PAGE_KEY = 'publish';
  const VIEW_STORAGE_KEY = 'workbuddy-publish-view-v1';
  const VALID_VIEWS = ['catalog', 'sync', 'connection'];
  const RATIO_PRESETS = [0.05, 0.075, 0.25, 0.35, 0.5, 1.0, 1.5];
  const BRAND_PRESETS = ['Claude', 'OpenAI', 'Gemini', '国产模型', '视频与绘图', '其他'];

  const SOURCE_MODES = [
    { value: 'agent2api', label: 'Agent2API 号池', hint: '由本机 Agent2API 专属隔离 Key 供应' },
    { value: 'external', label: '外站多上游', hint: '1 个分组绑定 1~N 条外站/现网渠道，New API 智能路由' },
    { value: 'hybrid', label: '号池 + 外站混合', hint: '同一分组同时挂载本机号池与外站兜底上游' },
  ];

  const CHANNEL_TYPES = [
    { value: 1, label: 'OpenAI 通用（type=1，兼容 Chat/Responses）' },
    { value: 14, label: 'Anthropic 原生（type=14，Claude /v1/messages）' },
    { value: 24, label: 'Gemini 原生（type=24）' },
  ];

  const PARAM_OVERRIDE_PRESETS = {
    gpt_fast: '{"operations":[{"path":"service_tier","mode":"set","value":"priority"}]}',
    speed_fast: '{"operations":[{"path":"speed","mode":"set","value":"fast"}]}',
  };

  const t = (text, vars) => {
    if (window.wbI18n && typeof window.wbI18n.t === 'function') {
      return window.wbI18n.t(text, vars);
    }
    if (!vars) return text;
    return String(text).replace(/\{(\w+)\}/g, (_, k) => (k in vars ? String(vars[k]) : `{${k}}`));
  };

  const esc = (v) => String(v == null ? '' : v)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');

  function toast(msg, type = 'info') {
    if (typeof window.wbToast === 'function') {
      window.wbToast(msg, type);
    } else if (window.wbApp && typeof window.wbApp.toast === 'function') {
      window.wbApp.toast(msg, type);
    }
  }

  function clone(v) {
    return JSON.parse(JSON.stringify(v));
  }

  function parseTokenList(raw) {
    const seen = new Set();
    const out = [];
    for (const part of String(raw || '').split(/[\n,，]+/)) {
      const s = part.trim();
      if (!s) continue;
      const lower = s.toLowerCase();
      if (!seen.has(lower)) {
        seen.add(lower);
        out.push(s);
      }
    }
    return out;
  }

  function formatTime(ms) {
    const n = Number(ms);
    if (!Number.isFinite(n) || n <= 0) return '—';
    try {
      return new Date(n).toLocaleString();
    } catch {
      return String(n);
    }
  }

  function formatDurationMinutes(mins) {
    const m = Number(mins);
    if (!Number.isFinite(m) || m < 0) return '';
    const h = Math.floor(m / 60);
    const rem = m % 60;
    if (h > 0 && rem > 0) return `${h}h ${rem}m`;
    if (h > 0) return `${h}h`;
    return `${rem}m`;
  }

  function formatRatio(val) {
    const n = Number(val);
    if (!Number.isFinite(n)) return '0';
    return Number(n.toFixed(4)).toString();
  }

  // ─── 桥接调用（兼容 Web Shim 与 Tauri 桌面桥）─────────────────────────────

  async function apiCall(shimMethod, method, path, payload) {
    const desktop = window.workbuddyDesktop;
    if (desktop && typeof desktop[shimMethod] === 'function') {
      return payload === undefined ? desktop[shimMethod]() : desktop[shimMethod](payload);
    }
    const headers = { Accept: 'application/json' };
    if (payload !== undefined) headers['Content-Type'] = 'application/json';
    const resp = await fetch(path, {
      method,
      headers,
      body: payload === undefined ? undefined : JSON.stringify(payload),
    });
    const text = await resp.text();
    let json = null;
    try { json = text ? JSON.parse(text) : null; } catch { /* ignore */ }
    if (!resp.ok || (json && json.success === false)) {
      throw new Error((json && (json.message || json.error?.message)) || `HTTP ${resp.status}`);
    }
    return json && Object.prototype.hasOwnProperty.call(json, 'data') ? json.data : json;
  }

  // ─── 状态模型 ─────────────────────────────────────────────────────────────

  function readSavedView() {
    try {
      const v = localStorage.getItem(VIEW_STORAGE_KEY);
      return VALID_VIEWS.includes(v) ? v : 'catalog';
    } catch {
      return 'catalog';
    }
  }

  function persistView(v) {
    try { localStorage.setItem(VIEW_STORAGE_KEY, v); } catch { /* ignore */ }
  }

  function defaultPeakSchedule(tierRatio = 0.35) {
    const half = Math.round((Number(tierRatio) || 0.35) * 5000) / 10000;
    return {
      enabled: false,
      offPeakStart: '00:30',
      offPeakEnd: '08:30',
      offPeakRatio: half > 0 ? half : 0.175,
      utcOffsetHours: 8,
    };
  }

  function ensureTierDefaults(raw) {
    const tier = raw || {};
    const mode = ['agent2api', 'external', 'hybrid'].includes(tier.sourceMode) ? tier.sourceMode : 'agent2api';
    const exts = Array.isArray(tier.externalChannels) ? tier.externalChannels.map((ext, idx) => ({
      id: ext.id || `ext-${idx + 1}`,
      name: ext.name || '',
      channelType: Number(ext.channelType) || Number(tier.channelType) || 1,
      newApiChannelId: ext.newApiChannelId == null || ext.newApiChannelId === '' ? null : Number(ext.newApiChannelId),
      baseUrl: ext.baseUrl || '',
      apiKey: ext.apiKey || '',
      hasApiKey: Boolean(ext.hasApiKey),
      apiKeyMasked: ext.apiKeyMasked || '',
      clearApiKey: Boolean(ext.clearApiKey),
      models: Array.isArray(ext.models) ? ext.models.slice() : [],
      enabled: ext.enabled !== false,
      priority: Number(ext.priority) || 0,
      weight: Number(ext.weight) || 0,
      paramOverride: ext.paramOverride || '',
    })) : [];
    const vipRatios = {};
    if (tier.vipRatios && typeof tier.vipRatios === 'object' && !Array.isArray(tier.vipRatios)) {
      for (const [k, v] of Object.entries(tier.vipRatios)) {
        const key = String(k || '').trim();
        if (key) vipRatios[key] = Number(v);
      }
    }
    const peakSchedule = tier.peakSchedule && typeof tier.peakSchedule === 'object'
      ? {
          enabled: Boolean(tier.peakSchedule.enabled),
          offPeakStart: tier.peakSchedule.offPeakStart || '00:30',
          offPeakEnd: tier.peakSchedule.offPeakEnd || '08:30',
          offPeakRatio: Number(tier.peakSchedule.offPeakRatio ?? 0.175),
          utcOffsetHours: Number(tier.peakSchedule.utcOffsetHours ?? 8),
        }
      : null;

    return {
      id: tier.id || '',
      brand: tier.brand || '其他',
      group: tier.group || '',
      label: tier.label || '',
      ratio: Number(tier.ratio ?? 1.0),
      userSelectable: tier.userSelectable !== false,
      sourceMode: mode,
      channelName: tier.channelName || '',
      channelType: Number(tier.channelType) || 1,
      newApiChannelId: tier.newApiChannelId == null || tier.newApiChannelId === '' ? null : Number(tier.newApiChannelId),
      gatewayKeyId: tier.gatewayKeyId || null,
      providers: Array.isArray(tier.providers) ? tier.providers.slice() : [],
      modelIncludes: Array.isArray(tier.modelIncludes) ? tier.modelIncludes.slice() : [],
      modelExcludes: Array.isArray(tier.modelExcludes) ? tier.modelExcludes.slice() : [],
      pinnedModels: Array.isArray(tier.pinnedModels) ? tier.pinnedModels.slice() : [],
      externalChannels: exts,
      vipRatios,
      peakSchedule,
      badge: tier.badge || '',
      description: tier.description || '',
      sortOrder: Number(tier.sortOrder) || 0,
      enabled: tier.enabled !== false,
      priority: Number(tier.priority) || 0,
      weight: Number(tier.weight) || 0,
    };
  }

  function normalizeConfigShape(cfg) {
    const base = emptyConfig();
    if (!cfg || typeof cfg !== 'object') return base;
    return {
      ...base,
      ...cfg,
      tiers: Array.isArray(cfg.tiers) ? cfg.tiers.map(ensureTierDefaults) : [],
    };
  }

  function emptyConfig() {
    return {
      baseUrl: '',
      hasAdminToken: false,
      adminTokenMasked: '',
      adminUserId: '1',
      gatewayBaseUrl: '',
      suggestedGatewayBaseUrl: '',
      syncGroupOptions: true,
      autoDisableEmpty: true,
      tiers: [],
      lastSync: null,
    };
  }

  const state = {
    view: readSavedView(),
    loading: false,
    saving: false,
    testing: false,
    diffing: false,
    applying: false,
    reconcilingPeak: false,
    exportingCatalog: false,
    togglingChannelId: null,

    saved: emptyConfig(),
    draft: emptyConfig(),
    // 明文新令牌仅存在于本页编辑态，空表示沿用库中既有令牌
    pendingAdminToken: '',
    clearAdminToken: false,

    previews: [],
    providers: [],
    gatewayKeys: [],

    selectedTierId: '',
    selectedSyncTierIds: new Set(),
    forceSyncKey: false,

    // VIP 快捷添加行临时输入
    pendingVipGroup: '',
    pendingVipRatio: '',

    testResult: null,
    testError: '',
    diffReport: null,
    diffError: '',
    applyReport: null,
    applyError: '',
    saveError: '',
    peakReport: null,
    catalogExportModal: null,
  };

  let hostListenersBound = false;

  function normalizedForDirty(cfg) {
    return JSON.stringify({
      baseUrl: (cfg.baseUrl || '').trim(),
      adminUserId: (cfg.adminUserId || '').trim(),
      gatewayBaseUrl: (cfg.gatewayBaseUrl || '').trim(),
      syncGroupOptions: Boolean(cfg.syncGroupOptions),
      autoDisableEmpty: Boolean(cfg.autoDisableEmpty),
      tiers: (cfg.tiers || []).map(raw => {
        const tier = ensureTierDefaults(raw);
        const vipSorted = {};
        for (const k of Object.keys(tier.vipRatios).sort()) {
          vipSorted[k] = Number(tier.vipRatios[k]) || 0;
        }
        return {
          id: tier.id,
          brand: tier.brand,
          group: tier.group,
          label: tier.label,
          ratio: Number(tier.ratio) || 0,
          userSelectable: Boolean(tier.userSelectable),
          sourceMode: tier.sourceMode,
          channelName: tier.channelName,
          channelType: Number(tier.channelType) || 1,
          newApiChannelId: tier.newApiChannelId == null ? null : Number(tier.newApiChannelId),
          gatewayKeyId: tier.gatewayKeyId || null,
          providers: tier.providers.slice(),
          modelIncludes: tier.modelIncludes.slice(),
          modelExcludes: tier.modelExcludes.slice(),
          pinnedModels: tier.pinnedModels.slice(),
          externalChannels: tier.externalChannels.map(ext => ({
            id: ext.id,
            name: ext.name,
            channelType: Number(ext.channelType) || 1,
            newApiChannelId: ext.newApiChannelId == null ? null : Number(ext.newApiChannelId),
            baseUrl: ext.baseUrl,
            apiKey: ext.apiKey || '',
            clearApiKey: Boolean(ext.clearApiKey),
            models: (ext.models || []).slice(),
            enabled: Boolean(ext.enabled),
            priority: Number(ext.priority) || 0,
            weight: Number(ext.weight) || 0,
            paramOverride: ext.paramOverride || '',
          })),
          vipRatios: vipSorted,
          peakSchedule: tier.peakSchedule
            ? {
                enabled: Boolean(tier.peakSchedule.enabled),
                offPeakStart: tier.peakSchedule.offPeakStart || '00:30',
                offPeakEnd: tier.peakSchedule.offPeakEnd || '08:30',
                offPeakRatio: Number(tier.peakSchedule.offPeakRatio) || 0,
                utcOffsetHours: Number(tier.peakSchedule.utcOffsetHours) || 8,
              }
            : null,
          badge: tier.badge,
          description: tier.description,
          sortOrder: Number(tier.sortOrder) || 0,
          enabled: Boolean(tier.enabled),
          priority: Number(tier.priority) || 0,
          weight: Number(tier.weight) || 0,
        };
      }),
    });
  }

  function isDirty() {
    if (state.pendingAdminToken.trim() || state.clearAdminToken) return true;
    return normalizedForDirty(state.draft) !== normalizedForDirty(state.saved);
  }

  function ensureSelection() {
    const tiers = state.draft.tiers || [];
    if (!tiers.length) {
      state.selectedTierId = '';
      return;
    }
    if (!tiers.some(x => x.id === state.selectedTierId)) {
      state.selectedTierId = tiers[0].id;
    }
    const validIds = new Set(tiers.map(x => x.id));
    for (const id of [...state.selectedSyncTierIds]) {
      if (!validIds.has(id)) state.selectedSyncTierIds.delete(id);
    }
  }

  function currentTier() {
    return (state.draft.tiers || []).find(x => x.id === state.selectedTierId) || null;
  }

  function previewOf(tierId) {
    return (state.previews || []).find(p => p.tierId === tierId) || null;
  }

  function channelTypeLabel(typeVal) {
    const n = Number(typeVal) || 1;
    if (n === 14) return 'Anthropic';
    if (n === 24) return 'Gemini';
    if (n === 1) return 'OpenAI';
    return `Type ${n}`;
  }

  function sourceModeBadge(mode, extCount) {
    if (mode === 'external') {
      return { cls: 'is-warn', text: extCount > 0 ? t('外站×{n}', { n: extCount }) : t('外站') };
    }
    if (mode === 'hybrid') {
      return { cls: 'is-primary', text: t('混合({n})', { n: extCount }) };
    }
    return { cls: '', text: t('号池') };
  }

  function actionBadge(action) {
    switch (action) {
      case 'create_channel': return { cls: 'is-primary', text: t('新建渠道') };
      case 'update_channel': return { cls: 'is-warn', text: t('更新配置/模型') };
      case 'enable_channel': return { cls: 'is-ok', text: t('重新启用') };
      case 'disable_channel': return { cls: 'is-danger', text: t('停用渠道') };
      case 'unchanged': return { cls: 'is-ok', text: t('已同步一致') };
      default: return { cls: '', text: action || '—' };
    }
  }

  function keyActionText(action, masked) {
    if (action === 'create_key') return t('首次同步自动新建隔离 Key');
    if (action === 'update_scope') return t('同步时自动校准 Key 提供商白名单 ({m})', { m: masked || 'Key' });
    return masked ? t('隔离 Key 已对齐 ({m})', { m: masked }) : t('已对齐');
  }

  function allKnownRemoteChannels() {
    return state.diffReport?.remoteChannels || state.testResult?.channels || [];
  }

  // ─── 数据加载与操作 ───────────────────────────────────────────────────────

  function applyConfigPayload(data) {
    if (!data || !data.config) return;
    const prevDirty = isDirty();
    const norm = normalizeConfigShape(data.config);
    state.saved = clone(norm);
    if (!prevDirty || !state.draft.tiers) {
      state.draft = clone(norm);
      state.pendingAdminToken = '';
      state.clearAdminToken = false;
    }
    state.previews = Array.isArray(data.previews) ? data.previews : [];
    state.providers = Array.isArray(data.providers) ? data.providers : [];
    state.gatewayKeys = Array.isArray(data.gatewayKeys) ? data.gatewayKeys : [];
    ensureSelection();
  }

  async function loadAll({ forceDraftReset = false } = {}) {
    state.loading = true;
    render();
    try {
      const data = await apiCall('getNewApiConfig', 'GET', '/api/new-api/config');
      if (forceDraftReset) {
        state.saved = emptyConfig();
        state.draft = emptyConfig();
        state.pendingAdminToken = '';
        state.clearAdminToken = false;
      }
      applyConfigPayload(data);
      state.saveError = '';
    } catch (err) {
      state.saveError = String(err?.message || err);
    } finally {
      state.loading = false;
      render();
      window.wbApp?.renderTopbarStatus?.();
    }
  }

  function buildSubmitConfig(cfg) {
    const payload = clone(normalizeConfigShape(cfg));
    payload.adminToken = state.pendingAdminToken.trim();
    payload.clearAdminToken = Boolean(state.clearAdminToken);
    for (const tier of payload.tiers) {
      // 去掉仅前端展示用的只读字段
      tier.externalChannels = (tier.externalChannels || []).map(ext => ({
        id: ext.id,
        name: ext.name,
        channelType: Number(ext.channelType) || 1,
        newApiChannelId: ext.newApiChannelId == null ? null : Number(ext.newApiChannelId),
        baseUrl: (ext.baseUrl || '').trim(),
        apiKey: (ext.apiKey || '').trim(),
        clearApiKey: Boolean(ext.clearApiKey),
        models: Array.isArray(ext.models) ? ext.models : [],
        enabled: Boolean(ext.enabled),
        priority: Number(ext.priority) || 0,
        weight: Number(ext.weight) || 0,
        paramOverride: (ext.paramOverride || '').trim(),
      }));
    }
    return payload;
  }

  async function saveDraft({ silentToast = false } = {}) {
    state.saving = true;
    state.saveError = '';
    render();
    try {
      const payload = buildSubmitConfig(state.draft);
      const data = await apiCall('saveNewApiConfig', 'PUT', '/api/new-api/config', payload);
      const norm = normalizeConfigShape(data.config);
      state.saved = clone(norm);
      state.draft = clone(norm);
      state.pendingAdminToken = '';
      state.clearAdminToken = false;
      state.previews = Array.isArray(data.previews) ? data.previews : [];
      state.providers = Array.isArray(data.providers) ? data.providers : [];
      state.gatewayKeys = Array.isArray(data.gatewayKeys) ? data.gatewayKeys : [];
      ensureSelection();
      if (!silentToast) toast(t('发布分组配置已保存'), 'ok');
      return true;
    } catch (err) {
      state.saveError = String(err?.message || err);
      toast(state.saveError, 'error');
      return false;
    } finally {
      state.saving = false;
      render();
      window.wbApp?.renderTopbarStatus?.();
    }
  }

  async function runTestConnection() {
    state.testing = true;
    state.testError = '';
    render();
    try {
      const payload = {
        baseUrl: (state.draft.baseUrl || '').trim(),
        adminToken: state.pendingAdminToken.trim(),
        adminUserId: (state.draft.adminUserId || '').trim(),
      };
      const res = await apiCall('testNewApiConnection', 'POST', '/api/new-api/test', payload);
      state.testResult = res;
      toast(
        t('已连接 New API {v}（发现 {n} 条现网渠道）', {
          v: res?.status?.version || '',
          n: res?.status?.channelCount || 0,
        }),
        'ok',
      );
    } catch (err) {
      state.testError = String(err?.message || err);
      toast(state.testError, 'error');
    } finally {
      state.testing = false;
      render();
    }
  }

  async function runDiff() {
    state.diffing = true;
    state.diffError = '';
    render();
    try {
      const payload = buildSubmitConfig(state.draft);
      const report = await apiCall('diffNewApiSync', 'POST', '/api/new-api/diff', payload);
      state.diffReport = report;
      if (state.selectedSyncTierIds.size === 0 && Array.isArray(report?.tiers)) {
        for (const item of report.tiers) {
          if (item.action !== 'unchanged') state.selectedSyncTierIds.add(item.tierId);
        }
      }
    } catch (err) {
      state.diffError = String(err?.message || err);
      toast(state.diffError, 'error');
    } finally {
      state.diffing = false;
      render();
    }
  }

  async function runApply({ onlyTierIds = null } = {}) {
    if (isDirty()) {
      const ok = await saveDraft({ silentToast: true });
      if (!ok) return;
    }
    state.applying = true;
    state.applyError = '';
    render();
    try {
      const payload = {
        syncGroupOptions: Boolean(state.draft.syncGroupOptions),
        forceSyncKey: Boolean(state.forceSyncKey),
      };
      if (Array.isArray(onlyTierIds) && onlyTierIds.length > 0) {
        payload.tierIds = onlyTierIds;
      }
      const res = await apiCall('applyNewApiSync', 'POST', '/api/new-api/apply', payload);
      state.applyReport = res.apply || null;
      if (res.config) {
        const norm = normalizeConfigShape(res.config);
        state.saved = clone(norm);
        state.draft = clone(norm);
        state.pendingAdminToken = '';
        state.clearAdminToken = false;
      }
      if (Array.isArray(res.previews)) state.previews = res.previews;
      if (Array.isArray(res.providers)) state.providers = res.providers;
      if (Array.isArray(res.gatewayKeys)) state.gatewayKeys = res.gatewayKeys;
      ensureSelection();
      const s = state.applyReport?.summary;
      if (s) {
        toast(
          t('同步完成：新建 {c} · 更新 {u} · 停用 {d} · 失败 {f}', {
            c: s.created, u: s.updated, d: s.disabled, f: s.failed,
          }),
          s.failed > 0 ? 'warn' : 'ok',
        );
      }
      await runDiff();
    } catch (err) {
      state.applyError = String(err?.message || err);
      toast(state.applyError, 'error');
    } finally {
      state.applying = false;
      render();
      window.wbApp?.renderTopbarStatus?.();
    }
  }

  async function runReconcilePeak() {
    if (isDirty()) {
      const ok = await saveDraft({ silentToast: true });
      if (!ok) return;
    }
    state.reconcilingPeak = true;
    render();
    try {
      const report = await apiCall('reconcileNewApiPeak', 'POST', '/api/new-api/peak/reconcile');
      state.peakReport = report;
      toast(report?.message || t('峰谷倍率巡检已完成'), report?.updated ? 'ok' : 'info');
      if (state.view === 'sync') {
        await runDiff();
      } else {
        await loadAll();
      }
    } catch (err) {
      toast(String(err?.message || err), 'error');
    } finally {
      state.reconcilingPeak = false;
      render();
    }
  }

  async function runExportCatalog() {
    if (isDirty()) {
      const ok = await saveDraft({ silentToast: true });
      if (!ok) return;
    }
    state.exportingCatalog = true;
    render();
    try {
      const res = await apiCall('exportNewApiCatalog', 'GET', '/api/new-api/catalog-export');
      const catalog = (res && res.catalog && typeof res.catalog === 'object') ? res.catalog : res;
      const jsonText = JSON.stringify(catalog, null, 2);
      const groupCount = catalog && catalog.groups ? Object.keys(catalog.groups).length : 0;
      state.catalogExportModal = {
        jsonText,
        groupCount,
        generatedAtMs: catalog?.generatedAtMs || res?.generatedAtMs || Date.now(),
      };
    } catch (err) {
      toast(String(err?.message || err), 'error');
    } finally {
      state.exportingCatalog = false;
      render();
    }
  }

  async function toggleRemoteChannel(channelId, enabled) {
    state.togglingChannelId = channelId;
    render();
    try {
      await apiCall('toggleNewApiRemoteChannel', 'POST', '/api/new-api/channels/toggle', {
        channelId,
        enabled,
      });
      toast(
        enabled
          ? t('已恢复启用 New API 渠道 #{id}', { id: channelId })
          : t('已停用 New API 渠道 #{id}（未删除，可随时恢复）', { id: channelId }),
        'ok',
      );
      await runDiff();
    } catch (err) {
      toast(String(err?.message || err), 'error');
    } finally {
      state.togglingChannelId = null;
      render();
    }
  }

  // ─── 档位模板与编辑操作 ───────────────────────────────────────────────────

  function uniqueTierId(base) {
    const existing = new Set((state.draft.tiers || []).map(x => String(x.id).toLowerCase()));
    let id = base;
    let n = 2;
    while (existing.has(id.toLowerCase())) {
      id = `${base}-${n}`;
      n += 1;
    }
    return id;
  }

  function uniqueGroupKey(base) {
    const existing = new Set((state.draft.tiers || []).map(x => String(x.group).toLowerCase()));
    let key = base;
    let n = 2;
    while (existing.has(key.toLowerCase())) {
      key = `${base}-${n}`;
      n += 1;
    }
    return key;
  }

  function uniqueExternalId(tier, base = 'ext') {
    const existing = new Set((tier.externalChannels || []).map(x => String(x.id).toLowerCase()));
    let n = 1;
    let id = `${base}-${n}`;
    while (existing.has(id.toLowerCase())) {
      n += 1;
      id = `${base}-${n}`;
    }
    return id;
  }

  function guessProvidersForPreset(kind) {
    const provs = state.providers || [];
    if (kind === 'cn-005' || kind === 'cn-coding') {
      return provs
        .filter(p => !p.custom && !/claude|chatgpt|codex/i.test(p.id))
        .map(p => p.id);
    }
    if (kind === 'claude-official' || kind === 'claude-budget') {
      return provs
        .filter(p => /claude|anthropic/i.test(`${p.id} ${p.label} ${p.protocol}`))
        .map(p => p.id);
    }
    if (kind === 'openai-official') {
      return provs
        .filter(p => /gpt|openai|codex|chatgpt/i.test(`${p.id} ${p.label}`))
        .map(p => p.id);
    }
    return [];
  }

  function addPresetTier(kind) {
    const presets = {
      'cn-005': {
        brand: '国产模型',
        group: '国模005',
        label: '国模 · 特惠聚合池',
        ratio: 0.05,
        sourceMode: 'agent2api',
        channelType: 1,
        vipRatios: { vip004: 0.04 },
        badge: '高性价比',
        description: 'DeepSeek / GLM / Kimi / MiniMax 统一特惠号池，VIP 自动享 0.04x',
      },
      'cn-selfhost': {
        brand: '国产模型',
        group: '国模自部署',
        label: '国模 · 满血自部署',
        ratio: 0.25,
        sourceMode: 'external',
        channelType: 1,
        vipRatios: { vip004: 0.2 },
        badge: '满血自部署',
        description: '独立高并发自部署推理集群，无公共队列抖动',
      },
      'cn-official-peak': {
        brand: '国产模型',
        group: '国模官转-ds',
        label: 'DeepSeek · 官转（支持谷时半价）',
        ratio: 0.35,
        sourceMode: 'external',
        channelType: 1,
        peakSchedule: {
          enabled: true,
          offPeakStart: '00:30',
          offPeakEnd: '08:30',
          offPeakRatio: 0.175,
          utcOffsetHours: 8,
        },
        badge: '谷时半价',
        description: 'DeepSeek 官方直连转接；00:30-08:30 自动切 0.175x 谷时价',
      },
      'gpt-budget': {
        brand: 'OpenAI',
        group: 'GPT0075',
        label: 'OpenAI · 不降智特惠',
        ratio: 0.075,
        sourceMode: 'external',
        channelType: 1,
        vipRatios: { vip004: 0.065 },
        badge: '不降智特惠',
        description: '多上游联合供电的不降智特惠池，支持 Responses & Codex',
      },
      'gpt-fast': {
        brand: 'OpenAI',
        group: 'GPT-Fast',
        label: 'OpenAI · 强制极速 Fast',
        ratio: 0.3,
        sourceMode: 'external',
        channelType: 1,
        externalChannels: [{
          id: 'ext-fast-1',
          name: 'OpenAI Fast 上游 #1',
          channelType: 1,
          newApiChannelId: null,
          baseUrl: '',
          apiKey: '',
          hasApiKey: false,
          apiKeyMasked: '',
          clearApiKey: false,
          models: ['gpt-5.4', 'gpt-5.3-codex'],
          enabled: true,
          priority: 10,
          weight: 10,
          paramOverride: PARAM_OVERRIDE_PRESETS.gpt_fast,
        }],
        badge: '强制Fast',
        description: '自动注入 service_tier=priority 强制走 Fast 加速通道',
      },
      'claude-official': {
        brand: 'Claude',
        group: 'Claude官转',
        label: 'Claude · 官转高稳',
        ratio: 0.35,
        sourceMode: 'external',
        channelType: 14,
        vipRatios: { vip004: 0.3 },
        badge: 'Anthropic原生',
        description: '支持 Claude Code /v1/messages 原生协议与 Prompt Caching',
      },
      blank: {
        brand: '其他',
        group: 'tier-custom',
        label: '自定义分组',
        ratio: 1.0,
        sourceMode: 'agent2api',
        channelType: 1,
      },
    };
    const spec = presets[kind] || presets.blank;
    const group = uniqueGroupKey(spec.group);
    const id = uniqueTierId(
      spec.group.replace(/[^a-zA-Z0-9._-]+/g, '-').replace(/^-+|-+$/g, '') || `tier-${(state.draft.tiers || []).length + 1}`,
    );
    const tier = ensureTierDefaults({
      id,
      brand: spec.brand,
      group,
      label: spec.label,
      ratio: spec.ratio,
      userSelectable: true,
      sourceMode: spec.sourceMode || 'agent2api',
      channelName: `[A2A] ${spec.label}`,
      channelType: spec.channelType || 1,
      newApiChannelId: null,
      gatewayKeyId: null,
      providers: spec.sourceMode === 'external' ? [] : guessProvidersForPreset(kind),
      modelIncludes: [],
      modelExcludes: [],
      pinnedModels: [],
      externalChannels: spec.externalChannels ? clone(spec.externalChannels) : [],
      vipRatios: spec.vipRatios ? clone(spec.vipRatios) : {},
      peakSchedule: spec.peakSchedule ? clone(spec.peakSchedule) : null,
      badge: spec.badge || '',
      description: spec.description || '',
      sortOrder: ((state.draft.tiers || []).length + 1) * 10,
      enabled: true,
      priority: 0,
      weight: 0,
    });
    state.draft.tiers = [...(state.draft.tiers || []), tier];
    state.selectedTierId = tier.id;
    state.view = 'catalog';
    persistView('catalog');
    render();
  }

  function adoptRemoteChannelAsTier(channelId) {
    const remotes = allKnownRemoteChannels();
    const ch = remotes.find(c => Number(c.id) === Number(channelId));
    if (!ch) return;
    const baseGroup = (ch.group || 'default').split(',')[0].trim() || `ch-${ch.id}`;
    const group = uniqueGroupKey(baseGroup);
    const id = uniqueTierId(`adopt-${ch.id}`);
    const brand = /claude|anthropic|kiro|cursor/i.test(`${ch.name} ${group}`) || ch.type === 14
      ? 'Claude'
      : /gpt|openai|codex/i.test(`${ch.name} ${group}`)
        ? 'OpenAI'
        : /gemini/i.test(`${ch.name} ${group}`) || ch.type === 24
          ? 'Gemini'
          : '国产模型';

    const isLegacyA2a = ch.classification === 'legacy_a2a';
    const tier = ensureTierDefaults({
      id,
      brand,
      group,
      label: `${brand} · ${ch.name || group}`,
      ratio: 1.0,
      userSelectable: true,
      sourceMode: isLegacyA2a ? 'agent2api' : 'external',
      channelName: ch.name || `[A2A] ${group}`,
      channelType: Number(ch.type) || 1,
      newApiChannelId: isLegacyA2a ? Number(ch.id) : null,
      gatewayKeyId: null,
      providers: [],
      externalChannels: isLegacyA2a
        ? []
        : [{
            id: `ext-${ch.id}`,
            name: ch.name || `现网渠道 #${ch.id}`,
            channelType: Number(ch.type) || 1,
            newApiChannelId: Number(ch.id),
            baseUrl: ch.baseUrl || '',
            apiKey: '',
            hasApiKey: false,
            apiKeyMasked: '',
            clearApiKey: false,
            models: [],
            enabled: Number(ch.status) === 1,
            priority: Number(ch.priority) || 0,
            weight: Number(ch.weight) || 0,
            paramOverride: ch.paramOverride || '',
          }],
      enabled: Number(ch.status) === 1,
      priority: Number(ch.priority) || 0,
      weight: Number(ch.weight) || 0,
    });
    state.draft.tiers = [...(state.draft.tiers || []), tier];
    state.selectedTierId = tier.id;
    state.view = 'catalog';
    persistView('catalog');
    toast(
      isLegacyA2a
        ? t('已认领旧版 A2A 渠道 #{id}，请勾选对应的供应商后保存', { id: ch.id })
        : t('已以外站上游模式纳管 New API 渠道 #{id}（免导 Key），可继续挂载更多上游并设置倍率/VIP', { id: ch.id }),
      'info',
    );
    render();
  }

  function duplicateCurrentTier() {
    const cur = currentTier();
    if (!cur) return;
    const copy = clone(cur);
    copy.group = uniqueGroupKey(`${cur.group}-copy`);
    copy.id = uniqueTierId(`${cur.id}-copy`);
    copy.label = `${cur.label} (副本)`;
    copy.channelName = `[A2A] ${copy.label}`;
    copy.newApiChannelId = null;
    copy.gatewayKeyId = null;
    copy.externalChannels = (copy.externalChannels || []).map((ext, i) => ({
      ...ext,
      id: `ext-${i + 1}`,
      newApiChannelId: null,
      apiKey: '',
      hasApiKey: false,
      apiKeyMasked: '',
      clearApiKey: false,
    }));
    state.draft.tiers = [...(state.draft.tiers || []), copy];
    state.selectedTierId = copy.id;
    render();
  }

  function deleteCurrentTier() {
    const cur = currentTier();
    if (!cur) return;
    state.draft.tiers = (state.draft.tiers || []).filter(x => x.id !== cur.id);
    ensureSelection();
    render();
  }

  function updateTier(mutator, { rerender = true } = {}) {
    const tier = currentTier();
    if (!tier) return;
    mutator(tier);
    if (rerender) render();
    else syncTopSaveButtons();
  }

  function updateExternalChannel(extId, mutator, { rerender = true } = {}) {
    updateTier(tier => {
      const ext = (tier.externalChannels || []).find(x => x.id === extId);
      if (ext) mutator(ext, tier);
    }, { rerender });
  }

  function addExternalChannelNew() {
    updateTier(tier => {
      const id = uniqueExternalId(tier, 'ext');
      const idx = (tier.externalChannels || []).length + 1;
      tier.externalChannels = [
        ...(tier.externalChannels || []),
        {
          id,
          name: `${tier.label || tier.group} · 上游 #${idx}`,
          channelType: Number(tier.channelType) || 1,
          newApiChannelId: null,
          baseUrl: '',
          apiKey: '',
          hasApiKey: false,
          apiKeyMasked: '',
          clearApiKey: false,
          models: [],
          enabled: true,
          priority: 0,
          weight: 10,
          paramOverride: '',
        },
      ];
    });
  }

  function adoptRemoteIntoCurrentTier(channelId) {
    const chId = Number(channelId);
    if (!Number.isFinite(chId) || chId <= 0) return;
    const remotes = allKnownRemoteChannels();
    const ch = remotes.find(c => Number(c.id) === chId);
    updateTier(tier => {
      const existing = (tier.externalChannels || []).find(e => Number(e.newApiChannelId) === chId);
      if (existing) {
        toast(t('渠道 #{id} 已在当前分组的外站上游列表中', { id: chId }), 'warn');
        return;
      }
      const id = uniqueExternalId(tier, `ext-${chId}`);
      tier.externalChannels = [
        ...(tier.externalChannels || []),
        {
          id,
          name: ch?.name || `现网渠道 #${chId}`,
          channelType: Number(ch?.type) || Number(tier.channelType) || 1,
          newApiChannelId: chId,
          baseUrl: ch?.baseUrl || '',
          apiKey: '',
          hasApiKey: false,
          apiKeyMasked: '',
          clearApiKey: false,
          models: [],
          enabled: ch ? Number(ch.status) === 1 : true,
          priority: Number(ch?.priority) || 0,
          weight: Number(ch?.weight) || 0,
          paramOverride: ch?.paramOverride || '',
        },
      ];
    });
  }

  function removeExternalChannel(extId) {
    updateTier(tier => {
      tier.externalChannels = (tier.externalChannels || []).filter(e => e.id !== extId);
    });
  }

  function addVipRatio(groupName, ratioVal) {
    const g = String(groupName || '').trim();
    const r = Number(ratioVal);
    if (!g) {
      toast(t('请填写 VIP 用户组名（如 vip004）'), 'warn');
      return;
    }
    if (/[,\s]/.test(g)) {
      toast(t('VIP 用户组名不能包含空格或逗号'), 'warn');
      return;
    }
    if (!Number.isFinite(r) || r < 0 || r > 1000) {
      toast(t('VIP 倍率必须在 0 ~ 1000 之间'), 'warn');
      return;
    }
    updateTier(tier => {
      tier.vipRatios = { ...(tier.vipRatios || {}), [g]: Math.round(r * 10000) / 10000 };
    });
    state.pendingVipGroup = '';
    state.pendingVipRatio = '';
    render();
  }

  function removeVipRatio(groupName) {
    updateTier(tier => {
      const next = { ...(tier.vipRatios || {}) };
      delete next[groupName];
      tier.vipRatios = next;
    });
  }

  function syncTopSaveButtons() {
    const host = document.getElementById(HOST_ID);
    if (!host) return;
    const dirty = isDirty();
    const saveBtn = host.querySelector('[data-action="save-draft"]');
    const discardBtn = host.querySelector('[data-action="discard-draft"]');
    if (saveBtn) saveBtn.disabled = state.saving || !dirty;
    if (discardBtn) discardBtn.style.display = dirty ? '' : 'none';
  }

  // ─── 渲染：视图一「品牌与分组」（Sub2API 风格二级组织）──────────────────────

  function renderBrandRail() {
    const tiers = state.draft.tiers || [];
    if (!tiers.length) {
      return `<div class="nap-empty">
        <div>${esc(t('还没有对外发布分组'))}</div>
        <div style="margin-top:6px">${esc(t('点上方快捷模板（如 国模005 / 官转DS峰谷 / GPT特惠 / Claude官转）1 秒起盘'))}</div>
      </div>`;
    }

    const byBrand = new Map();
    for (const tier of tiers) {
      const b = (tier.brand || '其他').trim() || '其他';
      if (!byBrand.has(b)) byBrand.set(b, []);
      byBrand.get(b).push(tier);
    }

    let html = '';
    for (const [brand, list] of byBrand.entries()) {
      const enabledCount = list.filter(x => x.enabled).length;
      const cards = list.map(tier => {
        const selected = tier.id === state.selectedTierId;
        const pv = previewOf(tier.id);
        const extCount = (tier.externalChannels || []).length;
        const srcBadge = sourceModeBadge(tier.sourceMode, extCount);
        const vipCount = Object.keys(tier.vipRatios || {}).length;
        const peakEnabled = Boolean(tier.peakSchedule && tier.peakSchedule.enabled);
        const isOffPeakNow = pv?.peakState?.activePhase === 'off_peak';
        const ratioText = isOffPeakNow
          ? `🌙 ${formatRatio(pv.peakState.effectiveRatio)}x`
          : `${formatRatio(tier.ratio)}x`;
        const modelCnt = pv ? pv.modelCount : null;

        return `<div class="nap-tier-item ${selected ? 'is-selected' : ''} ${tier.enabled ? '' : 'is-disabled'}" data-action="select-tier" data-tier-id="${esc(tier.id)}">
          <div class="nap-tier-item-top">
            <span class="nap-tier-title">${esc(tier.label || tier.group)}</span>
            <label class="nap-switch" onclick="event.stopPropagation()" title="${esc(t('快速上下架该分组'))}">
              <input type="checkbox" data-action="toggle-tier-rail" data-tier-id="${esc(tier.id)}" ${tier.enabled ? 'checked' : ''}>
            </label>
          </div>
          <div class="nap-tier-sub">
            <span class="nap-mono">${esc(tier.group)}</span>
            <div class="nap-row" style="gap:4px">
              <span class="nap-pill ${isOffPeakNow ? 'is-warn' : ''}">${esc(ratioText)}</span>
              <span class="nap-pill ${srcBadge.cls}">${esc(srcBadge.text)}</span>
              ${vipCount > 0 ? `<span class="nap-pill is-primary">VIP×${vipCount}</span>` : ''}
              ${peakEnabled && !isOffPeakNow ? `<span class="nap-pill is-warn">${esc(t('峰谷'))}</span>` : ''}
              ${modelCnt != null && tier.sourceMode !== 'external'
                ? `<span class="nap-pill ${modelCnt === 0 ? 'is-warn' : 'is-ok'}">${esc(t('{n}模', { n: modelCnt }))}</span>`
                : ''}
            </div>
          </div>
        </div>`;
      }).join('');

      html += `<div class="nap-brand-group">
        <div class="nap-brand-head">
          <span>${esc(brand)}</span>
          <span class="nap-pill">${enabledCount}/${list.length}</span>
        </div>
        <div class="nap-tier-list">${cards}</div>
      </div>`;
    }
    return html;
  }

  function renderExternalChannelsCard(tier) {
    const exts = tier.externalChannels || [];
    const remotes = allKnownRemoteChannels();
    const boundIds = new Set(exts.map(e => Number(e.newApiChannelId)).filter(n => Number.isFinite(n) && n > 0));
    const adoptOptions = remotes
      .filter(r => !boundIds.has(Number(r.id)))
      .map(r => `<option value="${r.id}">#${r.id} ${esc(r.name)} [${esc(r.group)}] (${channelTypeLabel(r.type)})</option>`)
      .join('');

    const cardsHtml = exts.length
      ? exts.map((ext, idx) => {
          const adopted = ext.newApiChannelId != null && Number(ext.newApiChannelId) > 0;
          const isFast = (ext.paramOverride || '').includes('service_tier');
          const isSpeedFast = (ext.paramOverride || '').includes('"speed"');
          return `<div class="nap-ext-card ${ext.enabled ? '' : 'is-disabled'}" data-ext-id="${esc(ext.id)}">
            <div class="nap-ext-head">
              <div class="nap-row" style="gap:6px">
                <span class="nap-pill is-mono">#${idx + 1}</span>
                ${adopted
                  ? `<span class="nap-pill is-ok">${esc(t('纳管现网渠道 #{id}（免导 Key）', { id: ext.newApiChannelId }))}</span>`
                  : `<span class="nap-pill is-primary">${esc(t('同步时新建外站渠道'))}</span>`}
                ${isFast ? `<span class="nap-pill is-warn">⚡ Fast (priority)</span>` : ''}
                ${isSpeedFast ? `<span class="nap-pill is-warn">⚡ Speed Fast</span>` : ''}
              </div>
              <div class="nap-row" style="gap:8px">
                <label class="nap-switch">
                  <input type="checkbox" data-ext-field="enabled" data-ext-id="${esc(ext.id)}" ${ext.enabled ? 'checked' : ''}>
                  <span>${esc(ext.enabled ? t('启用') : t('停用'))}</span>
                </label>
                <button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="remove-ext-channel" data-ext-id="${esc(ext.id)}">${esc(t('移除'))}</button>
              </div>
            </div>

            <div class="nap-ext-body nap-stack">
              <div class="nap-form-grid-3">
                <div class="nap-field">
                  <label>${esc(t('上游渠道名称'))}</label>
                  <input type="text" class="nap-input" data-ext-field="name" data-ext-id="${esc(ext.id)}" placeholder="如 官转-DeepSeek-上游1" value="${esc(ext.name)}">
                </div>
                <div class="nap-field">
                  <label>${esc(t('渠道协议类型'))}</label>
                  <select class="nap-select" data-ext-field="channelType" data-ext-id="${esc(ext.id)}">
                    ${CHANNEL_TYPES.map(opt => `<option value="${opt.value}" ${Number(ext.channelType) === opt.value ? 'selected' : ''}>${esc(opt.label)}</option>`).join('')}
                  </select>
                </div>
                <div class="nap-field">
                  <label>${esc(t('New API 渠道 ID（留空=自动新建）'))}</label>
                  <input type="number" class="nap-input nap-mono" data-ext-field="newApiChannelId" data-ext-id="${esc(ext.id)}" placeholder="已有渠道填 ID，留空新建" value="${ext.newApiChannelId == null ? '' : esc(ext.newApiChannelId)}">
                </div>
              </div>

              <div class="nap-form-grid-2">
                <div class="nap-field">
                  <label>${esc(t('外站 Base URL'))}${adopted ? esc(t('（纳管已有渠道可留空沿用现网）')) : ''}</label>
                  <input type="url" class="nap-input nap-mono" data-ext-field="baseUrl" data-ext-id="${esc(ext.id)}" placeholder="https://upstream.example.com" value="${esc(ext.baseUrl)}">
                </div>
                <div class="nap-field">
                  <label>${esc(t('外站 API Key（AES-256-GCM 加密存储）'))}</label>
                  <div class="nap-row" style="flex-wrap:nowrap">
                    <input type="password" class="nap-input nap-mono" autocomplete="new-password" data-ext-field="apiKey" data-ext-id="${esc(ext.id)}" placeholder="${esc(ext.hasApiKey && !ext.clearApiKey ? t('已加密保存 ({m})，留空不变', { m: ext.apiKeyMasked }) : adopted ? t('纳管已有渠道无需重填 Key') : t('sk-...'))}" value="${esc(ext.apiKey)}">
                    ${ext.hasApiKey && !ext.clearApiKey
                      ? `<button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="clear-ext-key" data-ext-id="${esc(ext.id)}">${esc(t('清除'))}</button>`
                      : ''}
                  </div>
                </div>
              </div>

              <div class="nap-form-grid-3">
                <div class="nap-field" style="grid-column: span 1">
                  <label>${esc(t('模型清单（逗号分隔，纳管渠道留空则保留现网模型）'))}</label>
                  <input type="text" class="nap-input nap-mono" data-ext-field="models" data-ext-id="${esc(ext.id)}" placeholder="如 gpt-5.4, claude-opus-4-6" value="${esc((ext.models || []).join(', '))}">
                </div>
                <div class="nap-field">
                  <label>${esc(t('路由优先级 priority（越大越优先）'))}</label>
                  <input type="number" class="nap-input nap-mono" data-ext-field="priority" data-ext-id="${esc(ext.id)}" value="${Number(ext.priority) || 0}">
                </div>
                <div class="nap-field">
                  <label>${esc(t('加权轮询 weight（同优先级按权重分配）'))}</label>
                  <input type="number" min="0" class="nap-input nap-mono" data-ext-field="weight" data-ext-id="${esc(ext.id)}" value="${Number(ext.weight) || 0}">
                </div>
              </div>

              <div class="nap-field">
                <div class="nap-row" style="justify-content:space-between">
                  <label>${esc(t('New API 参数覆盖（param_override JSON，用于 GPT Fast 等特化分组）'))}</label>
                  <div class="nap-ratio-presets" style="margin-top:0">
                    <button type="button" class="nap-ratio-chip ${isFast ? 'is-active' : ''}" data-action="set-ext-param-preset" data-ext-id="${esc(ext.id)}" data-preset="gpt_fast">${esc(t('⚡ GPT 强制 Fast (priority)'))}</button>
                    <button type="button" class="nap-ratio-chip ${isSpeedFast ? 'is-active' : ''}" data-action="set-ext-param-preset" data-ext-id="${esc(ext.id)}" data-preset="speed_fast">${esc(t('⚡ Speed Fast'))}</button>
                    <button type="button" class="nap-ratio-chip" data-action="set-ext-param-preset" data-ext-id="${esc(ext.id)}" data-preset="clear">${esc(t('清空'))}</button>
                  </div>
                </div>
                <input type="text" class="nap-input nap-mono" data-ext-field="paramOverride" data-ext-id="${esc(ext.id)}" placeholder='留空不覆盖；示例 {"operations":[{"path":"service_tier","mode":"set","value":"priority"}]}' value="${esc(ext.paramOverride)}">
              </div>
            </div>
          </div>`;
        }).join('')
      : `<div class="nap-empty" style="padding:18px 12px">
          ${esc(t('当前分组尚未挂载外站上游。你可以从上方下拉一键纳管已有 New API 渠道（免导 Key），或点「+ 新增外站渠道」新建多条上游实现同组智能路由。'))}
        </div>`;

    return `<div class="nap-card">
      <div class="nap-card-head">
        <div>
          <h3>${esc(t('外站多上游绑定（{n} 条）', { n: exts.length }))}</h3>
          <div class="nap-hint">${esc(t('所有上游同步后自动归入「{g}」分组，由 New API 原生 smart_router + priority/weight + 重试机制联合供电', { g: tier.group || '—' }))}</div>
        </div>
        <div class="nap-row">
          ${remotes.length
            ? `<select class="nap-select nap-select-compact" data-action="adopt-into-tier">
                <option value="">${esc(t('+ 纳管已有 New API 渠道…'))}</option>
                ${adoptOptions}
              </select>`
            : ''}
          <button type="button" class="nap-btn nap-btn-primary nap-btn-xs" data-action="add-ext-channel">${esc(t('+ 新增外站渠道'))}</button>
        </div>
      </div>
      <div class="nap-card-body nap-stack">${cardsHtml}</div>
    </div>`;
  }

  function renderVipAndPeakCard(tier, pv) {
    const vips = Object.entries(tier.vipRatios || {}).sort(([a], [b]) => a.localeCompare(b));
    const ps = tier.peakSchedule || defaultPeakSchedule(tier.ratio);
    const peakEnabled = Boolean(ps.enabled);
    const peakState = pv?.peakState || null;

    let peakLiveBadge = `<span class="nap-pill">${esc(t('未启用'))}</span>`;
    if (peakEnabled) {
      if (peakState && peakState.enabled) {
        const nextStr = peakState.nextSwitchInMinutes != null
          ? ` · ${t('距切换 {d}', { d: formatDurationMinutes(peakState.nextSwitchInMinutes) })}`
          : '';
        peakLiveBadge = peakState.activePhase === 'off_peak'
          ? `<span class="nap-pill is-warn">🌙 ${esc(t('当前谷时 {r}x{n}', { r: formatRatio(peakState.effectiveRatio), n: nextStr }))}</span>`
          : `<span class="nap-pill is-primary">☀️ ${esc(t('当前峰时 {r}x{n}', { r: formatRatio(peakState.effectiveRatio), n: nextStr }))}</span>`;
      } else {
        peakLiveBadge = `<span class="nap-pill is-warn">${esc(t('保存后自动生效 · 谷时 {s}–{e} ({r}x)', {
          s: ps.offPeakStart, e: ps.offPeakEnd, r: formatRatio(ps.offPeakRatio),
        }))}</span>`;
      }
    }

    const vipRowsHtml = vips.length
      ? vips.map(([ug, val]) => {
          const baseRatio = Number(tier.ratio) || 0;
          const vipNum = Number(val) || 0;
          const pctStr = baseRatio > 0 ? `${Math.round((vipNum / baseRatio) * 100)}%` : '';
          const offPeakVip = peakEnabled && baseRatio > 0
            ? Math.round(vipNum * (Number(ps.offPeakRatio) / baseRatio) * 10000) / 10000
            : null;
          const hintText = offPeakVip != null
            ? t('x（占散户 {p} · 谷时自动同折 {o}x）', { p: pctStr, o: formatRatio(offPeakVip) })
            : t('x（散户原价 {r}x{p}）', { r: formatRatio(tier.ratio), p: pctStr ? ` · 约 ${pctStr}` : '' });
          return `<div class="nap-vip-row">
          <span class="nap-pill is-mono is-primary">${esc(ug)}</span>
          <span class="nap-hint">→</span>
          <input type="number" step="0.005" min="0" max="1000" class="nap-input nap-mono nap-vip-input" data-vip-group="${esc(ug)}" value="${Number(val)}">
          <span class="nap-hint">${esc(hintText)}</span>
          <button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="remove-vip-ratio" data-vip-group="${esc(ug)}">${esc(t('删除'))}</button>
        </div>`;
        }).join('')
      : `<div class="nap-hint">${esc(t('尚未设置 VIP 专属倍率。点击下方快捷芯片（如 + vip004）即可为大客户配置同分组折扣价。'))}</div>`;

    const suggestedVipRatio = Math.max(0.001, Math.round((Number(tier.ratio) || 0.05) * 0.8 * 10000) / 10000);

    return `<div class="nap-form-grid-2">
      <div class="nap-card">
        <div class="nap-card-head">
          <h3>${esc(t('VIP 专属倍率（GroupGroupRatio）'))}</h3>
          <span class="nap-pill ${vips.length ? 'is-primary' : ''}">${esc(t('{n} 档 VIP', { n: vips.length }))}</span>
        </div>
        <div class="nap-card-body nap-stack">
          <div class="nap-hint">${esc(t('同分组不同人不同价：散户按分组默认倍率（{r}x）计费；下方指定的用户身份组调用本分组时，New API 自动按 GroupGroupRatio 覆盖计费，无需复制分组或渠道。', { r: formatRatio(tier.ratio) }))}</div>
          <div class="nap-stack" style="gap:8px">${vipRowsHtml}</div>
          <div class="nap-vip-add">
            <input type="text" class="nap-input nap-mono" data-field="pending-vip-group" placeholder="用户组名，如 vip004" value="${esc(state.pendingVipGroup)}">
            <input type="number" step="0.005" min="0" max="1000" class="nap-input nap-mono" data-field="pending-vip-ratio" placeholder="${esc(String(suggestedVipRatio))}" value="${esc(state.pendingVipRatio)}">
            <button type="button" class="nap-btn nap-btn-xs" data-action="add-vip-ratio">${esc(t('+ 添加'))}</button>
          </div>
          <div class="nap-ratio-presets">
            <button type="button" class="nap-ratio-chip" data-action="quick-add-vip" data-vip-group="vip004" data-vip-ratio="${suggestedVipRatio}">+ vip004 (${suggestedVipRatio}x)</button>
            <button type="button" class="nap-ratio-chip" data-action="quick-add-vip" data-vip-group="svip" data-vip-ratio="${Math.max(0.001, Math.round((Number(tier.ratio) || 0.05) * 0.7 * 10000) / 10000)}">+ svip</button>
          </div>
        </div>
      </div>

      <div class="nap-card">
        <div class="nap-card-head">
          <h3>${esc(t('分组级峰谷定时倍率'))}</h3>
          ${peakLiveBadge}
        </div>
        <div class="nap-card-body nap-stack">
          <div class="nap-row" style="justify-content:space-between">
            <label class="nap-switch">
              <input type="checkbox" data-field="peak-enabled" ${peakEnabled ? 'checked' : ''}>
              <span>${esc(t('开启定时切谷时倍率（后台每 60s 零开销检查，仅跨时段写入 New API）'))}</span>
            </label>
          </div>
          ${peakEnabled ? `
            <div class="nap-form-grid-2">
              <div class="nap-field">
                <label>${esc(t('谷时开始（HH:MM）'))}</label>
                <input type="text" class="nap-input nap-mono" data-field="peak-start" placeholder="00:30" value="${esc(ps.offPeakStart)}">
              </div>
              <div class="nap-field">
                <label>${esc(t('谷时结束（HH:MM）'))}</label>
                <input type="text" class="nap-input nap-mono" data-field="peak-end" placeholder="08:30" value="${esc(ps.offPeakEnd)}">
              </div>
            </div>
            <div class="nap-form-grid-2">
              <div class="nap-field">
                <label>${esc(t('谷时倍率（峰时自动切回 {r}x）', { r: formatRatio(tier.ratio) }))}</label>
                <input type="number" step="0.005" min="0" max="1000" class="nap-input nap-mono" data-field="peak-ratio" value="${Number(ps.offPeakRatio)}">
              </div>
              <div class="nap-field">
                <label>${esc(t('时区偏移（UTC+小时，北京为 8）'))}</label>
                <input type="number" min="-12" max="14" class="nap-input nap-mono" data-field="peak-utc" value="${Number(ps.utcOffsetHours)}">
              </div>
            </div>
            <div class="nap-row" style="justify-content:space-between">
              <span class="nap-hint">${esc(t('支持跨午夜时段（如 23:00–07:00）；同步时也会直接按当前所属时段写入有效倍率。'))}</span>
              <button type="button" class="nap-btn nap-btn-xs" data-action="reconcile-peak" ${state.reconcilingPeak ? 'disabled' : ''}>${esc(state.reconcilingPeak ? t('校准中…') : t('立即校准峰谷倍率'))}</button>
            </div>
          ` : `<div class="nap-hint">${esc(t('适用于上游提供峰谷优惠的分组（如 DeepSeek 官转 00:30–08:30 半价）。开启后前台卡片也会自动展示谷时标签。'))}</div>`}
        </div>
      </div>
    </div>`;
  }

  function renderTierEditor(tier) {
    if (!tier) {
      return `<div class="nap-card"><div class="nap-empty">
        ${esc(t('在左侧选择一个分组，或点击上方模板一键创建 Sub2API 风格的「品牌 × 分组」发布档位。'))}
      </div></div>`;
    }

    const pv = previewOf(tier.id);
    const hasA2a = tier.sourceMode !== 'external';
    const hasExt = tier.sourceMode !== 'agent2api';
    const selectedProviders = new Set((tier.providers || []).map(p => p.toLowerCase()));
    const remoteChannels = allKnownRemoteChannels();

    const providerGridHtml = (state.providers || []).length
      ? state.providers.map(p => {
          const picked = selectedProviders.has(String(p.id).toLowerCase());
          return `<button type="button" class="nap-provider-chip ${picked ? 'is-selected' : ''}" data-action="toggle-tier-provider" data-provider-id="${esc(p.id)}">
            <div class="nap-provider-chip-top">
              <span>${esc(p.label || p.id)}</span>
              ${picked ? `<span class="nap-pill is-primary">${esc(t('已选'))}</span>` : ''}
            </div>
            <div class="nap-provider-chip-meta">
              <span>${esc(t('可用 {r}/{a} 号 · {m} 模型', { r: p.routableAccounts || 0, a: p.accountCount || 0, m: p.modelCount || 0 }))}</span>
              ${p.custom ? `<span class="nap-pill">${esc(t('外模中转'))}</span>` : ''}
            </div>
          </button>`;
        }).join('')
      : `<div class="nap-hint">${esc(t('当前暂无已配置账号或中转站，请先在「账号」页添加供应商。'))}</div>`;

    const keyOptions = [
      `<option value="">${esc(t('自动管理（同步时新建并校准隔离 Key）'))}</option>`,
      ...(state.gatewayKeys || []).map(k =>
        `<option value="${esc(k.id)}" ${tier.gatewayKeyId === k.id ? 'selected' : ''}>${esc(k.name || k.id)} (${esc(k.masked)})</option>`
      ),
    ].join('');

    const remoteSelectOptions = [
      `<option value="">${esc(t('自动匹配同名渠道 / 首次同步新建'))}</option>`,
      ...remoteChannels.map(ch =>
        `<option value="${ch.id}" ${Number(tier.newApiChannelId) === Number(ch.id) ? 'selected' : ''}>#${ch.id} ${esc(ch.name)} [${esc(ch.group)}]</option>`
      ),
    ].join('');

    const modelsPreviewHtml = pv
      ? (pv.models && pv.models.length
          ? `<div class="nap-models-box">${pv.models.map(m => `<span class="nap-model-tag">${esc(m)}</span>`).join('')}</div>`
          : `<div class="nap-banner is-warn"><span>${esc(t('该档位当前在 Agent2API 实时解析出 0 个可用模型。请检查勾选的供应商是否有在线账号，或放宽包含/排除规则。'))}</span></div>`)
      : `<div class="nap-hint">${esc(t('保存配置后即刻刷新该档位在 Agent2API 的实时模型清单；也可直接点右上角「差异预览 & 同步」计算实时预览。'))}</div>`;

    const keyBadgeHtml = hasA2a
      ? (pv
          ? `<span class="nap-pill ${pv.gatewayKeyStatus === 'unchanged' ? 'is-ok' : 'is-primary'}">${esc(keyActionText(pv.gatewayKeyStatus, pv.gatewayKeyMasked))}</span>`
          : `<span class="nap-pill is-primary">${esc(t('首次同步自动新建专属隔离 Key'))}</span>`)
      : `<span class="nap-pill is-warn">${esc(t('外站直连模式（不创建 A2A 网关 Key）'))}</span>`;

    const sourceModeBar = `<div class="nap-field">
      <label>${esc(t('渠道供给模式'))}</label>
      <div class="nap-seg-group">
        ${SOURCE_MODES.map(m => `<button type="button" class="nap-seg-btn ${tier.sourceMode === m.value ? 'is-active' : ''}" data-action="set-source-mode" data-mode="${m.value}" title="${esc(t(m.hint))}">
          <span>${esc(t(m.label))}</span>
        </button>`).join('')}
      </div>
      <span class="nap-hint">${esc(t((SOURCE_MODES.find(m => m.value === tier.sourceMode) || SOURCE_MODES[0]).hint))}</span>
    </div>`;

    const a2aCardsHtml = hasA2a ? `
      <div class="nap-card">
        <div class="nap-card-head">
          <h3>${esc(t('Agent2API 号池供应（勾选承接供应商）'))}</h3>
          <span class="nap-hint">${esc(t('专属隔离 Key 只放行勾选的供应商，让同模型名在不同定价分组下严格隔离'))}</span>
        </div>
        <div class="nap-card-body nap-stack">
          <div class="nap-provider-grid">${providerGridHtml}</div>
          <div class="nap-form-grid-3">
            <div class="nap-field">
              <label>${esc(t('A2A 渠道名称'))}</label>
              <input type="text" class="nap-input" data-field="tier-channel-name" value="${esc(tier.channelName)}">
            </div>
            <div class="nap-field">
              <label>${esc(t('A2A 渠道协议类型'))}</label>
              <select class="nap-select" data-field="tier-channel-type">
                ${CHANNEL_TYPES.map(opt => `<option value="${opt.value}" ${Number(tier.channelType) === opt.value ? 'selected' : ''}>${esc(opt.label)}</option>`).join('')}
              </select>
            </div>
            <div class="nap-field">
              <label>${esc(t('专属隔离网关 Key'))}</label>
              <select class="nap-select" data-field="tier-gateway-key">${keyOptions}</select>
            </div>
          </div>
          <div class="nap-field">
            <label>${esc(t('绑定 New API 渠道 ID（可选，首次同步后自动回填）'))}</label>
            ${remoteChannels.length
              ? `<select class="nap-select" data-field="tier-remote-channel-select">${remoteSelectOptions}</select>`
              : `<input type="number" class="nap-input nap-mono" data-field="tier-remote-channel-id" placeholder="${esc(t('留空自动新建'))}" value="${tier.newApiChannelId == null ? '' : esc(tier.newApiChannelId)}">`
            }
          </div>
        </div>
      </div>

      <div class="nap-card">
        <div class="nap-card-head">
          <div class="nap-row">
            <h3>${esc(t('A2A 上架模型清单与筛选规则'))}</h3>
            ${pv ? `<span class="nap-pill ${pv.modelCount > 0 ? 'is-ok' : 'is-warn'}">${esc(t('当前 {n} 个模型 · 可路由账号 {a}/{t}', { n: pv.modelCount, a: pv.routableAccounts, t: pv.totalAccounts }))}</span>` : ''}
          </div>
          ${isDirty() ? `<span class="nap-hint" style="color:var(--warn)">${esc(t('有未保存修改，保存或切至「差异预览」可看最新解析结果'))}</span>` : ''}
        </div>
        <div class="nap-card-body nap-stack">
          <div class="nap-form-grid-3">
            <div class="nap-field">
              <label>${esc(t('仅包含模型规则（留空=全部）'))}</label>
              <input type="text" class="nap-input nap-mono" data-field="tier-includes" placeholder="如 claude-, gpt-5*" value="${esc((tier.modelIncludes || []).join(', '))}">
              <span class="nap-hint">${esc(t('逗号分隔；支持精确名或前缀 claude- / glm-5*'))}</span>
            </div>
            <div class="nap-field">
              <label>${esc(t('排除模型规则（不上架）'))}</label>
              <input type="text" class="nap-input nap-mono" data-field="tier-excludes" placeholder="如 *-title, test-*" value="${esc((tier.modelExcludes || []).join(', '))}">
              <span class="nap-hint">${esc(t('屏蔽不想对用户展示的测试/内部模型'))}</span>
            </div>
            <div class="nap-field">
              <label>${esc(t('强制保留模型（可选）'))}</label>
              <input type="text" class="nap-input nap-mono" data-field="tier-pinned" placeholder="如 claude-opus-4-6" value="${esc((tier.pinnedModels || []).join(', '))}">
              <span class="nap-hint">${esc(t('即使账号临时冷却也不从渠道清单移除'))}</span>
            </div>
          </div>
          ${modelsPreviewHtml}
        </div>
      </div>
    ` : '';

    return `<div class="nap-stack">
      <div class="nap-card">
        <div class="nap-card-head">
          <div class="nap-row">
            <span class="nap-pill is-primary">${esc(tier.brand || '其他')}</span>
            <h3>${esc(tier.label || tier.group)}</h3>
            <label class="nap-switch" style="margin-left:6px">
              <input type="checkbox" data-field="tier-enabled" ${tier.enabled ? 'checked' : ''}>
              <span>${esc(tier.enabled ? t('已上架') : t('已下架（同步时停用渠道并隐藏分组）'))}</span>
            </label>
          </div>
          <div class="nap-row">
            <button type="button" class="nap-btn nap-btn-xs" data-action="sync-single-tier" ${state.applying ? 'disabled' : ''}>${esc(t('同步此档位 →'))}</button>
            <button type="button" class="nap-btn nap-btn-xs" data-action="duplicate-tier">${esc(t('复制'))}</button>
            <button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="delete-tier">${esc(t('删除'))}</button>
          </div>
        </div>

        <div class="nap-card-body nap-stack">
          <div class="nap-form-grid-3">
            <div class="nap-field">
              <label>${esc(t('品牌归类（一级分组）'))}</label>
              <input type="text" class="nap-input" list="nap-brand-list" data-field="tier-brand" value="${esc(tier.brand)}">
            </div>
            <div class="nap-field">
              <label>${esc(t('New API 分组键（group）'))}</label>
              <input type="text" class="nap-input nap-mono" data-field="tier-group" placeholder="如 国模005 / GPT0075" value="${esc(tier.group)}">
            </div>
            <div class="nap-field">
              <label>${esc(t('用户前台分组名称（UserUsableGroups）'))}</label>
              <input type="text" class="nap-input" data-field="tier-label" placeholder="如 国模 · 特惠聚合池" value="${esc(tier.label)}">
            </div>
          </div>

          <div class="nap-form-grid-3">
            <div class="nap-field">
              <label>${esc(t('散户基准倍率（GroupRatio）'))}</label>
              <input type="number" step="0.005" min="0" max="1000" class="nap-input nap-mono" data-field="tier-ratio" value="${Number(tier.ratio)}">
              <div class="nap-ratio-presets">
                ${RATIO_PRESETS.map(r => `<button type="button" class="nap-ratio-chip ${Math.abs(Number(tier.ratio) - r) < 1e-6 ? 'is-active' : ''}" data-action="set-tier-ratio" data-ratio="${r}">${r}x</button>`).join('')}
              </div>
            </div>
            <div class="nap-field">
              <label>${esc(t('前台徽章标签（导出 sub2-catalog）'))}</label>
              <input type="text" class="nap-input" data-field="tier-badge" placeholder="如 高性价比 / 谷时半价 / 强制Fast" value="${esc(tier.badge)}">
            </div>
            <div class="nap-field">
              <label>${esc(t('前台排序权重（越小越靠前）'))}</label>
              <input type="number" class="nap-input nap-mono" data-field="tier-sort-order" value="${Number(tier.sortOrder) || 0}">
            </div>
          </div>

          <div class="nap-field">
            <label>${esc(t('前台分组简介（显示在模型广场卡片与令牌下拉说明中）'))}</label>
            <input type="text" class="nap-input" data-field="tier-description" placeholder="一句话说明该分组的速度、稳定性、峰谷或特化能力" value="${esc(tier.description)}">
          </div>

          ${sourceModeBar}

          <div class="nap-row" style="justify-content:space-between;padding-top:4px">
            <label class="nap-switch">
              <input type="checkbox" data-field="tier-user-selectable" ${tier.userSelectable ? 'checked' : ''}>
              <span>${esc(t('允许普通用户在 New API 前台选择该分组（写入 UserUsableGroups）'))}</span>
            </label>
            ${keyBadgeHtml}
          </div>
        </div>
      </div>

      ${hasExt ? renderExternalChannelsCard(tier) : ''}
      ${a2aCardsHtml}
      ${renderVipAndPeakCard(tier, pv)}
    </div>`;
  }

  function renderCatalogView() {
    const presetBar = `<div class="nap-preset-bar">
      <span class="nap-preset-title">${esc(t('⚡ 路线 A 分组模板'))}</span>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="cn-005">${esc(t('+ 国模005'))}</button>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="cn-selfhost">${esc(t('+ 国模自部署'))}</button>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="cn-official-peak">${esc(t('+ 官转DS(峰谷)'))}</button>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="gpt-budget">${esc(t('+ GPT特惠'))}</button>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="gpt-fast">${esc(t('+ GPT极速Fast'))}</button>
      <button type="button" class="nap-btn nap-btn-xs" data-action="add-preset" data-preset="claude-official">${esc(t('+ Claude官转'))}</button>
      <button type="button" class="nap-btn nap-btn-ghost nap-btn-xs" data-action="add-preset" data-preset="blank">${esc(t('+ 自定义'))}</button>
    </div>`;

    return `<div class="nap-stack">
      ${presetBar}
      <div class="nap-master-detail">
        <div class="nap-card">${renderBrandRail()}</div>
        ${renderTierEditor(currentTier())}
      </div>
    </div>`;
  }

  // ─── 渲染：视图二「差异预览 & 同步」────────────────────────────────────────

  function renderSyncView() {
    const rep = state.diffReport;
    if (state.diffing && !rep) {
      return `<div class="nap-card"><div class="nap-empty">${esc(t('正在拉取 New API 现网状态并计算模型差异…'))}</div></div>`;
    }
    if (!rep) {
      return `<div class="nap-card"><div class="nap-empty">
        <button type="button" class="nap-btn nap-btn-primary" data-action="run-diff">${esc(t('立即计算 Diff 差异'))}</button>
      </div></div>`;
    }

    const s = rep.summary || {};
    const pendingChanges = (s.create || 0) + (s.update || 0) + (s.enable || 0) + (s.disable || 0);
    const optDiff = rep.optionsDiff || {};
    const optChangesCount = (optDiff.groupRatioChanges || []).length
      + (optDiff.groupGroupRatioChanges || []).length
      + (optDiff.usableGroupChanges || []).length;

    const statusBanner = rep.connected
      ? `<div class="nap-banner is-ok">
          <span>${esc(t('已连接 New API {v} · 回调网关地址 {gw}', { v: rep.remoteVersion || '', gw: rep.gatewayBaseUrl }))}${rep.legacyCandidateCount > 0 ? ` · ${esc(t('发现 {n} 条旧版同源渠道待清理', { n: rep.legacyCandidateCount }))}` : ''}</span>
          <div class="nap-row">
            ${rep.legacyCandidateCount > 0 ? `<button type="button" class="nap-btn nap-btn-xs" data-action="switch-view" data-view="connection">${esc(t('去停用旧渠道 →'))}</button>` : ''}
            <button type="button" class="nap-btn nap-btn-xs" data-action="run-diff" ${state.diffing ? 'disabled' : ''}>${esc(state.diffing ? t('对比中…') : t('重新对比'))}</button>
          </div>
        </div>`
      : `<div class="nap-banner is-warn">
          <span>${esc(rep.remoteError || t('尚未连接 New API，当前为离线预演视图'))}</span>
          <button type="button" class="nap-btn nap-btn-primary nap-btn-xs" data-action="switch-view" data-view="connection">${esc(t('去配置 New API 连接 →'))}</button>
        </div>`;

    const kpis = `<div class="nap-kpi-grid">
      <div class="nap-kpi">
        <span class="nap-kpi-label">${esc(t('渠道待新建 / 待更新'))}</span>
        <span class="nap-kpi-val">${s.create || 0} / ${s.update || 0}</span>
        <span class="nap-kpi-sub">${esc(t('已一致 {n} 条（含号池与外站上游）', { n: s.unchanged || 0 }))}</span>
      </div>
      <div class="nap-kpi">
        <span class="nap-kpi-label">${esc(t('渠道启停变动'))}</span>
        <span class="nap-kpi-val">${(s.enable || 0) + (s.disable || 0)}</span>
        <span class="nap-kpi-sub">${esc(t('启用 {e} · 停用 {d}', { e: s.enable || 0, d: s.disable || 0 }))}</span>
      </div>
      <div class="nap-kpi">
        <span class="nap-kpi-label">${esc(t('模型上下架变更'))}</span>
        <span class="nap-kpi-val">+${s.modelsAddedTotal || 0} / -${s.modelsRemovedTotal || 0}</span>
        <span class="nap-kpi-sub">${esc(t('按分组实时目录合并'))}</span>
      </div>
      <div class="nap-kpi">
        <span class="nap-kpi-label">${esc(t('外部既有分组保护'))}</span>
        <span class="nap-kpi-val">${optDiff.preservedRemoteGroups || 0}</span>
        <span class="nap-kpi-sub">${esc(t('非托管分组（如视频/绘图）绝不覆盖'))}</span>
      </div>
    </div>`;

    const applyBar = `<div class="nap-card"><div class="nap-card-body nap-row" style="justify-content:space-between">
      <div class="nap-row">
        <label class="nap-switch">
          <input type="checkbox" data-field="sync-group-options" ${state.draft.syncGroupOptions ? 'checked' : ''}>
          <span>${esc(t('同步合并 GroupRatio、GroupGroupRatio 与 UserUsableGroups ({n} 项变更)', { n: optChangesCount }))}</span>
        </label>
        <label class="nap-switch" style="margin-left:8px" title="${esc(t('默认仅新建渠道或新建 Key 时推送渠道密钥，勾选后对所有更新渠道重新写入专属隔离 Key'))}">
          <input type="checkbox" data-field="force-sync-key" ${state.forceSyncKey ? 'checked' : ''}>
          <span>${esc(t('强制重写渠道 Key'))}</span>
        </label>
      </div>
      <div class="nap-row">
        ${state.selectedSyncTierIds.size > 0
          ? `<button type="button" class="nap-btn" data-action="apply-selected" ${state.applying || !rep.connected ? 'disabled' : ''}>${esc(t('仅同步已勾选 ({n})', { n: state.selectedSyncTierIds.size }))}</button>`
          : ''}
        <button type="button" class="nap-btn nap-btn-primary" data-action="apply-all" ${state.applying || !rep.connected || (rep.tiers || []).length === 0 ? 'disabled' : ''}>
          ${esc(state.applying ? t('同步推送中…') : t('🚀 一键应用全部同步 ({n})', { n: pendingChanges + (state.draft.syncGroupOptions ? optChangesCount : 0) }))}
        </button>
      </div>
    </div></div>`;

    const applyBanner = state.applyReport
      ? `<div class="nap-card">
          <div class="nap-card-head">
            <h3>${esc(t('最近一次同步执行结果'))}</h3>
            <span class="nap-hint">${esc(formatTime(state.applyReport.summary?.syncedAtMs))}</span>
          </div>
          <div class="nap-card-body nap-stack">
            ${(state.applyReport.results || []).map(r => `<div class="nap-row" style="justify-content:space-between">
              <div class="nap-row">
                <span class="nap-pill ${r.success ? 'is-ok' : 'is-danger'}">${esc(r.success ? t('成功') : t('失败'))}</span>
                <strong>${esc(r.channelName)}</strong>
                <span class="nap-pill is-mono">${esc(r.group)}</span>
              </div>
              <span class="nap-hint">${esc(r.message)}</span>
            </div>`).join('')}
            ${(state.applyReport.optionsUpdated || []).length
              ? `<div class="nap-hint">${esc(t('已合并更新 New API 选项：'))}<strong>${esc(state.applyReport.optionsUpdated.join(', '))}</strong></div>`
              : ''}
          </div>
        </div>`
      : '';

    const tierCards = (rep.tiers || []).length
      ? rep.tiers.map(item => {
          const badge = actionBadge(item.action);
          const isExt = item.upstreamKind === 'external';
          const checked = state.selectedSyncTierIds.has(item.tierId);
          const statusFlow = item.statusBefore == null
            ? (item.statusAfter === 1 ? t('新建并启用') : t('新建（停用态）'))
            : item.statusBefore === item.statusAfter
              ? (item.statusAfter === 1 ? t('保持启用') : t('保持停用'))
              : `${item.statusBefore === 1 ? t('启用') : t('停用')} → ${item.statusAfter === 1 ? t('启用') : t('停用')}`;

          const addedTags = (item.modelsAdded || []).map(m => `<span class="nap-model-tag is-add">+ ${esc(m)}</span>`).join('');
          const removedTags = (item.modelsRemoved || []).map(m => `<span class="nap-model-tag is-remove">- ${esc(m)}</span>`).join('');
          const unchangedHint = (!addedTags && !removedTags)
            ? `<span class="nap-hint">${esc(t('模型列表无增减（共 {n} 个）', { n: (item.modelsAfter || []).length }))}</span>`
            : '';

          return `<div class="nap-diff-card">
            <div class="nap-diff-card-head">
              <div class="nap-row">
                <input type="checkbox" data-action="toggle-sync-select" data-tier-id="${esc(item.tierId)}" ${checked ? 'checked' : ''}>
                <span class="nap-pill is-primary">${esc(item.brand)}</span>
                <span class="nap-pill ${isExt ? 'is-warn' : ''}">${esc(isExt ? t('外站上游') : t('A2A 号池'))}</span>
                <strong>${esc(item.channelName)}</strong>
                <span class="nap-pill is-mono">${esc(item.group)}</span>
                <span class="nap-pill">${esc(channelTypeLabel(item.channelType))}</span>
                ${item.newApiChannelId != null ? `<span class="nap-pill is-mono">#${item.newApiChannelId}</span>` : ''}
              </div>
              <div class="nap-row">
                <span class="nap-pill ${badge.cls}">${esc(badge.text)}</span>
                <span class="nap-pill">${esc(statusFlow)}</span>
              </div>
            </div>
            <div class="nap-diff-card-body">
              <div class="nap-row" style="justify-content:space-between">
                <span class="nap-hint">${isExt
                  ? esc(t('外站直连地址：{u}', { u: item.baseUrlAfter || '（沿用现网 Base URL）' }))
                  : esc(keyActionText(item.gatewayKeyAction, item.gatewayKeyMasked))}</span>
                <span class="nap-hint">${isExt
                  ? esc(t('最终上架 {n} 个模型 · 匹配方式 {m}', { n: (item.modelsAfter || []).length, m: item.matchedBy || 'none' }))
                  : esc(t('最终上架 {n} 个模型 · 可路由账号 {a}', { n: (item.modelsAfter || []).length, a: item.routableAccounts || 0 }))}</span>
              </div>
              <div class="nap-models-box">${addedTags}${removedTags}${unchangedHint}</div>
              ${(item.warnings || []).length
                ? `<div class="nap-banner is-warn"><span>${esc(item.warnings.join('；'))}</span></div>`
                : ''}
            </div>
          </div>`;
        }).join('')
      : `<div class="nap-card"><div class="nap-empty">${esc(t('尚无发布档位，请先在「品牌与分组」新增档位。'))}</div></div>`;

    const allOptionRows = [
      ...(optDiff.groupRatioChanges || []).map(c => ({ opt: 'GroupRatio', ...c })),
      ...(optDiff.groupGroupRatioChanges || []).map(c => ({ opt: 'GroupGroupRatio', ...c })),
      ...(optDiff.usableGroupChanges || []).map(c => ({ opt: 'UserUsableGroups', ...c })),
    ];

    const optionsCard = `<div class="nap-card">
      <div class="nap-card-head">
        <h3>${esc(t('New API 分组倍率、VIP 专属倍率与前台可见性变更（非破坏式合并）'))}</h3>
        <span class="nap-pill is-ok">${esc(t('自动保留 {n} 个外部既有分组', { n: optDiff.preservedRemoteGroups || 0 }))}</span>
      </div>
      <div class="nap-card-body">
        ${allOptionRows.length
          ? `<div class="nap-table-wrap"><table class="nap-table">
              <thead><tr>
                <th>${esc(t('配置项'))}</th>
                <th>${esc(t('分组键 / 映射'))}</th>
                <th>${esc(t('动作'))}</th>
                <th>${esc(t('现网值'))}</th>
                <th>${esc(t('同步后'))}</th>
              </tr></thead>
              <tbody>${allOptionRows.map(r => `<tr>
                <td class="nap-mono">${esc(r.opt)}</td>
                <td class="nap-mono"><strong>${esc(r.group)}</strong></td>
                <td><span class="nap-pill ${r.action === 'remove' ? 'is-danger' : r.action === 'add' ? 'is-ok' : 'is-warn'}">${esc(r.action)}</span></td>
                <td class="nap-mono">${esc(r.before == null ? '—' : typeof r.before === 'string' ? r.before : JSON.stringify(r.before))}</td>
                <td class="nap-mono">${esc(r.after == null ? '（隐藏）' : typeof r.after === 'string' ? r.after : JSON.stringify(r.after))}</td>
              </tr>`).join('')}</tbody>
            </table></div>`
          : `<div class="nap-hint">${esc(t('GroupRatio、GroupGroupRatio 与 UserUsableGroups 与现网一致，无需更新。'))}</div>`}
      </div>
    </div>`;

    return `<div class="nap-stack">
      ${statusBanner}
      ${kpis}
      ${applyBar}
      ${state.applyError ? `<div class="nap-banner is-error"><span>${esc(state.applyError)}</span></div>` : ''}
      ${applyBanner}
      ${tierCards}
      ${optionsCard}
    </div>`;
  }

  // ─── 渲染：视图三「连接与旧渠道」──────────────────────────────────────────

  function renderConnectionView() {
    const d = state.draft;
    const remotes = state.diffReport?.remoteChannels
      || (state.testResult?.channels || []).map(ch => ({
        id: ch.id,
        name: ch.name,
        type: ch.type,
        status: ch.status,
        group: ch.group,
        baseUrl: ch.baseUrl,
        modelCount: (ch.models || []).length,
        modelsSample: (ch.models || []).slice(0, 6),
        classification: 'unknown',
        boundTierId: null,
        boundTierLabel: null,
      }));

    const remoteRows = remotes.length
      ? remotes.map(ch => {
          const clsPill = ch.classification === 'managed'
            ? `<span class="nap-pill is-ok">${esc(t('已托管 · {l}', { l: ch.boundTierLabel || ch.boundTierId }))}</span>`
            : ch.classification === 'legacy_a2a'
              ? `<span class="nap-pill is-warn">${esc(t('疑似旧版 A2A 渠道'))}</span>`
              : ch.classification === 'external'
                ? `<span class="nap-pill">${esc(t('外部渠道（未纳管）'))}</span>`
                : `<span class="nap-pill">${esc(t('待比对'))}</span>`;
          const busy = Number(state.togglingChannelId) === Number(ch.id);
          const canManage = ch.classification !== 'managed';
          return `<tr>
            <td class="nap-mono">#${ch.id}</td>
            <td><strong>${esc(ch.name || '—')}</strong><div class="nap-hint nap-mono">${esc(ch.baseUrl || '（默认上游）')}</div></td>
            <td><span class="nap-pill is-mono">${esc(ch.group || 'default')}</span></td>
            <td><span class="nap-pill">${esc(channelTypeLabel(ch.type))}</span></td>
            <td><span class="nap-pill ${ch.status === 1 ? 'is-ok' : 'is-danger'}">${esc(ch.status === 1 ? t('启用') : t('已停用'))}</span></td>
            <td>${ch.modelCount || 0}</td>
            <td>${clsPill}</td>
            <td>
              <div class="nap-row" style="gap:5px">
                ${canManage ? `<button type="button" class="nap-btn nap-btn-xs" data-action="adopt-remote-channel" data-channel-id="${ch.id}">${esc(t('纳管为分组'))}</button>` : ''}
                ${ch.classification === 'legacy_a2a'
                  ? (ch.status === 1
                      ? `<button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="toggle-remote-channel" data-channel-id="${ch.id}" data-enable="0" ${busy ? 'disabled' : ''}>${esc(busy ? '…' : t('停用旧渠道'))}</button>`
                      : `<button type="button" class="nap-btn nap-btn-xs" data-action="toggle-remote-channel" data-channel-id="${ch.id}" data-enable="1" ${busy ? 'disabled' : ''}>${esc(busy ? '…' : t('恢复启用'))}</button>`)
                  : ''}
              </div>
            </td>
          </tr>`;
        }).join('')
      : `<tr><td colspan="8"><div class="nap-empty">${esc(t('点击上方「测试连接并拉取现网」后，可在这里检查 New API 现有渠道、免 Key 纳管进新分组或平滑停用旧渠道。'))}</div></td></tr>`;

    return `<div class="nap-stack">
      <div class="nap-card">
        <div class="nap-card-head">
          <h3>${esc(t('New API 管理接口连接配置'))}</h3>
          <div class="nap-row">
            <button type="button" class="nap-btn nap-btn-xs" data-action="test-connection" ${state.testing ? 'disabled' : ''}>${esc(state.testing ? t('测试中…') : t('测试连接并拉取现网'))}</button>
            <button type="button" class="nap-btn nap-btn-primary nap-btn-xs" data-action="save-draft" ${state.saving || !isDirty() ? 'disabled' : ''}>${esc(state.saving ? t('保存中…') : t('保存连接配置'))}</button>
          </div>
        </div>
        <div class="nap-card-body nap-stack">
          <div class="nap-form-grid-2">
            <div class="nap-field">
              <label>${esc(t('New API 面板地址（Base URL）'))}</label>
              <input type="url" class="nap-input nap-mono" data-field="conn-base-url" placeholder="如 https://api.example.com 或 http://new-api:3000" value="${esc(d.baseUrl)}">
            </div>
            <div class="nap-field">
              <label>${esc(t('Agent2API 回调地址（给 New API 渠道填写的 Base URL）'))}</label>
              <div class="nap-row" style="flex-wrap:nowrap">
                <input type="url" class="nap-input nap-mono" data-field="conn-gateway-url" placeholder="${esc(d.suggestedGatewayBaseUrl || 'http://agent2api:3065')}" value="${esc(d.gatewayBaseUrl)}">
                ${d.suggestedGatewayBaseUrl ? `<button type="button" class="nap-btn nap-btn-xs" data-action="fill-suggested-gw">${esc(t('填本机'))}</button>` : ''}
              </div>
              <span class="nap-hint">${esc(t('若 New API 在 Docker 容器里运行，请填容器可达地址（如 http://agent2api:3065 或 http://host.docker.internal:3065）'))}</span>
            </div>
          </div>

          <div class="nap-form-grid-2">
            <div class="nap-field">
              <label>${esc(t('New API Root / Admin 访问令牌（Access Token）'))}</label>
              <div class="nap-row" style="flex-wrap:nowrap">
                <input type="password" class="nap-input nap-mono" data-field="conn-admin-token" autocomplete="new-password" placeholder="${esc(d.hasAdminToken && !state.clearAdminToken ? t('已加密保存 ({m})，留空保持不变', { m: d.adminTokenMasked }) : t('在 New API 个人设置生成的系统访问令牌'))}" value="${esc(state.pendingAdminToken)}">
                ${d.hasAdminToken && !state.clearAdminToken ? `<button type="button" class="nap-btn nap-btn-danger nap-btn-xs" data-action="clear-admin-token">${esc(t('清除'))}</button>` : ''}
              </div>
              <span class="nap-hint">${esc(t('落库使用 AES-256-GCM 加密且绝不进入云同步快照；仅用于调用 /api/channel/ 与 /api/option/'))}</span>
            </div>
            <div class="nap-field">
              <label>${esc(t('New-Api-User 头（管理员用户 ID）'))}</label>
              <input type="text" class="nap-input nap-mono" data-field="conn-admin-user-id" placeholder="通常为 1" value="${esc(d.adminUserId)}">
              <span class="nap-hint">${esc(t('New API 管理接口鉴权所需的用户 ID（Root 账号一般为 1）'))}</span>
            </div>
          </div>

          <div class="nap-row" style="gap:18px;padding-top:4px">
            <label class="nap-switch">
              <input type="checkbox" data-field="sync-group-options" ${d.syncGroupOptions ? 'checked' : ''}>
              <span>${esc(t('自动非破坏式合并 GroupRatio、GroupGroupRatio 与 UserUsableGroups'))}</span>
            </label>
            <label class="nap-switch">
              <input type="checkbox" data-field="auto-disable-empty" ${d.autoDisableEmpty ? 'checked' : ''}>
              <span>${esc(t('档位可用模型归零时自动停用 New API 渠道（恢复后自动重开）'))}</span>
            </label>
          </div>

          ${state.testError ? `<div class="nap-banner is-error"><span>${esc(state.testError)}</span></div>` : ''}
          ${state.testResult?.status ? `<div class="nap-banner is-ok">
            <span>${esc(t('连接正常：{sys} {ver} · 现网共 {n} 条渠道 · 已有分组：{g}', {
              sys: state.testResult.status.systemName || 'New API',
              ver: state.testResult.status.version || '',
              n: state.testResult.status.channelCount || 0,
              g: (state.testResult.status.remoteGroups || []).join(', ') || 'default',
            }))}</span>
          </div>` : ''}
        </div>
      </div>

      <div class="nap-card">
        <div class="nap-card-head">
          <h3>${esc(t('现网 New API 渠道巡检与纳管'))}</h3>
          <span class="nap-hint">${esc(t('绝不删除任何现有渠道；外站渠道可直接「纳管为分组」免导 Key，旧版同源渠道支持一键停用/恢复'))}</span>
        </div>
        <div class="nap-table-wrap">
          <table class="nap-table">
            <thead><tr>
              <th>ID</th>
              <th>${esc(t('渠道名 / 地址'))}</th>
              <th>${esc(t('分组'))}</th>
              <th>${esc(t('协议'))}</th>
              <th>${esc(t('状态'))}</th>
              <th>${esc(t('模型数'))}</th>
              <th>${esc(t('归类'))}</th>
              <th>${esc(t('操作'))}</th>
            </tr></thead>
            <tbody>${remoteRows}</tbody>
          </table>
        </div>
      </div>
    </div>`;
  }

  function renderCatalogExportModal() {
    const m = state.catalogExportModal;
    if (!m) return '';
    return `<div class="nap-modal-backdrop" data-action="close-export-modal-backdrop">
      <div class="nap-modal" role="dialog" aria-modal="true">
        <div class="nap-card-head">
          <div>
            <h3>${esc(t('前台 sub2-catalog.json 单源导出'))}</h3>
            <div class="nap-hint">${esc(t('已包含 {n} 个上架分组（含品牌归类、VIP 覆盖关系与峰谷时段元数据），直接部署到 New API 前端即可同步更新', { n: m.groupCount }))}</div>
          </div>
          <div class="nap-row">
            <button type="button" class="nap-btn nap-btn-primary nap-btn-xs" data-action="copy-export-json">${esc(t('复制 JSON'))}</button>
            <button type="button" class="nap-btn nap-btn-xs" data-action="download-export-json">${esc(t('下载文件'))}</button>
            <button type="button" class="nap-btn nap-btn-ghost nap-btn-xs" data-action="close-export-modal">${esc(t('关闭'))}</button>
          </div>
        </div>
        <div class="nap-card-body">
          <textarea class="nap-textarea nap-mono nap-export-area" readonly>${esc(m.jsonText)}</textarea>
        </div>
      </div>
    </div>`;
  }

  // ─── 总渲染与事件绑定 ─────────────────────────────────────────────────────

  function ensureHost() {
    let section = document.getElementById(HOST_ID);
    if (!section || !section.isConnected) {
      const container = document.querySelector('.content-inner');
      if (!container) return null;
      section = document.createElement('section');
      section.id = HOST_ID;
      section.className = 'nap-host';
      section.dataset.publishHost = '1';
      container.appendChild(section);
      hostListenersBound = false;
      bindHostListeners(section);
    }
    section.classList.toggle('is-active', window.wbApp?.currentPage === PAGE_KEY);
    return section;
  }

  function leave() {
    const section = document.getElementById(HOST_ID);
    if (section) section.classList.remove('is-active');
  }

  function render() {
    const host = ensureHost();
    if (!host) return;
    const dirty = isDirty();
    const tierCount = (state.draft.tiers || []).length;
    const connected = Boolean(state.saved.baseUrl && state.saved.hasAdminToken);
    const hasPeakEnabled = (state.draft.tiers || []).some(x => x.enabled && x.peakSchedule && x.peakSchedule.enabled);

    let rightActions = '';
    if (state.view === 'catalog') {
      rightActions = `
        ${hasPeakEnabled ? `<button type="button" class="nap-btn nap-btn-xs" data-action="reconcile-peak" ${state.reconcilingPeak ? 'disabled' : ''}>${esc(state.reconcilingPeak ? t('校准中…') : t('🌙 校准峰谷'))}</button>` : ''}
        <button type="button" class="nap-btn nap-btn-xs" data-action="export-catalog" ${state.exportingCatalog ? 'disabled' : ''}>${esc(state.exportingCatalog ? t('导出中…') : t('导出 sub2-catalog'))}</button>
        <button type="button" class="nap-btn nap-btn-xs" data-action="reload-all" ${state.loading ? 'disabled' : ''}>${esc(state.loading ? t('刷新中…') : t('刷新'))}</button>
        <button type="button" class="nap-btn nap-btn-xs" data-action="discard-draft" style="${dirty ? '' : 'display:none'}">${esc(t('放弃'))}</button>
        <button type="button" class="nap-btn nap-btn-primary nap-btn-xs" data-action="save-draft" ${state.saving || !dirty ? 'disabled' : ''}>${esc(state.saving ? t('保存中…') : t('保存分组'))}</button>
      `;
    } else if (state.view === 'sync') {
      rightActions = `
        ${hasPeakEnabled ? `<button type="button" class="nap-btn nap-btn-xs" data-action="reconcile-peak" ${state.reconcilingPeak ? 'disabled' : ''}>${esc(state.reconcilingPeak ? t('校准中…') : t('🌙 校准峰谷'))}</button>` : ''}
        <button type="button" class="nap-btn nap-btn-xs" data-action="export-catalog" ${state.exportingCatalog ? 'disabled' : ''}>${esc(t('导出 sub2-catalog'))}</button>
        <button type="button" class="nap-btn nap-btn-xs" data-action="run-diff" ${state.diffing ? 'disabled' : ''}>${esc(state.diffing ? t('计算中…') : t('刷新 Diff'))}</button>
      `;
    } else {
      rightActions = `
        <button type="button" class="nap-btn nap-btn-xs" data-action="reload-all" ${state.loading ? 'disabled' : ''}>${esc(t('刷新'))}</button>
      `;
    }

    const topStrip = `<div class="nap-top-strip">
      <div class="nap-tabs" role="tablist">
        <button type="button" class="nap-tab ${state.view === 'catalog' ? 'active' : ''}" data-action="switch-view" data-view="catalog">
          <span>${esc(t('品牌与分组'))}</span>
          <span class="nap-tab-count">${tierCount}</span>
          ${dirty ? '<span class="nap-tab-dot"></span>' : ''}
        </button>
        <button type="button" class="nap-tab ${state.view === 'sync' ? 'active' : ''}" data-action="switch-view" data-view="sync">
          <span>${esc(t('差异预览 & 同步'))}</span>
        </button>
        <button type="button" class="nap-tab ${state.view === 'connection' ? 'active' : ''}" data-action="switch-view" data-view="connection">
          <span>${esc(t('连接与旧渠道'))}</span>
          <span class="nap-tab-dot ${connected ? 'is-ok' : ''}"></span>
        </button>
      </div>
      <div class="nap-top-actions">${rightActions}</div>
    </div>`;

    const datalist = `<datalist id="nap-brand-list">${BRAND_PRESETS.map(b => `<option value="${esc(b)}"></option>`).join('')}</datalist>`;
    const errBanner = state.saveError ? `<div class="nap-banner is-error"><span>${esc(state.saveError)}</span></div>` : '';

    const body = state.view === 'catalog'
      ? renderCatalogView()
      : state.view === 'sync'
        ? renderSyncView()
        : renderConnectionView();

    host.innerHTML = `<div class="nap-root">
      ${datalist}
      ${topStrip}
      ${errBanner}
      ${body}
      ${renderCatalogExportModal()}
    </div>`;
  }

  function switchView(nextView) {
    if (!VALID_VIEWS.includes(nextView)) return;
    state.view = nextView;
    persistView(nextView);
    render();
    if (nextView === 'sync') {
      void runDiff();
    }
  }

  function bindHostListeners(host) {
    if (hostListenersBound) return;
    hostListenersBound = true;

    host.addEventListener('click', (event) => {
      const target = event.target.closest('[data-action]');
      if (!target || !host.contains(target)) return;
      const action = target.dataset.action;

      if (action === 'close-export-modal-backdrop') {
        if (event.target === target) {
          state.catalogExportModal = null;
          render();
        }
        return;
      }
      if (action === 'close-export-modal') {
        state.catalogExportModal = null;
        render();
        return;
      }
      if (action === 'copy-export-json') {
        const text = state.catalogExportModal?.jsonText || '';
        if (navigator.clipboard && text) {
          navigator.clipboard.writeText(text).then(
            () => toast(t('已复制 sub2-catalog.json 到剪贴板'), 'ok'),
            () => toast(t('复制失败，请手动全选文本框复制'), 'warn'),
          );
        }
        return;
      }
      if (action === 'download-export-json') {
        const text = state.catalogExportModal?.jsonText || '';
        if (!text) return;
        const blob = new Blob([text], { type: 'application/json;charset=utf-8' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = 'sub2-catalog.json';
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
        return;
      }

      if (action === 'switch-view') {
        switchView(target.dataset.view);
        return;
      }
      if (action === 'reload-all') {
        void loadAll({ forceDraftReset: true });
        return;
      }
      if (action === 'discard-draft') {
        state.draft = clone(state.saved);
        state.pendingAdminToken = '';
        state.clearAdminToken = false;
        state.saveError = '';
        ensureSelection();
        render();
        return;
      }
      if (action === 'save-draft') {
        void saveDraft();
        return;
      }
      if (action === 'reconcile-peak') {
        void runReconcilePeak();
        return;
      }
      if (action === 'export-catalog') {
        void runExportCatalog();
        return;
      }
      if (action === 'add-preset') {
        addPresetTier(target.dataset.preset);
        return;
      }
      if (action === 'select-tier') {
        state.selectedTierId = target.dataset.tierId || '';
        render();
        return;
      }
      if (action === 'duplicate-tier') {
        duplicateCurrentTier();
        return;
      }
      if (action === 'delete-tier') {
        deleteCurrentTier();
        return;
      }
      if (action === 'set-tier-ratio') {
        const ratio = Number(target.dataset.ratio);
        if (Number.isFinite(ratio)) {
          updateTier(tier => { tier.ratio = ratio; });
        }
        return;
      }
      if (action === 'set-source-mode') {
        const mode = target.dataset.mode;
        if (['agent2api', 'external', 'hybrid'].includes(mode)) {
          updateTier(tier => { tier.sourceMode = mode; });
        }
        return;
      }
      if (action === 'toggle-tier-provider') {
        const pid = target.dataset.providerId || '';
        if (!pid) return;
        updateTier(tier => {
          const list = Array.isArray(tier.providers) ? tier.providers.slice() : [];
          const idx = list.findIndex(x => x.toLowerCase() === pid.toLowerCase());
          if (idx >= 0) list.splice(idx, 1);
          else list.push(pid);
          tier.providers = list;
        });
        return;
      }
      if (action === 'add-ext-channel') {
        addExternalChannelNew();
        return;
      }
      if (action === 'remove-ext-channel') {
        removeExternalChannel(target.dataset.extId);
        return;
      }
      if (action === 'clear-ext-key') {
        updateExternalChannel(target.dataset.extId, ext => {
          ext.clearApiKey = true;
          ext.apiKey = '';
        });
        return;
      }
      if (action === 'set-ext-param-preset') {
        const preset = target.dataset.preset;
        updateExternalChannel(target.dataset.extId, ext => {
          ext.paramOverride = preset === 'clear' ? '' : (PARAM_OVERRIDE_PRESETS[preset] || '');
        });
        return;
      }
      if (action === 'add-vip-ratio') {
        const cur = currentTier();
        const fallbackRatio = Math.max(0.001, Math.round((Number(cur?.ratio) || 0.05) * 0.8 * 10000) / 10000);
        addVipRatio(state.pendingVipGroup, state.pendingVipRatio === '' ? fallbackRatio : state.pendingVipRatio);
        return;
      }
      if (action === 'quick-add-vip') {
        addVipRatio(target.dataset.vipGroup, target.dataset.vipRatio);
        return;
      }
      if (action === 'remove-vip-ratio') {
        removeVipRatio(target.dataset.vipGroup);
        return;
      }
      if (action === 'sync-single-tier') {
        const cur = currentTier();
        if (!cur) return;
        state.selectedSyncTierIds = new Set([cur.id]);
        switchView('sync');
        return;
      }
      if (action === 'test-connection') {
        void runTestConnection();
        return;
      }
      if (action === 'fill-suggested-gw') {
        if (state.draft.suggestedGatewayBaseUrl) {
          state.draft.gatewayBaseUrl = state.draft.suggestedGatewayBaseUrl;
          render();
        }
        return;
      }
      if (action === 'clear-admin-token') {
        state.clearAdminToken = true;
        state.pendingAdminToken = '';
        render();
        return;
      }
      if (action === 'run-diff') {
        void runDiff();
        return;
      }
      if (action === 'apply-all') {
        void runApply({ onlyTierIds: null });
        return;
      }
      if (action === 'apply-selected') {
        void runApply({ onlyTierIds: [...state.selectedSyncTierIds] });
        return;
      }
      if (action === 'adopt-remote-channel') {
        adoptRemoteChannelAsTier(Number(target.dataset.channelId));
        return;
      }
      if (action === 'toggle-remote-channel') {
        const chId = Number(target.dataset.channelId);
        const enable = target.dataset.enable === '1';
        if (Number.isFinite(chId)) {
          void toggleRemoteChannel(chId, enable);
        }
      }
    });

    host.addEventListener('change', (event) => {
      const el = event.target;
      if (!el || !host.contains(el)) return;
      const action = el.dataset.action;

      if (action === 'adopt-into-tier') {
        const chId = Number(el.value);
        el.value = '';
        if (Number.isFinite(chId) && chId > 0) adoptRemoteIntoCurrentTier(chId);
        return;
      }
      if (action === 'toggle-tier-rail') {
        const id = el.dataset.tierId;
        const found = (state.draft.tiers || []).find(x => x.id === id);
        if (found) {
          found.enabled = Boolean(el.checked);
          render();
        }
        return;
      }
      if (action === 'toggle-sync-select') {
        const id = el.dataset.tierId;
        if (id) {
          if (el.checked) state.selectedSyncTierIds.add(id);
          else state.selectedSyncTierIds.delete(id);
          render();
        }
        return;
      }

      const extField = el.dataset.extField;
      if (extField && el.dataset.extId) {
        if (extField === 'enabled') {
          updateExternalChannel(el.dataset.extId, ext => { ext.enabled = Boolean(el.checked); });
        } else if (extField === 'channelType') {
          updateExternalChannel(el.dataset.extId, ext => { ext.channelType = Number(el.value) || 1; });
        }
        return;
      }

      const field = el.dataset.field;
      if (!field) return;
      if (field === 'tier-enabled') {
        updateTier(tier => { tier.enabled = Boolean(el.checked); });
      } else if (field === 'tier-user-selectable') {
        updateTier(tier => { tier.userSelectable = Boolean(el.checked); });
      } else if (field === 'tier-channel-type') {
        updateTier(tier => { tier.channelType = Number(el.value) || 1; });
      } else if (field === 'tier-gateway-key') {
        updateTier(tier => { tier.gatewayKeyId = el.value || null; });
      } else if (field === 'tier-remote-channel-select') {
        updateTier(tier => {
          tier.newApiChannelId = el.value ? Number(el.value) : null;
        });
      } else if (field === 'peak-enabled') {
        updateTier(tier => {
          const ps = tier.peakSchedule ? clone(tier.peakSchedule) : defaultPeakSchedule(tier.ratio);
          ps.enabled = Boolean(el.checked);
          tier.peakSchedule = ps;
        });
      } else if (field === 'sync-group-options') {
        state.draft.syncGroupOptions = Boolean(el.checked);
        render();
      } else if (field === 'auto-disable-empty') {
        state.draft.autoDisableEmpty = Boolean(el.checked);
        render();
      } else if (field === 'force-sync-key') {
        state.forceSyncKey = Boolean(el.checked);
        render();
      }
    });

    host.addEventListener('input', (event) => {
      const el = event.target;
      if (!el || !host.contains(el)) return;

      // VIP 已有行倍率编辑
      if (el.dataset.vipGroup) {
        const ug = el.dataset.vipGroup;
        const val = Number(el.value);
        if (Number.isFinite(val)) {
          updateTier(tier => {
            tier.vipRatios = { ...(tier.vipRatios || {}), [ug]: val };
          }, { rerender: false });
        }
        return;
      }

      // 外站上游字段编辑
      const extField = el.dataset.extField;
      if (extField && el.dataset.extId) {
        const extId = el.dataset.extId;
        if (extField === 'name') {
          updateExternalChannel(extId, ext => { ext.name = el.value; }, { rerender: false });
        } else if (extField === 'baseUrl') {
          updateExternalChannel(extId, ext => { ext.baseUrl = el.value; }, { rerender: false });
        } else if (extField === 'apiKey') {
          updateExternalChannel(extId, ext => {
            ext.apiKey = el.value;
            if (el.value.trim()) ext.clearApiKey = false;
          }, { rerender: false });
        } else if (extField === 'newApiChannelId') {
          updateExternalChannel(extId, ext => {
            const v = el.value.trim();
            ext.newApiChannelId = v ? Number(v) : null;
          }, { rerender: false });
        } else if (extField === 'models') {
          updateExternalChannel(extId, ext => { ext.models = parseTokenList(el.value); }, { rerender: false });
        } else if (extField === 'priority') {
          updateExternalChannel(extId, ext => { ext.priority = Number(el.value) || 0; }, { rerender: false });
        } else if (extField === 'weight') {
          updateExternalChannel(extId, ext => { ext.weight = Math.max(0, Number(el.value) || 0); }, { rerender: false });
        } else if (extField === 'paramOverride') {
          updateExternalChannel(extId, ext => { ext.paramOverride = el.value; }, { rerender: false });
        }
        return;
      }

      const field = el.dataset.field;
      if (!field) return;

      if (field === 'tier-brand') {
        updateTier(tier => { tier.brand = el.value; }, { rerender: false });
      } else if (field === 'tier-group') {
        updateTier(tier => { tier.group = el.value; }, { rerender: false });
      } else if (field === 'tier-label') {
        updateTier(tier => { tier.label = el.value; }, { rerender: false });
      } else if (field === 'tier-ratio') {
        updateTier(tier => { tier.ratio = Number(el.value); }, { rerender: false });
      } else if (field === 'tier-badge') {
        updateTier(tier => { tier.badge = el.value; }, { rerender: false });
      } else if (field === 'tier-description') {
        updateTier(tier => { tier.description = el.value; }, { rerender: false });
      } else if (field === 'tier-sort-order') {
        updateTier(tier => { tier.sortOrder = Number(el.value) || 0; }, { rerender: false });
      } else if (field === 'tier-channel-name') {
        updateTier(tier => { tier.channelName = el.value; }, { rerender: false });
      } else if (field === 'tier-remote-channel-id') {
        updateTier(tier => {
          const v = el.value.trim();
          tier.newApiChannelId = v ? Number(v) : null;
        }, { rerender: false });
      } else if (field === 'tier-includes') {
        updateTier(tier => { tier.modelIncludes = parseTokenList(el.value); }, { rerender: false });
      } else if (field === 'tier-excludes') {
        updateTier(tier => { tier.modelExcludes = parseTokenList(el.value); }, { rerender: false });
      } else if (field === 'tier-pinned') {
        updateTier(tier => { tier.pinnedModels = parseTokenList(el.value); }, { rerender: false });
      } else if (field === 'pending-vip-group') {
        state.pendingVipGroup = el.value;
      } else if (field === 'pending-vip-ratio') {
        state.pendingVipRatio = el.value;
      } else if (field === 'peak-start') {
        updateTier(tier => {
          const ps = tier.peakSchedule || defaultPeakSchedule(tier.ratio);
          ps.offPeakStart = el.value;
          tier.peakSchedule = ps;
        }, { rerender: false });
      } else if (field === 'peak-end') {
        updateTier(tier => {
          const ps = tier.peakSchedule || defaultPeakSchedule(tier.ratio);
          ps.offPeakEnd = el.value;
          tier.peakSchedule = ps;
        }, { rerender: false });
      } else if (field === 'peak-ratio') {
        updateTier(tier => {
          const ps = tier.peakSchedule || defaultPeakSchedule(tier.ratio);
          ps.offPeakRatio = Number(el.value);
          tier.peakSchedule = ps;
        }, { rerender: false });
      } else if (field === 'peak-utc') {
        updateTier(tier => {
          const ps = tier.peakSchedule || defaultPeakSchedule(tier.ratio);
          ps.utcOffsetHours = Number(el.value) || 0;
          tier.peakSchedule = ps;
        }, { rerender: false });
      } else if (field === 'conn-base-url') {
        state.draft.baseUrl = el.value;
        syncTopSaveButtons();
      } else if (field === 'conn-gateway-url') {
        state.draft.gatewayBaseUrl = el.value;
        syncTopSaveButtons();
      } else if (field === 'conn-admin-token') {
        state.pendingAdminToken = el.value;
        if (el.value.trim()) state.clearAdminToken = false;
        syncTopSaveButtons();
      } else if (field === 'conn-admin-user-id') {
        state.draft.adminUserId = el.value;
        syncTopSaveButtons();
      }
    });
  }

  function topbarChips() {
    const tiers = state.saved.tiers || [];
    const active = tiers.filter(x => x.enabled).length;
    const connected = Boolean(state.saved.baseUrl && state.saved.hasAdminToken);
    return [
      {
        text: t('发布分组 · {a}/{t} 上架', { a: active, t: tiers.length }),
        kind: active > 0 ? 'ok' : '',
      },
      {
        text: connected ? t('New API 已连接配置') : t('New API 待配置'),
        kind: connected ? 'ok' : 'warn',
      },
    ];
  }

  window.wbPublishPanel = {
    ensureHost,
    leave,
    load: async () => {
      ensureHost();
      await loadAll();
      if (state.view === 'sync') {
        void runDiff();
      }
    },
    topbarChips,
  };
})();
