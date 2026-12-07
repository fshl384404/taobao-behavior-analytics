(() => {
  const PALETTE = {
    pv: '#56758a',
    fav: '#9a7629',
    cart: '#b85c3b',
    buy: '#16786f',
    ink: '#141b1f',
    text: '#344349',
    muted: '#707c80',
    rule: '#d5dad6',
    surface: '#ffffff',
    danger: '#a8382d'
  };

  const BEHAVIOR_LABELS = {
    pv: '浏览',
    fav: '收藏',
    cart: '加购',
    buy: '购买'
  };

  const numberFormatter = new Intl.NumberFormat('zh-CN');
  let selectedBehavior = sessionStorage.getItem('behavior-filter') || 'pv';

  function number(value) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? numberFormatter.format(parsed) : '--';
  }

  function percent(value, digits = 2) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? `${(parsed * 100).toFixed(digits)}%` : '--';
  }

  function escapeHtml(value) {
    return String(value ?? '')
      .replaceAll('&', '&amp;')
      .replaceAll('<', '&lt;')
      .replaceAll('>', '&gt;')
      .replaceAll('"', '&quot;')
      .replaceAll("'", '&#039;');
  }

  async function getJson(url) {
    const response = await fetch(url, { cache: 'no-store' });
    if (!response.ok) {
      let message = `请求 ${url} 返回 ${response.status}`;
      try {
        const payload = await response.json();
        if (payload.error) message = payload.error;
      } catch (error) {
        // Keep the status-based message when the response is not JSON.
      }
      throw new Error(message);
    }
    return response.json();
  }

  function createChart(id) {
    const node = typeof id === 'string' ? document.getElementById(id) : id;
    return node && typeof echarts !== 'undefined' ? echarts.init(node, null, { renderer: 'canvas' }) : null;
  }

  function setConnectionState(online, detail = '') {
    const node = document.getElementById('service-status');
    const notice = document.getElementById('error-notice');
    if (node) {
      node.classList.toggle('is-error', !online);
      node.querySelector('span').textContent = online ? '数据正常' : '数据不可用';
      node.title = detail;
    }
    if (online && notice) notice.classList.add('is-hidden');
  }

  function showError(message) {
    const notice = document.getElementById('error-notice');
    const text = document.getElementById('error-message');
    if (notice) notice.classList.remove('is-hidden');
    if (text) text.textContent = message || '请检查后端服务。';
    setConnectionState(false);
  }

  function behaviorIndex(type) {
    return { pv: 1, cart: 2, fav: 3, buy: 4 }[type] || 1;
  }

  function setBehavior(type, emit = true) {
    if (!BEHAVIOR_LABELS[type]) return;
    selectedBehavior = type;
    sessionStorage.setItem('behavior-filter', type);
    document.querySelectorAll('.behavior-segment').forEach(button => {
      const active = button.dataset.behavior === type;
      button.classList.toggle('is-active', active);
      button.setAttribute('aria-pressed', active ? 'true' : 'false');
    });
    if (emit) {
      window.dispatchEvent(new CustomEvent('behaviorchange', {
        detail: { type, label: BEHAVIOR_LABELS[type], index: behaviorIndex(type) }
      }));
    }
  }

  async function hydrateBehaviorBand() {
    const band = document.getElementById('behavior-band');
    if (!band) return;
    try {
      const data = await getJson('/api/offline');
      const row = data.funnel?.[0];
      if (!row) return;
      const [total, pv, intent, buy] = row.map(Number);
      const hourly = data.hourly || [];
      const eventTotals = {
        pv: hourly.reduce((sum, item) => sum + Number(item[1] || 0), 0),
        cart: hourly.reduce((sum, item) => sum + Number(item[2] || 0), 0),
        fav: hourly.reduce((sum, item) => sum + Number(item[3] || 0), 0),
        buy: hourly.reduce((sum, item) => sum + Number(item[4] || 0), 0)
      };
      const allEvents = Object.values(eventTotals).reduce((sum, value) => sum + value, 0);
      Object.entries(eventTotals).forEach(([type, value]) => {
        const valueNode = document.getElementById(`tape-${type}`);
        const shareNode = document.getElementById(`share-${type}`);
        if (valueNode) valueNode.textContent = number(value);
        if (shareNode) shareNode.textContent = `${((value / allEvents) * 100).toFixed(2)}%`;
      });
      document.getElementById('tape-pv')?.setAttribute('title', `${number(pv)} 名用户产生浏览`);
      document.getElementById('tape-buy')?.setAttribute('title', `${number(buy)} 名用户产生购买`);
      Array.from(document.querySelectorAll('.behavior-segment')).forEach(button => {
        button.addEventListener('click', () => setBehavior(button.dataset.behavior));
      });
      setBehavior(selectedBehavior, false);
    } catch (error) {
      showError(error.message);
    }
  }

  function startClock() {
    const node = document.getElementById('local-clock');
    if (!node) return;
    const tick = () => {
      node.textContent = new Intl.DateTimeFormat('zh-CN', {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: false
      }).format(new Date());
    };
    tick();
    setInterval(tick, 1000);
  }

  async function refreshHealth() {
    try {
      const health = await getJson('/api/health');
      setConnectionState(health.status === 'ok', health.server_time);
      const updated = document.getElementById('global-updated');
      const realtimeTime = health.files?.realtime?.updated_at;
      if (updated && realtimeTime) updated.textContent = realtimeTime.slice(11);
    } catch (error) {
      showError(error.message);
    }
  }

  window.App = {
    palette: PALETTE,
    labels: BEHAVIOR_LABELS,
    behaviorIndex,
    get selectedBehavior() { return selectedBehavior; },
    number,
    percent,
    escape: escapeHtml,
    getJson,
    createChart,
    setConnectionState,
    showError,
    setBehavior
  };

  startClock();
  refreshHealth();
  hydrateBehaviorBand();
  setInterval(refreshHealth, 15000);
})();
