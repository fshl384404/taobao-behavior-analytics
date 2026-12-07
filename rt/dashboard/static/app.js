(() => {
  const colors = {
    orange: '#df5b35',
    teal: '#16796f',
    blue: '#2f6f8f',
    ink: '#18303b',
    text: '#263b43',
    muted: '#788382',
    grid: '#e3e1d8',
    paper: '#f3f0e8'
  };

  const numberFormatter = new Intl.NumberFormat('zh-CN');

  function number(value) {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? numberFormatter.format(parsed) : '--';
  }

  function compact(value) {
    const parsed = Number(value);
    if (!Number.isFinite(parsed)) return '--';
    if (parsed >= 100000000) return `${(parsed / 100000000).toFixed(1)}亿`;
    if (parsed >= 10000) return `${(parsed / 10000).toFixed(1)}万`;
    return numberFormatter.format(parsed);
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

  function scoreClass(score) {
    if (score >= 0.7) return 'is-high';
    if (score >= 0.4) return 'is-medium';
    return 'is-low';
  }

  function priorityLabel(score) {
    if (score >= 0.7) return '高优先级';
    if (score >= 0.4) return '持续观察';
    return '低优先级';
  }

  function actionLabel(score) {
    if (score >= 0.7) return '优先发送优惠提醒';
    if (score >= 0.4) return '保留观察，补充相似商品';
    return '暂不主动触达';
  }

  async function getJson(url) {
    const response = await fetch(url, { cache: 'no-store' });
    if (!response.ok) throw new Error(`请求失败：${response.status}`);
    return response.json();
  }

  function createChart(id) {
    const node = document.getElementById(id);
    if (!node || typeof echarts === 'undefined') return null;
    return echarts.init(node, null, { renderer: 'canvas' });
  }

  function setServiceStatus(online, detail = '') {
    const node = document.getElementById('service-status');
    const error = document.getElementById('error-notice');
    if (node) {
      node.classList.toggle('is-offline', !online);
      node.innerHTML = `<i></i>${online ? '数据在线' : '等待数据'}`;
      node.title = detail;
    }
    if (online && error) error.classList.add('is-hidden');
  }

  function showError(message) {
    const notice = document.getElementById('error-notice');
    const text = document.getElementById('error-message');
    if (text) text.textContent = message || '请确认后端服务仍在运行。';
    if (notice) notice.classList.remove('is-hidden');
    setServiceStatus(false);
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

  window.App = {
    colors,
    number,
    compact,
    percent,
    escape: escapeHtml,
    scoreClass,
    priorityLabel,
    actionLabel,
    getJson,
    createChart,
    setServiceStatus,
    showError
  };

  startClock();
})();
