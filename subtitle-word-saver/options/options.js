/** Страница настроек: язык перевода, поведение, Telegram. */

const DEFAULTS = {
  targetLang: 'ru',
  pauseOnHover: true,
  autoExport: false,
  tgEnabled: false,
  tgToken: '',
  tgChatId: ''
};

const els = {
  targetLang: document.getElementById('targetLang'),
  pauseOnHover: document.getElementById('pauseOnHover'),
  autoExport: document.getElementById('autoExport'),
  tgEnabled: document.getElementById('tgEnabled'),
  tgToken: document.getElementById('tgToken'),
  tgChatId: document.getElementById('tgChatId'),
  tgTest: document.getElementById('tgTest'),
  tgStatus: document.getElementById('tgStatus'),
  save: document.getElementById('save'),
  saveStatus: document.getElementById('saveStatus')
};

init();

async function init() {
  const { settings } = await chrome.storage.local.get('settings');
  const s = { ...DEFAULTS, ...(settings || {}) };
  els.targetLang.value = s.targetLang;
  els.pauseOnHover.checked = s.pauseOnHover;
  els.autoExport.checked = s.autoExport;
  els.tgEnabled.checked = s.tgEnabled;
  els.tgToken.value = s.tgToken;
  els.tgChatId.value = s.tgChatId;

  els.save.addEventListener('click', save);
  els.tgTest.addEventListener('click', testTelegram);
}

function collect() {
  return {
    targetLang: els.targetLang.value,
    pauseOnHover: els.pauseOnHover.checked,
    autoExport: els.autoExport.checked,
    tgEnabled: els.tgEnabled.checked,
    tgToken: els.tgToken.value.trim(),
    tgChatId: els.tgChatId.value.trim()
  };
}

async function save() {
  const s = collect();
  if (s.tgEnabled && (!s.tgToken || !s.tgChatId)) {
    setStatus(els.saveStatus, 'Для Telegram нужны токен и chat id.', true);
    return;
  }
  await chrome.storage.local.set({ settings: s });
  setStatus(els.saveStatus, '✓ Сохранено');
}

async function testTelegram() {
  const s = collect();
  if (!s.tgToken || !s.tgChatId) {
    setStatus(els.tgStatus, 'Заполните токен и chat id.', true);
    return;
  }
  els.tgTest.disabled = true;
  setStatus(els.tgStatus, 'Отправляю…');
  const resp = await chrome.runtime.sendMessage({
    type: 'TG_TEST',
    token: s.tgToken,
    chatId: s.tgChatId
  });
  els.tgTest.disabled = false;
  if (resp && resp.ok) {
    setStatus(els.tgStatus, '✓ Сообщение отправлено! Проверьте Telegram.');
  } else {
    setStatus(els.tgStatus, '⚠️ ' + ((resp && resp.error) || 'Ошибка'), true);
  }
}

const timers = new Map();
function setStatus(el, text, isError = false) {
  el.textContent = text;
  el.classList.toggle('error', isError);
  clearTimeout(timers.get(el));
  timers.set(el, setTimeout(() => (el.textContent = ''), 5000));
}
