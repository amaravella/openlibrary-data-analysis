/**
 * Subtitle Word Saver — фоновый service worker.
 * Отвечает за: перевод, поиск примеров, хранение слов,
 * автоэкспорт в файл и отправку в Telegram.
 */

const DEFAULT_SETTINGS = {
  targetLang: 'ru',
  pauseOnHover: true,
  autoExport: false,
  tgEnabled: false,
  tgToken: '',
  tgChatId: ''
};

// ISO 639-1 -> ISO 639-3 (для Tatoeba)
const ISO3 = {
  en: 'eng', ru: 'rus', de: 'deu', fr: 'fra', es: 'spa', it: 'ita',
  pt: 'por', ja: 'jpn', zh: 'cmn', 'zh-CN': 'cmn', ko: 'kor', tr: 'tur',
  pl: 'pol', nl: 'nld', uk: 'ukr', ar: 'ara', hi: 'hin', sv: 'swe',
  cs: 'ces', fi: 'fin', el: 'ell', he: 'heb', da: 'dan', no: 'nob',
  hu: 'hun', ro: 'ron', id: 'ind', vi: 'vie', th: 'tha', kk: 'kaz',
  be: 'bel', bg: 'bul', sr: 'srp', hr: 'hrv', sk: 'slk', lt: 'lit',
  lv: 'lav', et: 'est', ka: 'kat', hy: 'hye', az: 'aze'
};

const quickCache = new Map(); // "word|tl" -> результат перевода

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  handleMessage(msg, sender)
    .then(sendResponse)
    .catch((err) => sendResponse({ ok: false, error: String((err && err.message) || err) }));
  return true; // асинхронный ответ
});

async function handleMessage(msg) {
  switch (msg.type) {
    case 'QUICK_TRANSLATE':
      return quickTranslate(msg.text);
    case 'SAVE_WORD':
      return saveWord(msg.payload);
    case 'TG_TEST':
      return tgTest(msg.token, msg.chatId);
    case 'TG_SEND_ALL':
      return tgSendAll();
    case 'GET_SETTINGS':
      return { ok: true, settings: await getSettings() };
    default:
      return { ok: false, error: 'Unknown message type: ' + msg.type };
  }
}

async function getSettings() {
  const { settings } = await chrome.storage.local.get('settings');
  return { ...DEFAULT_SETTINGS, ...(settings || {}) };
}

/* ------------------------------ Перевод ------------------------------ */

async function googleTranslate(text, targetLang) {
  const url =
    'https://translate.googleapis.com/translate_a/single' +
    `?client=gtx&sl=auto&tl=${encodeURIComponent(targetLang)}` +
    `&dt=t&dt=bd&dj=1&q=${encodeURIComponent(text)}`;
  const resp = await fetch(url);
  if (!resp.ok) throw new Error('Сервис перевода недоступен (HTTP ' + resp.status + ')');
  const data = await resp.json();
  const translation = (data.sentences || [])
    .map((s) => s.trans || '')
    .join('')
    .trim();
  const alternatives = [];
  for (const d of data.dict || []) {
    for (const term of (d.terms || []).slice(0, 3)) {
      if (
        term &&
        term.toLowerCase() !== translation.toLowerCase() &&
        !alternatives.includes(term)
      ) {
        alternatives.push(term);
      }
    }
  }
  return {
    translation,
    alternatives: alternatives.slice(0, 4),
    sourceLang: data.src || 'auto'
  };
}

async function quickTranslate(text) {
  const settings = await getSettings();
  const key = text.toLowerCase() + '|' + settings.targetLang;
  if (quickCache.has(key)) return { ok: true, ...quickCache.get(key) };
  const result = await googleTranslate(text, settings.targetLang);
  if (quickCache.size > 200) quickCache.clear();
  quickCache.set(key, result);
  return { ok: true, ...result };
}

/* ------------------------------ Примеры ------------------------------ */

const EXAMPLES_LIMIT = 3;

async function getExamples(word, sourceLang, targetLang) {
  let examples = [];
  try {
    examples = await tatoebaExamples(word, sourceLang, targetLang);
  } catch (e) {
    /* Tatoeba недоступна — попробуем словарь */
  }
  if (examples.length < EXAMPLES_LIMIT && sourceLang === 'en') {
    try {
      const extra = await dictionaryExamples(word);
      for (const ex of extra) {
        if (examples.length >= EXAMPLES_LIMIT) break;
        if (!examples.some((e) => e.text.toLowerCase() === ex.text.toLowerCase())) {
          examples.push(ex);
        }
      }
    } catch (e) {
      /* нет примеров — не критично */
    }
  }
  return examples.slice(0, EXAMPLES_LIMIT);
}

async function tatoebaExamples(word, sourceLang, targetLang) {
  const from = ISO3[sourceLang];
  if (!from) return [];
  const to = ISO3[targetLang];

  const collect = async (requireTranslation) => {
    let url =
      'https://tatoeba.org/en/api_v0/search' +
      `?from=${from}&query=${encodeURIComponent(word)}&sort=relevance&limit=10`;
    if (to) {
      url += `&to=${to}`;
      if (requireTranslation) url += `&trans_filter=limit&trans_to=${to}`;
    }
    const resp = await fetch(url);
    if (!resp.ok) return [];
    const data = await resp.json();
    const out = [];
    const wordRe = new RegExp(
      '(^|[^\\p{L}])' + escapeRegExp(word) + '($|[^\\p{L}])',
      'iu'
    );
    for (const r of data.results || []) {
      if (!r.text || r.text.length > 220) continue;
      if (!wordRe.test(r.text)) continue;
      let translation = null;
      for (const group of r.translations || []) {
        for (const t of group || []) {
          if (t && t.text) {
            translation = t.text;
            break;
          }
        }
        if (translation) break;
      }
      out.push({ text: r.text.trim(), translation, source: 'tatoeba.org' });
    }
    return out;
  };

  // Сначала ищем предложения, у которых точно есть перевод на целевой язык
  let examples = await collect(true);
  if (examples.length < EXAMPLES_LIMIT) {
    const more = await collect(false);
    for (const ex of more) {
      if (examples.length >= EXAMPLES_LIMIT) break;
      if (!examples.some((e) => e.text === ex.text)) examples.push(ex);
    }
  }
  return examples.slice(0, EXAMPLES_LIMIT);
}

async function dictionaryExamples(word) {
  const resp = await fetch(
    'https://api.dictionaryapi.dev/api/v2/entries/en/' +
      encodeURIComponent(word.toLowerCase())
  );
  if (!resp.ok) return [];
  const data = await resp.json();
  const out = [];
  for (const entry of Array.isArray(data) ? data : []) {
    for (const meaning of entry.meanings || []) {
      for (const def of meaning.definitions || []) {
        if (def.example) {
          out.push({ text: def.example.trim(), translation: null, source: 'dictionaryapi.dev' });
        }
      }
    }
  }
  return out;
}

function escapeRegExp(s) {
  return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/* --------------------------- Сохранение слова --------------------------- */

async function saveWord({ word, context, url, pageTitle }) {
  const settings = await getSettings();
  const tr = await googleTranslate(word, settings.targetLang);

  let contextTranslation = null;
  if (context && context.toLowerCase() !== word.toLowerCase()) {
    try {
      contextTranslation = (await googleTranslate(context, settings.targetLang)).translation;
    } catch (e) {
      /* контекст без перевода — не критично */
    }
  }

  let examples = [];
  try {
    examples = await getExamples(word, tr.sourceLang, settings.targetLang);
  } catch (e) {
    /* примеры не нашлись */
  }

  const entry = {
    id: (crypto.randomUUID && crypto.randomUUID()) || String(Date.now()),
    word,
    translation: tr.translation,
    alternatives: tr.alternatives,
    sourceLang: tr.sourceLang,
    targetLang: settings.targetLang,
    context: context || null,
    contextTranslation,
    examples,
    url: url || null,
    pageTitle: pageTitle || null,
    savedAt: new Date().toISOString()
  };

  const { words = [] } = await chrome.storage.local.get('words');
  const existing = words.findIndex(
    (w) =>
      w.word.toLowerCase() === word.toLowerCase() && w.targetLang === settings.targetLang
  );
  if (existing >= 0) words.splice(existing, 1);
  words.unshift(entry);
  await chrome.storage.local.set({ words });

  if (settings.autoExport) {
    autoExportFile(words).catch(() => {});
  }

  const telegram = { sent: false };
  if (settings.tgEnabled && settings.tgToken && settings.tgChatId) {
    try {
      await tgSendMessage(settings.tgToken, settings.tgChatId, formatTgWord(entry));
      telegram.sent = true;
    } catch (e) {
      telegram.error = String((e && e.message) || e);
    }
  }

  return { ok: true, entry, telegram };
}

/* ---------------------------- Автоэкспорт ---------------------------- */

async function autoExportFile(words) {
  const json = JSON.stringify(words, null, 2);
  const dataUrl =
    'data:application/json;base64,' +
    btoa(unescape(encodeURIComponent(json)));
  await chrome.downloads.download({
    url: dataUrl,
    filename: 'subtitle-word-saver/saved_words.json',
    conflictAction: 'overwrite',
    saveAs: false
  });
}

/* ------------------------------ Telegram ------------------------------ */

function escapeHtml(s) {
  return String(s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function formatTgWord(entry) {
  const lines = [];
  lines.push(`📖 <b>${escapeHtml(entry.word)}</b> — <b>${escapeHtml(entry.translation)}</b>`);
  if (entry.alternatives && entry.alternatives.length) {
    lines.push(`🔁 Ещё варианты: ${escapeHtml(entry.alternatives.join(', '))}`);
  }
  lines.push(`🔤 ${escapeHtml(entry.sourceLang)} → ${escapeHtml(entry.targetLang)}`);
  if (entry.context) {
    lines.push(`💬 Контекст: <i>${escapeHtml(entry.context)}</i>`);
    if (entry.contextTranslation) {
      lines.push(`   ↳ <i>${escapeHtml(entry.contextTranslation)}</i>`);
    }
  }
  if (entry.examples && entry.examples.length) {
    lines.push('');
    lines.push('📚 <b>Примеры:</b>');
    entry.examples.forEach((ex, i) => {
      lines.push(`${i + 1}. ${escapeHtml(ex.text)}`);
      if (ex.translation) lines.push(`   ↳ ${escapeHtml(ex.translation)}`);
    });
  }
  if (entry.pageTitle) {
    lines.push('');
    lines.push(`🎬 ${escapeHtml(entry.pageTitle)}`);
  }
  return lines.join('\n');
}

async function tgSendMessage(token, chatId, html) {
  const resp = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      chat_id: chatId,
      text: html,
      parse_mode: 'HTML',
      disable_web_page_preview: true
    })
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok || !data.ok) {
    throw new Error(
      'Telegram: ' + ((data && data.description) || 'HTTP ' + resp.status)
    );
  }
  return data;
}

async function tgTest(token, chatId) {
  await tgSendMessage(
    token,
    chatId,
    '✅ <b>Subtitle Word Saver подключён!</b>\nСюда будут приходить сохранённые слова.'
  );
  return { ok: true };
}

async function tgSendAll() {
  const settings = await getSettings();
  if (!settings.tgToken || !settings.tgChatId) {
    return { ok: false, error: 'Telegram не настроен. Откройте настройки расширения.' };
  }
  const { words = [] } = await chrome.storage.local.get('words');
  if (!words.length) return { ok: false, error: 'Список слов пуст.' };

  // Telegram ограничивает сообщение 4096 символами — режем на части
  const blocks = words.map(formatTgWord);
  const chunks = [];
  let current = '📦 <b>Все сохранённые слова</b>\n';
  for (const block of blocks) {
    if ((current + '\n' + block).length > 3500) {
      chunks.push(current);
      current = block;
    } else {
      current += '\n\n' + block;
    }
  }
  if (current.trim()) chunks.push(current);

  let sent = 0;
  for (const chunk of chunks) {
    await tgSendMessage(settings.tgToken, settings.tgChatId, chunk);
    sent++;
    if (sent < chunks.length) await new Promise((r) => setTimeout(r, 400));
  }
  return { ok: true, messages: sent, words: words.length };
}
