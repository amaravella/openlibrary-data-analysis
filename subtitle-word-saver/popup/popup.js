/** Попап: список сохранённых слов, экспорт в файл, отправка в Telegram. */

let allWords = [];

const listEl = document.getElementById('list');
const emptyEl = document.getElementById('empty');
const countEl = document.getElementById('count');
const searchEl = document.getElementById('search');
const statusEl = document.getElementById('status');

init();

async function init() {
  const { words = [] } = await chrome.storage.local.get('words');
  allWords = words;
  render();

  searchEl.addEventListener('input', render);
  document.getElementById('openSettings').addEventListener('click', () => {
    chrome.runtime.openOptionsPage();
  });
  document.getElementById('exportJson').addEventListener('click', () => exportFile('json'));
  document.getElementById('exportCsv').addEventListener('click', () => exportFile('csv'));
  document.getElementById('exportTxt').addEventListener('click', () => exportFile('txt'));
  document.getElementById('sendTelegram').addEventListener('click', sendAllToTelegram);
  document.getElementById('clearAll').addEventListener('click', clearAll);
}

function filteredWords() {
  const q = searchEl.value.trim().toLowerCase();
  if (!q) return allWords;
  return allWords.filter(
    (w) =>
      w.word.toLowerCase().includes(q) ||
      (w.translation || '').toLowerCase().includes(q)
  );
}

function render() {
  const words = filteredWords();
  countEl.textContent = allWords.length ? `(${allWords.length})` : '';
  listEl.innerHTML = '';
  emptyEl.hidden = allWords.length > 0;

  for (const w of words) {
    const item = document.createElement('div');
    item.className = 'item';

    const head = document.createElement('div');
    head.className = 'item-head';

    const main = document.createElement('div');
    main.className = 'item-main';
    const wordEl = document.createElement('span');
    wordEl.className = 'item-word';
    wordEl.textContent = w.word;
    const trEl = document.createElement('span');
    trEl.className = 'item-tr';
    trEl.textContent = w.translation || '—';
    main.append(wordEl, ' — ', trEl);

    const del = document.createElement('button');
    del.className = 'item-del';
    del.title = 'Удалить';
    del.textContent = '✕';
    del.addEventListener('click', async (e) => {
      e.stopPropagation();
      allWords = allWords.filter((x) => x.id !== w.id);
      await chrome.storage.local.set({ words: allWords });
      render();
    });

    head.append(main, del);
    item.appendChild(head);

    const details = document.createElement('div');
    details.className = 'item-details';
    details.hidden = true;

    if (w.alternatives && w.alternatives.length) {
      details.appendChild(detailRow('Ещё варианты', w.alternatives.join(', ')));
    }
    if (w.context) {
      details.appendChild(detailRow('Контекст', w.context));
      if (w.contextTranslation) {
        details.appendChild(detailRow('', '↳ ' + w.contextTranslation));
      }
    }
    if (w.examples && w.examples.length) {
      const exTitle = document.createElement('div');
      exTitle.className = 'detail-label';
      exTitle.textContent = 'Примеры:';
      details.appendChild(exTitle);
      w.examples.forEach((ex, i) => {
        const exEl = document.createElement('div');
        exEl.className = 'example';
        exEl.textContent = `${i + 1}. ${ex.text}`;
        details.appendChild(exEl);
        if (ex.translation) {
          const exTr = document.createElement('div');
          exTr.className = 'example-tr';
          exTr.textContent = '↳ ' + ex.translation;
          details.appendChild(exTr);
        }
      });
    }
    const meta = document.createElement('div');
    meta.className = 'item-meta';
    const date = new Date(w.savedAt).toLocaleString();
    meta.textContent = `${w.sourceLang} → ${w.targetLang} · ${date}` +
      (w.pageTitle ? ` · ${w.pageTitle}` : '');
    details.appendChild(meta);

    item.appendChild(details);
    head.addEventListener('click', () => {
      details.hidden = !details.hidden;
    });

    listEl.appendChild(item);
  }
}

function detailRow(label, value) {
  const row = document.createElement('div');
  row.className = 'detail-row';
  if (label) {
    const l = document.createElement('span');
    l.className = 'detail-label';
    l.textContent = label + ': ';
    row.appendChild(l);
  }
  row.appendChild(document.createTextNode(value));
  return row;
}

/* ------------------------------ Экспорт ------------------------------ */

function exportFile(format) {
  if (!allWords.length) {
    showStatus('Список пуст — нечего экспортировать.', true);
    return;
  }
  let content = '';
  let mime = 'text/plain;charset=utf-8';
  if (format === 'json') {
    content = JSON.stringify(allWords, null, 2);
    mime = 'application/json;charset=utf-8';
  } else if (format === 'csv') {
    content = toCsv(allWords);
    mime = 'text/csv;charset=utf-8';
  } else {
    content = toTxt(allWords);
  }
  const blob = new Blob(['﻿' + content], { type: mime });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = 'saved_words.' + format;
  a.click();
  URL.revokeObjectURL(a.href);
  showStatus('Файл сохранён в загрузки.');
}

function csvEscape(v) {
  const s = v == null ? '' : String(v);
  return /[",\n]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
}

function toCsv(words) {
  const header = [
    'word', 'translation', 'alternatives', 'source_lang', 'target_lang',
    'context', 'example_1', 'example_1_translation',
    'example_2', 'example_2_translation',
    'example_3', 'example_3_translation',
    'page_title', 'url', 'saved_at'
  ];
  const rows = [header.join(',')];
  for (const w of words) {
    const ex = w.examples || [];
    rows.push(
      [
        w.word, w.translation, (w.alternatives || []).join('; '),
        w.sourceLang, w.targetLang, w.context,
        ex[0] && ex[0].text, ex[0] && ex[0].translation,
        ex[1] && ex[1].text, ex[1] && ex[1].translation,
        ex[2] && ex[2].text, ex[2] && ex[2].translation,
        w.pageTitle, w.url, w.savedAt
      ]
        .map(csvEscape)
        .join(',')
    );
  }
  return rows.join('\n');
}

function toTxt(words) {
  return words
    .map((w) => {
      const lines = [`${w.word} — ${w.translation}`];
      if (w.alternatives && w.alternatives.length) {
        lines.push(`  Ещё варианты: ${w.alternatives.join(', ')}`);
      }
      if (w.context) lines.push(`  Контекст: ${w.context}`);
      (w.examples || []).forEach((ex, i) => {
        lines.push(`  ${i + 1}. ${ex.text}`);
        if (ex.translation) lines.push(`     ↳ ${ex.translation}`);
      });
      return lines.join('\n');
    })
    .join('\n\n');
}

/* ------------------------------ Telegram / очистка ------------------------------ */

async function sendAllToTelegram() {
  const btn = document.getElementById('sendTelegram');
  btn.disabled = true;
  showStatus('Отправляю…');
  const resp = await chrome.runtime.sendMessage({ type: 'TG_SEND_ALL' });
  btn.disabled = false;
  if (resp && resp.ok) {
    showStatus(`Отправлено: ${resp.words} слов (${resp.messages} сообщ.).`);
  } else {
    showStatus((resp && resp.error) || 'Ошибка отправки.', true);
  }
}

async function clearAll() {
  if (!allWords.length) return;
  if (!confirm(`Удалить все ${allWords.length} слов? Это действие нельзя отменить.`)) return;
  allWords = [];
  await chrome.storage.local.set({ words: [] });
  render();
  showStatus('Список очищен.');
}

let statusTimer = null;
function showStatus(text, isError = false) {
  statusEl.textContent = text;
  statusEl.classList.toggle('error', isError);
  clearTimeout(statusTimer);
  statusTimer = setTimeout(() => (statusEl.textContent = ''), 4000);
}
