/**
 * Subtitle Word Saver — контент-скрипт.
 * Ловит клики по словам внутри субтитров, показывает карточку
 * с переводом и кнопкой «Сохранить».
 */

(() => {
  'use strict';

  const SUBTITLE_SELECTORS = [
    // YouTube
    '.ytp-caption-segment',
    '.caption-window',
    // Netflix
    '.player-timedtext',
    '.player-timedtext-text-container',
    // Vimeo
    '.vp-captions',
    // video.js (Coursera, Udemy и др.)
    '.vjs-text-track-display',
    // Общие случаи: классы, содержащие caption/subtitle/timedtext
    '[class*="captions-display"]',
    '[class*="caption-line"]',
    '[class*="subtitle"]',
    '[class*="timedtext"]'
  ];
  const SUBTITLE_SELECTOR = SUBTITLE_SELECTORS.join(',');

  let settings = { pauseOnHover: true, targetLang: 'ru' };
  let bubble = null;
  let pausedVideo = null;

  chrome.runtime.sendMessage({ type: 'GET_SETTINGS' }, (resp) => {
    if (resp && resp.ok) settings = { ...settings, ...resp.settings };
  });
  chrome.storage.onChanged.addListener((changes, area) => {
    if (area === 'local' && changes.settings) {
      settings = { ...settings, ...(changes.settings.newValue || {}) };
    }
  });

  /* ----------------------- Определение слова под курсором ----------------------- */

  const WORD_CHAR = /[\p{L}\p{M}\p{Nd}'’‑-]/u;

  function wordAtPoint(x, y) {
    let range = null;
    if (document.caretRangeFromPoint) {
      range = document.caretRangeFromPoint(x, y);
    } else if (document.caretPositionFromPoint) {
      const pos = document.caretPositionFromPoint(x, y);
      if (pos) {
        range = document.createRange();
        range.setStart(pos.offsetNode, pos.offset);
      }
    }
    if (!range || range.startContainer.nodeType !== Node.TEXT_NODE) return null;
    const text = range.startContainer.textContent;
    let i = range.startOffset;
    if (i >= text.length || !WORD_CHAR.test(text[i])) {
      if (i > 0 && WORD_CHAR.test(text[i - 1])) i -= 1;
      else return null;
    }
    let start = i;
    let end = i;
    while (start > 0 && WORD_CHAR.test(text[start - 1])) start -= 1;
    while (end < text.length && WORD_CHAR.test(text[end])) end += 1;
    const word = text.slice(start, end).replace(/^['’\-‑]+|['’\-‑]+$/g, '');
    return word.length >= 1 && /\p{L}/u.test(word) ? word : null;
  }

  function subtitleLineText(el) {
    const container =
      el.closest('.caption-window') ||
      el.closest('.player-timedtext') ||
      el.closest(SUBTITLE_SELECTOR) ||
      el;
    return (container.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 300);
  }

  /* ------------------------------ Карточка (bubble) ------------------------------ */

  function hideBubble() {
    if (bubble) {
      bubble.remove();
      bubble = null;
    }
    resumeVideoIfPaused();
  }

  function showBubble(x, y, word, context) {
    hideBubble();
    bubble = document.createElement('div');
    bubble.id = 'sws-bubble';
    bubble.innerHTML = `
      <div class="sws-header">
        <span class="sws-word"></span>
        <button class="sws-close" type="button" title="Закрыть">✕</button>
      </div>
      <div class="sws-translation sws-loading">Перевожу…</div>
      <div class="sws-actions">
        <button class="sws-save" type="button">💾 Сохранить</button>
      </div>
      <div class="sws-status"></div>
    `;
    bubble.querySelector('.sws-word').textContent = word;
    document.documentElement.appendChild(bubble);

    // Позиционирование с учётом краёв экрана
    const rect = bubble.getBoundingClientRect();
    let left = Math.min(x, window.innerWidth - rect.width - 12);
    let top = y - rect.height - 14;
    if (top < 8) top = y + 18;
    bubble.style.left = Math.max(8, left) + 'px';
    bubble.style.top = Math.max(8, top) + 'px';

    bubble.querySelector('.sws-close').addEventListener('click', hideBubble);

    const translationEl = bubble.querySelector('.sws-translation');
    chrome.runtime.sendMessage({ type: 'QUICK_TRANSLATE', text: word }, (resp) => {
      if (!bubble) return;
      translationEl.classList.remove('sws-loading');
      if (resp && resp.ok) {
        translationEl.textContent = resp.translation || '—';
        if (resp.alternatives && resp.alternatives.length) {
          const alts = document.createElement('div');
          alts.className = 'sws-alts';
          alts.textContent = resp.alternatives.join(', ');
          translationEl.appendChild(alts);
        }
      } else {
        translationEl.textContent = 'Не удалось перевести';
      }
    });

    const saveBtn = bubble.querySelector('.sws-save');
    const statusEl = bubble.querySelector('.sws-status');
    saveBtn.addEventListener('click', () => {
      saveBtn.disabled = true;
      saveBtn.textContent = '⏳ Сохраняю…';
      chrome.runtime.sendMessage(
        {
          type: 'SAVE_WORD',
          payload: {
            word,
            context,
            url: location.href,
            pageTitle: document.title
          }
        },
        (resp) => {
          if (!bubble) return;
          if (resp && resp.ok) {
            const ex = (resp.entry.examples || []).length;
            saveBtn.textContent = '✓ Сохранено';
            saveBtn.classList.add('sws-saved');
            let note = ex
              ? `Примеры: ${ex} шт.`
              : 'Примеры не нашлись';
            if (resp.telegram) {
              if (resp.telegram.sent) note += ' · 📨 отправлено в Telegram';
              else if (resp.telegram.error) note += ' · ⚠️ Telegram: ' + resp.telegram.error;
            }
            statusEl.textContent = note;
            setTimeout(() => {
              if (bubble && bubble.querySelector('.sws-saved')) hideBubble();
            }, 2500);
          } else {
            saveBtn.disabled = false;
            saveBtn.textContent = '💾 Сохранить';
            statusEl.textContent =
              '⚠️ ' + ((resp && resp.error) || 'Ошибка сохранения');
          }
        }
      );
    });
  }

  /* ------------------------------ Пауза видео ------------------------------ */

  function findVideo() {
    const videos = Array.from(document.querySelectorAll('video'));
    return videos.find((v) => !v.paused) || videos[0] || null;
  }

  function pauseVideo() {
    if (pausedVideo) return;
    const video = findVideo();
    if (video && !video.paused) {
      video.pause();
      pausedVideo = video;
    }
  }

  function resumeVideoIfPaused() {
    if (pausedVideo) {
      pausedVideo.play().catch(() => {});
      pausedVideo = null;
    }
  }

  /* ------------------------------ Обработчики ------------------------------ */

  function inSubtitle(target) {
    return target && target.closest && target.closest(SUBTITLE_SELECTOR);
  }

  document.addEventListener(
    'click',
    (e) => {
      if (bubble && bubble.contains(e.target)) return;
      const sub = inSubtitle(e.target);
      if (!sub) {
        hideBubble();
        return;
      }
      e.preventDefault();
      e.stopPropagation();
      const word = wordAtPoint(e.clientX, e.clientY);
      if (!word) return;
      pauseVideo();
      showBubble(e.clientX, e.clientY, word, subtitleLineText(e.target));
    },
    true
  );

  // Не даём плееру среагировать на клики по субтитрам
  // (пауза по клику, фуллскрин по двойному клику, перетаскивание окна субтитров)
  ['dblclick', 'mousedown', 'mouseup'].forEach((type) => {
    document.addEventListener(
      type,
      (e) => {
        if (bubble && bubble.contains(e.target)) return;
        if (inSubtitle(e.target)) e.stopPropagation();
      },
      true
    );
  });

  // Пауза при наведении на субтитры — чтобы успеть кликнуть по слову
  document.addEventListener(
    'mouseover',
    (e) => {
      if (!settings.pauseOnHover) return;
      if (inSubtitle(e.target)) pauseVideo();
    },
    true
  );

  document.addEventListener(
    'mouseout',
    (e) => {
      if (!settings.pauseOnHover || bubble) return;
      if (!inSubtitle(e.target)) return;
      const to = e.relatedTarget;
      if (to && (inSubtitle(to) || (bubble && bubble.contains(to)))) return;
      resumeVideoIfPaused();
    },
    true
  );

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && bubble) hideBubble();
  });
})();
