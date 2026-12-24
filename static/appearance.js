// The preferences are optional. The planner must also work with storage blocked.
(() => {
  const themeButton = document.getElementById('theme-button');
  const root = document.documentElement;
  function remember(key, value) {
    try { localStorage.setItem(key, value); } catch { /* Use this page only. */ }
  }
  function theme(night) {
    root.dataset.theme = night ? 'night' : 'day';
    themeButton.setAttribute('aria-pressed', String(night));
    themeButton.title = night ? 'Use day colours' : 'Use night colours';
    document.querySelector('meta[name="theme-color"]').content = getComputedStyle(root).getPropertyValue('--panel').trim();
  }
  theme(root.dataset.theme === 'night');
  themeButton.hidden = false;
  themeButton.addEventListener('click', () => {
    theme(root.dataset.theme !== 'night');
    remember('aycf.theme', root.dataset.theme);
  });

  const picker = document.getElementById('scene-picker');
  if (!picker) return;
  const picture = document.getElementById('home-landscape');
  const menu = picker.closest('label');
  const caption = document.getElementById('scene-name');
  const scenes = Array.from(picker.querySelectorAll('option[data-art]'));
  const defaultScene = scenes.find(item => item.defaultSelected) || scenes[0];
  let rollover;

  function showLandscape(value) {
    clearTimeout(rollover);
    const daily = value === 'daily';
    let option = scenes.find(item => item.value === value) || defaultScene;
    if (daily) {
      // Count calendar days in the phone's time zone, including clock changes.
      const now = new Date();
      const today = Date.UTC(now.getFullYear(), now.getMonth(), now.getDate()) / 86400000;
      option = scenes[today % scenes.length];
      const midnight = new Date(now.getFullYear(), now.getMonth(), now.getDate() + 1);
      rollover = setTimeout(() => showLandscape(picker.value), midnight - now + 100);
    }
    picker.value = daily ? 'daily' : option.value;
    menu.classList.toggle('daily', daily);
    caption.textContent = option.dataset.caption;
    picture.alt = option.dataset.description;
    if (picture.getAttribute('src') !== option.dataset.art) picture.src = option.dataset.art;
  }
  let saved;
  try { saved = localStorage.getItem('aycf.scene'); } catch { /* Default landscape. */ }
  showLandscape(saved);
  menu.hidden = false;
  picker.addEventListener('change', () => {
    showLandscape(picker.value);
    remember('aycf.scene', picker.value);
  });
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden && picker.value === 'daily') showLandscape('daily');
  });
})();
