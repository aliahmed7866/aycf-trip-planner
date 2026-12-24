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
    document.querySelector('meta[name="theme-color"]').content = night ? '#182b25' : '#fffdf7';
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
  function showLandscape(value) {
    // Resolve the stored name against the bundled artwork only.
    const option = Array.from(picker.options).find(item => item.value === value) || picker.options[0];
    picker.value = option.value;
    picture.alt = option.dataset.description;
    if (picture.getAttribute('src') !== option.dataset.art) picture.src = option.dataset.art;
  }
  let saved;
  try { saved = localStorage.getItem('aycf.scene'); } catch { /* Default landscape. */ }
  showLandscape(saved);
  picker.closest('label').hidden = false;
  picker.addEventListener('change', () => {
    showLandscape(picker.value);
    remember('aycf.scene', picker.value);
  });
})();
