function createTimetableScroll(headerSelector, rowSelector) {
  function listTop() {
    return document.querySelector(headerSelector)?.getBoundingClientRect().bottom ?? 0;
  }

  function getVisibleStartMinutes() {
    const rows = [...document.querySelectorAll(rowSelector)];
    if (!rows.length) return null;
    const top = listTop();
    const row = rows.find((item) => item.getBoundingClientRect().bottom > top + 1) ?? rows[0];
    return Number(row.dataset.startMinutes);
  }

  function scrollToStartMinutes(minutes) {
    if (minutes === null || minutes === undefined || Number.isNaN(minutes)) return;

    let closest;
    let minDistance = Infinity;
    for (const row of document.querySelectorAll(rowSelector)) {
      const distance = Math.abs(Number(row.dataset.startMinutes) - minutes);
      if (distance < minDistance) {
        closest = row;
        minDistance = distance;
      }
    }
    if (!closest) return;

    window.scrollTo({
      top: window.scrollY + closest.getBoundingClientRect().top - listTop(),
      behavior: 'auto'
    });
  }

  return { getVisibleStartMinutes, scrollToStartMinutes };
}
