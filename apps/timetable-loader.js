async function loadTimetableData(kind) {
  const sources = {
    bus: { globalName: 'BUS_TIMETABLE_DATA', version: '20260423' },
    shinkansen: { globalName: 'SHINKANSEN_TIMETABLE_DATA', version: '20260314' }
  };
  const { globalName, version } = sources[kind];
  if (window[globalName]) return window[globalName];

  const paths = ['../../', '../', './', ''].map((prefix) =>
    `${prefix}data/${kind}/timetable-data.js`
  );
  const versioned = paths.map((path) => `${path}?v=${version}`);
  const candidates = window.location.protocol === 'file:'
    ? [...paths, ...versioned]
    : [...versioned, ...paths];

  for (const src of candidates) {
    const data = await new Promise((resolve) => {
      const script = document.createElement('script');
      script.src = src;
      script.onload = () => resolve(window[globalName]);
      script.onerror = () => resolve(undefined);
      document.head.appendChild(script);
    });
    if (data) return data;
  }

  throw new Error(`Could not load ${kind} timetable data from: ${candidates.join(', ')}`);
}
