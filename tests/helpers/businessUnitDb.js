export function businessUnitDb(seed = {}) {
  let rows = new Map(Object.entries(structuredClone(seed))), chain = Promise.resolve();
  const getValue = (obj, field) => field.split('.').reduce((value, key) => value?.[key], obj);
  const patch = (map, path, data) => {
    const row = structuredClone(map.get(path) || {});
    for (const [field, value] of Object.entries(structuredClone(data))) {
      const keys = field.split('.'); let at = row;
      for (const key of keys.slice(0, -1)) at = at[key] ||= {};
      at[keys.at(-1)] = value;
    }
    map.set(path, row);
  };
  const snapshot = (map, path) => ({ id: path.split('/').at(-1), ref: doc(path), exists: map.has(path), data: () => structuredClone(map.get(path)) });
  const doc = path => ({ path, id: path.split('/').at(-1), collection: name => collection(`${path}/${name}`), get: async () => snapshot(rows, path),
    set: async (data, options) => options?.merge ? patch(rows, path, data) : rows.set(path, structuredClone(data)), update: async data => patch(rows, path, data), delete: async () => rows.delete(path) });
  const collection = (path, conditions = [], order, max = Infinity) => {
    const query = { doc: id => doc(`${path}/${id}`), where: (field, op, value) => collection(path, [...conditions, [field, op, value]], order, max), orderBy: field => collection(path, conditions, field, max), limit: count => collection(path, conditions, order, count),
      get: async () => {
        let results = [...rows].filter(([key]) => key.startsWith(`${path}/`) && key.split('/').length === path.split('/').length + 1)
          .filter(([, row]) => conditions.every(([field, op, value]) => op === '<=' ? getValue(row, field) <= value : getValue(row, field) === value));
        if (order) results.sort((a, b) => getValue(a[1], order) - getValue(b[1], order));
        return { docs: results.slice(0, max).map(([key]) => snapshot(rows, key)) };
      } };
    return query;
  };
  return { db: { collection, runTransaction: fn => {
    const next = chain.then(async () => {
      const draft = new Map(structuredClone([...rows])); let writing = false;
      const result = await fn({ get: async ref => { if (writing) throw Error('Firestore forbids reads after writes.'); return snapshot(draft, ref.path); },
        set: (ref, data, options) => { writing = true; if (options?.merge) patch(draft, ref.path, data); else draft.set(ref.path, structuredClone(data)); },
        update: (ref, data) => { writing = true; if (!draft.has(ref.path)) throw Error(`Missing ${ref.path}`); patch(draft, ref.path, data); },
        delete: ref => { writing = true; draft.delete(ref.path); } });
      rows = draft; return result;
    }); chain = next.catch(() => {}); return next;
  } }, read: path => structuredClone(rows.get(path)), rows: () => structuredClone([...rows]) };
}
