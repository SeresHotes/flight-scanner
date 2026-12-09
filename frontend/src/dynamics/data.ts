// Динамика цен (GET /api/dynamics): ответ бэка и расчёт линий графика под фильтры.
// Бэк отдаёт историю как есть — снимки озера (моменты загрузки), рейсы и тройки
// «рейс × снимок → цена»; фильтры дёшевы и мгновенны, поэтому считаются здесь.

const API_BASE = import.meta.env.VITE_API_BASE ?? '/api'

export interface DynFlight {
  day: string
  departure_at: string
  arrival_at: string | null
  duration: number | null
  transfers: number
  airline: string | null
  flights: string[]
  chain: string[]
  via: string[]
  origin_airport: string | null
  destination_airport: string | null
  link: string | null
}

export interface DynSnapshot {
  at: string
  days: string[]
}

export interface DynResponse {
  error?: string
  // бэк ещё читает озеро: done/total файлов
  pending?: boolean
  done?: number
  total?: number
  origin: string
  origin_city: string
  destination: string
  origin_name: string
  destination_name: string
  from: string
  to: string
  history_days: number
  files: number
  files_failed: number
  seconds?: number
  snapshots: DynSnapshot[]
  flights: DynFlight[]
  // [рейс, снимок, цена, багаж: 1 включён, 0 нет, -1 неизвестно]
  obs: [number, number, number, number][]
}

export async function fetchDynamics(p: { origin: string; destination: string; from: string; to: string; history: number }): Promise<DynResponse> {
  const qs = new URLSearchParams({ origin: p.origin, destination: p.destination, from: p.from, to: p.to, history: String(p.history) })
  const res = await fetch(`${API_BASE}/dynamics?${qs}`)
  if (!res.ok) throw new Error(`HTTP ${res.status}`)
  return (await res.json()) as DynResponse
}

// ---------------------------------------------------------------- фильтры

export interface DynFilters {
  dep: [number, number] // часы вылета (местное время), 0..24
  arr: [number, number] // часы прилёта
  maxTransfers: number // -1 — любые
  baggage: boolean // только тарифы с багажом
  maxDuration: number // часы в пути, 0 — без ограничения
  airlines: string[] // пусто — все
  price: [number, number] // цена тарифа, ₽: от и до, 0 — без границы
}

export const DEFAULT_FILTERS: DynFilters = { dep: [0, 24], arr: [0, 24], maxTransfers: -1, baggage: false, maxDuration: 0, airlines: [], price: [0, 0] }

// Часы местного времени из ISO с поясом ('2026-10-30T10:15:00+03:00' → 10.25).
export function hourOf(iso: string | null | undefined): number | null {
  const m = iso?.match(/T(\d{2}):(\d{2})/)
  return m ? Number(m[1]) + Number(m[2]) / 60 : null
}

function inHours(h: number | null, [lo, hi]: [number, number]): boolean {
  if (lo <= 0 && hi >= 24) return true
  return h !== null && h >= lo && h <= hi
}

export function passes(f: DynFlight, flt: DynFilters): boolean {
  if (!inHours(hourOf(f.departure_at), flt.dep)) return false
  if (!inHours(hourOf(f.arrival_at), flt.arr)) return false
  if (flt.maxTransfers >= 0 && f.transfers > flt.maxTransfers) return false
  if (flt.maxDuration > 0 && (f.duration ?? 0) > flt.maxDuration * 60) return false
  if (flt.airlines.length && !flt.airlines.includes(f.airline ?? '')) return false
  return true
}

// Цена рейса по снимкам под фильтры багажа и цены: prices[рейс] = Map<снимок, цена>.
// Тарифы вне коридора цены отбрасываются до минимума: дешевле «от» — берём следующий
// тариф рейса, дороже «до» — в снимке рейса нет.
export function flightPrices(data: DynResponse, baggage: boolean, [pLo, pHi]: [number, number] = [0, 0]): Map<number, number>[] {
  const out: Map<number, number>[] = data.flights.map(() => new Map())
  for (const [fi, si, price, bag] of data.obs) {
    if (baggage && bag !== 1) continue
    if ((pLo > 0 && price < pLo) || (pHi > 0 && price > pHi)) continue
    const m = out[fi]
    const cur = m.get(si)
    if (cur === undefined || price < cur) m.set(si, price)
  }
  return out
}

// ---------------------------------------------------------------- линии графика

export interface Point {
  t: number // момент по оси X, мс: снимок (или день вылета — в профиле)
  v: number | null // null — снимок видел день, но подходящих билетов не было
  si: number
  fi?: number // какой рейс дал минимум
  hi?: number // верх коридора: медиана цен подходящих рейсов в снимке
  n?: number // сколько подходящих рейсов в снимке
}

export interface Series {
  id: string
  label: string
  color: string
  points: Point[]
}

// Категориальная палитра (тёмная тема), порядок фиксирован — цвет следует за сущностью.
export const PALETTE = ['#3987e5', '#d95926', '#199e70', '#c98500', '#d55181', '#9085e9', '#e66767', '#008300']

// Цвет i-й из n упорядоченных сущностей (дни вылета, даты «на момент»): до 8 —
// категориальная палитра, больше — одна шкала синего от тёмного к светлому.
export function orderedColor(i: number, n: number): string {
  if (n <= PALETTE.length) return PALETTE[i]
  return mix('#2f62a8', '#b9dcff', n > 1 ? i / (n - 1) : 0)
}

export function mix(a: string, b: string, t: number): string {
  const p = (h: string) => [1, 3, 5].map((i) => parseInt(h.slice(i, i + 2), 16))
  const [x, y] = [p(a), p(b)]
  return '#' + x.map((v, i) => Math.round(v + (y[i] - v) * Math.min(1, Math.max(0, t))).toString(16).padStart(2, '0')).join('')
}

// Шкала «выгодности» для календаря и тепловой карты: чем дешевле, тем ярче.
export function heatT(price: number, lo: number, hi: number): number {
  return hi > lo ? (hi - price) / (hi - lo) : 0.5
}

export function heatColor(price: number, lo: number, hi: number): string {
  const t = heatT(price, lo, hi)
  // одна шкала зелёного: тёмная (дорого) → яркая (дёшево), средняя точка — для разлёта
  return t < 0.5 ? mix('#1c2430', '#17644d', t * 2) : mix('#17644d', '#46e3ae', (t - 0.5) * 2)
}

// Текст поверх клетки тепловой шкалы: тёмный на ярком фоне.
export const heatInk = (price: number, lo: number, hi: number) => (heatT(price, lo, hi) > 0.72 ? '#0d1a14' : '#e8ecf3')

export const snapTime = (s: DynSnapshot) => Date.parse(s.at)

export function dayRange(from: string, to: string): string[] {
  const out: string[] = []
  for (let d = from; d <= to; d = addDays(d, 1)) out.push(d)
  return out
}

export function addDays(iso: string, n: number): string {
  const [y, m, d] = iso.split('-').map(Number)
  const dt = new Date(Date.UTC(y, m - 1, d + n))
  return dt.toISOString().slice(0, 10)
}

// Полночь дня вылета (UTC) — ось X профиля «по дням вылета».
export const dayTime = (iso: string) => Date.parse(iso + 'T00:00:00Z')

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b)
  const m = s.length >> 1
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2
}

// Подходящие рейсы по дням вылета.
export function flightsByDay(data: DynResponse, ok: boolean[]): Map<string, number[]> {
  const out = new Map<string, number[]>()
  data.flights.forEach((f, i) => {
    if (!ok[i]) return
    const l = out.get(f.day)
    if (l) l.push(i)
    else out.set(f.day, [i])
  })
  return out
}

// Минимум (и медиана — верх коридора) по подходящим рейсам дня на каждом снимке,
// покрывшем этот день.
export function minSeries(data: DynResponse, ok: boolean[], prices: Map<number, number>[], days: string[]): Series[] {
  const byDay = flightsByDay(data, ok)
  return days.map((day, di) => {
    const flights = byDay.get(day) ?? []
    const points: Point[] = []
    data.snapshots.forEach((s, si) => {
      if (!s.days.includes(day)) return
      let best: number | null = null
      let bestF: number | undefined
      const all: number[] = []
      for (const fi of flights) {
        const p = prices[fi].get(si)
        if (p === undefined) continue
        all.push(p)
        if (best === null || p < best) {
          best = p
          bestF = fi
        }
      }
      points.push({ t: snapTime(s), v: best, si, fi: bestF, hi: all.length ? median(all) : undefined, n: all.length })
    })
    return { id: day, label: dayLabel(day), color: orderedColor(di, days.length), points }
  })
}

// Цена выбранного рейса по снимкам, видевшим его день (нет в снимке — разрыв линии).
export function flightSeries(data: DynResponse, picked: number[], prices: Map<number, number>[], colorOf: (fi: number) => string): Series[] {
  return picked.map((fi) => {
    const f = data.flights[fi]
    const points: Point[] = []
    data.snapshots.forEach((s, si) => {
      if (!s.days.includes(f.day)) return
      points.push({ t: snapTime(s), v: prices[fi].get(si) ?? null, si, fi })
    })
    const label = data.from === data.to ? flightTitle(f) : `${dayLabel(f.day)} · ${flightTitle(f)}`
    return { id: String(fi), label, color: colorOf(fi), points }
  })
}

// Последняя известная цена серии на момент t (снимки не позже t).
export function asOf(s: Series, t: number): Point | null {
  let best: Point | null = null
  for (const p of s.points) if (p.t <= t && (!best || p.t >= best.t)) best = p
  return best
}

// Профиль «по дням вылета»: X — день вылета, линия — как выглядели цены на дату
// (последний снимок каждого дня не позже этой даты). Даты — сегодня и назад.
export function profileSeries(daySeries: Series[], snapshots: DynSnapshot[], step = 1): Series[] {
  if (!snapshots.length) return []
  // линия на каждый (step-й) день наблюдения, считая от последнего — он всегда есть
  const days = obsDays(snapshots)
  const picked = days.filter((_, i) => (days.length - 1 - i) % step === 0)
  const today = localDay(Date.now())
  const lines = picked.map((day) => {
    // только дни вылета, которые в этот день действительно смотрели (последний снимок
    // дня); не смотрели — точки нет, цена с прошлых дней не переносится
    const points: Point[] = []
    for (const s of daySeries) {
      let p: Point | null = null
      for (const q of s.points) if (localDay(q.t) === day && (!p || q.t >= p.t)) p = q
      if (p) points.push({ t: dayTime(s.id), v: p.v, si: p.si, fi: p.fi })
    }
    return { day, points }
  })
  const kept = lines.filter((l) => l.points.some((p) => p.v !== null))
  return kept.map(({ day, points }, i) => {
    const last = i === kept.length - 1
    const back = Math.round((dayTime(today) - dayTime(day)) / 86400e3)
    const ago = back === 0 ? 'сегодня' : back === 1 ? 'вчера' : `${back} ${plural(back, 'день', 'дня', 'дней')} назад`
    // старые — тусклые, свежие — светлее, последний день — акцентный
    const color = last ? PALETTE[0] : mix('#3a4256', '#aab6d0', kept.length > 1 ? i / (kept.length - 1) : 1)
    return { id: `asof-${day}`, label: `${dayLabel(day)} (${ago})`, color, points }
  })
}

// В процентах от первой известной цены серии.
export function toPct(series: Series[]): Series[] {
  return series.map((s) => {
    const base = s.points.find((p) => p.v !== null)?.v
    if (!base) return { ...s, points: s.points.map((p) => ({ ...p, v: null, hi: undefined })) }
    const f = (v: number) => (v / base - 1) * 100
    return { ...s, points: s.points.map((p) => ({ ...p, v: p.v === null ? null : f(p.v), hi: p.hi === undefined ? undefined : f(p.hi) })) }
  })
}

// Клетки таблицы: на конец интервала наблюдения — последняя известная цена линии.
// `seen` — был ли в этом интервале снимок этой линии; иначе цена перенесена с прошлого.
export interface HeatCell {
  v: number | null
  seen: boolean
  fi?: number // рейс, давший цену
}

export function localDay(t: number): string {
  const d = new Date(t)
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`
}

function localDayStart(day: string): number {
  const [y, m, d] = day.split('-').map(Number)
  return new Date(y, m - 1, d).getTime()
}

function localDayEnd(day: string): number {
  const [y, m, d] = day.split('-').map(Number)
  return new Date(y, m - 1, d + 1).getTime() - 1
}

// Местные дни наблюдения от первого до последнего снимка.
export function obsDays(snapshots: DynSnapshot[]): string[] {
  if (!snapshots.length) return []
  const out: string[] = []
  const ts = snapshots.map(snapTime)
  const last = localDay(Math.max(...ts))
  for (let d = localDay(Math.min(...ts)); d <= last; d = addDays(d, 1)) out.push(d)
  return out
}

// Моменты наблюдения: файлы одного прохода коллектора (окна дней вылета лежат в разных
// файлах и пишутся с разницей в секунды-минуты) — один момент. [начало, конец] по снимкам.
export const MOMENT_GAP = 30 * 60e3

export function moments(snapshots: DynSnapshot[]): [number, number][] {
  const ts = snapshots.map(snapTime).sort((a, b) => a - b)
  const out: [number, number][] = []
  for (const t of ts) {
    const last = out[out.length - 1]
    if (last && t - last[1] <= MOMENT_GAP) last[1] = t
    else out.push([t, t])
  }
  return out
}

// Шаг таблицы: день, 6 или 3 часа, каждый момент наблюдения.
export type Grain = 'day' | '6h' | '3h' | 'snap'
export const GRAINS: [Grain, string][] = [
  ['day', 'по дням'],
  ['6h', 'по 6 ч'],
  ['3h', 'по 3 ч'],
  ['snap', 'каждый снимок'],
]

export interface Bucket {
  start: number
  end: number // цена в клетке — на этот момент
  label: string
}

const hh = (t: number) => String(new Date(t).getHours()).padStart(2, '0')
const hhmm = (t: number) => `${hh(t)}:${String(new Date(t).getMinutes()).padStart(2, '0')}`

export function obsBuckets(snapshots: DynSnapshot[], grain: Grain): Bucket[] {
  if (!snapshots.length) return []
  if (grain === 'day') return obsDays(snapshots).map((d) => ({ start: localDayStart(d), end: localDayEnd(d), label: dayLabel(d) }))
  if (grain === 'snap') return moments(snapshots).map(([a, b]) => ({ start: a, end: b, label: `${dayLabel(localDay(a))} ${hhmm(a)}` }))
  const h = grain === '6h' ? 6 : 3
  const out: Bucket[] = []
  for (const d of obsDays(snapshots)) {
    const [y, m, dd] = d.split('-').map(Number)
    for (let k = 0; k < 24; k += h) {
      const start = new Date(y, m - 1, dd, k).getTime()
      const end = new Date(y, m - 1, dd, k + h).getTime() - 1
      out.push({ start, end, label: `${dayLabel(d)} ${String(k).padStart(2, '0')}–${String(k + h).padStart(2, '0')}` })
    }
  }
  return out
}

// Шаг таблицы по умолчанию: снимков в среднем меньше 1,5 в день — по дням; иначе чем
// короче история, тем мельче.
export function autoGrain(snapshots: DynSnapshot[]): Grain {
  const n = moments(snapshots).length
  const days = obsDays(snapshots).length
  if (n < 2 || n / Math.max(1, days) < 1.5) return 'day'
  if (days <= 7) return 'snap'
  if (days <= 21) return '6h'
  return 'day'
}

// rows[линия][интервал]
export function heatMatrix(daySeries: Series[], snapshots: DynSnapshot[], grain: Grain = 'day'): { cols: Bucket[]; rows: HeatCell[][] } {
  const cols = obsBuckets(snapshots, grain)
  const rows = daySeries.map((s) =>
    cols.map((c) => {
      const p = asOf(s, c.end)
      return { v: p ? p.v : null, seen: s.points.some((q) => q.t >= c.start && q.t <= c.end), fi: p?.fi }
    }),
  )
  return { cols, rows }
}

// ---------------------------------------------------------------- изменения

// Цены в снимках дрожат на рубли-десятки рублей (пересчёт валют): сдвиг меньше NOISE
// от цены изменением не считается — ни в ленте, ни в таблице, ни в тепловой карте.
export const NOISE = 0.005

export function same(a: number | null | undefined, b: number | null | undefined): boolean {
  if (a === null || a === undefined || b === null || b === undefined) return (a ?? null) === (b ?? null)
  return Math.abs(a - b) <= NOISE * Math.max(a, b)
}

// Изменение цены линии между соседними снимками (null — подходящих билетов не стало / не было).
export interface Change {
  t: number
  prevT: number
  s: Series
  from: number | null
  to: number | null
  fi?: number
  prevFi?: number
}

export function changes(series: Series[]): Change[] {
  const out: Change[] = []
  for (const s of series) {
    const pts = [...s.points].sort((a, b) => a.t - b.t)
    // сравниваем с ценой последнего изменения, чтобы мелкая дрожь не копилась незаметно
    let ref = pts[0]
    for (const b of pts.slice(1)) {
      if (same(ref.v, b.v)) continue
      out.push({ t: b.t, prevT: ref.t, s, from: ref.v, to: b.v, fi: b.fi, prevFi: ref.fi })
      ref = b
    }
  }
  return out.sort((a, b) => b.t - a.t)
}

// Отрезки линии во времени: цена держится от снимка до следующего снимка с другой ценой
// (сдвиг больше NOISE от первой цены отрезка; последний — до `end`). v — последняя цена
// отрезка, prev — цена предыдущего.
export interface Seg {
  t0: number
  t1: number
  v: number | null
  base: number | null // первая цена отрезка: с ней сравниваются следующие
  prev: number | null | undefined // undefined — отрезок первый
  fi?: number
  n: number // сколько снимков подтвердили цену
}

export function segments(s: Series, end: number): Seg[] {
  const pts = [...s.points].sort((a, b) => a.t - b.t)
  const out: Seg[] = []
  for (const p of pts) {
    const last = out[out.length - 1]
    if (last && same(last.base, p.v)) {
      last.n++
      last.v = p.v
      last.fi = p.fi
      continue
    }
    if (last) last.t1 = p.t
    out.push({ t0: p.t, t1: end, v: p.v, base: p.v, prev: last ? last.v : undefined, fi: p.fi, n: 1 })
  }
  if (out.length) out[out.length - 1].t1 = Math.max(end, out[out.length - 1].t0)
  return out
}

// Цвет изменения: дешевле — зелёный, дороже — красный, ярче — сильнее (до ±10%).
export function changeColor(from: number | null | undefined, to: number | null): string {
  if (from === undefined || from === null || to === null || same(from, to)) return '#232a37'
  const r = Math.min(1, Math.abs(to / from - 1) / 0.1)
  const t = 0.35 + 0.65 * r
  return to < from ? mix('#232a37', '#2fd39a', t) : mix('#232a37', '#f0614f', t)
}

// ---------------------------------------------------------------- ось времени

// Подписи оси времени: часы (1–12 ч), если помещаются не теснее minPx, иначе дни.
// В полночь — дата (major).
export function timeTicks(t0: number, t1: number, px: number, minPx: number): { t: number; label: string; major: boolean }[] {
  const span = t1 - t0
  if (span <= 0 || px <= 0) return []
  const need = (minPx * span) / px
  const H = 3600e3
  const hstep = [1, 2, 3, 6, 12].find((h) => h * H >= need)
  const out: { t: number; label: string; major: boolean }[] = []
  if (hstep) {
    const d = new Date(t0)
    d.setMinutes(0, 0, 0)
    for (let t = d.getTime(); t <= t1; t += H) {
      const h = new Date(t).getHours()
      if (t < t0 || h % hstep) continue
      out.push({ t, label: h === 0 ? snapLabel(t, false) : `${hh(t)}:00`, major: h === 0 })
    }
    return out
  }
  const every = Math.max(1, Math.ceil(need / (24 * H)))
  const d = new Date(t0)
  for (let i = 1; ; i++) {
    const t = new Date(d.getFullYear(), d.getMonth(), d.getDate() + i).getTime()
    if (t > t1) break
    if ((i - 1) % every === 0) out.push({ t, label: snapLabel(t, false), major: true })
  }
  return out
}

// «3 ч назад», «вчера», «5 дн. назад».
export function ago(t: number, now = Date.now()): string {
  const m = Math.round((now - t) / 60e3)
  if (m < 60) return m <= 1 ? 'только что' : `${m} мин назад`
  const h = Math.round(m / 60)
  if (h < 24) return `${h} ч назад`
  const d = Math.round(h / 24)
  return d === 1 ? 'вчера' : `${d} дн. назад`
}

// ---------------------------------------------------------------- подписи

const WD = ['вс', 'пн', 'вт', 'ср', 'чт', 'пт', 'сб']
const MON = ['янв', 'фев', 'мар', 'апр', 'мая', 'июн', 'июл', 'авг', 'сен', 'окт', 'ноя', 'дек']

export function dayLabel(iso: string): string {
  const [y, m, d] = iso.slice(0, 10).split('-').map(Number)
  const dt = new Date(y, m - 1, d)
  return `${d} ${MON[m - 1]}, ${WD[dt.getDay()]}`
}

export function clock(iso: string | null | undefined): string {
  const m = iso?.match(/T(\d{2}:\d{2})/)
  return m ? m[1] : '—'
}

// +1, если прилёт на следующий день (по местным датам).
export function dayShift(dep: string, arr: string | null): number {
  if (!arr) return 0
  const a = Date.UTC(+arr.slice(0, 4), +arr.slice(5, 7) - 1, +arr.slice(8, 10))
  const d = Date.UTC(+dep.slice(0, 4), +dep.slice(5, 7) - 1, +dep.slice(8, 10))
  return Math.round((a - d) / 86400000)
}

export function flightTitle(f: DynFlight): string {
  const shift = dayShift(f.departure_at, f.arrival_at)
  return `${clock(f.departure_at)}→${clock(f.arrival_at)}${shift > 0 ? ` +${shift}` : ''} · ${f.flights.join(' + ')}`
}

// Момент снимка: '30 сен 14:05' (местное время браузера).
export function snapLabel(t: number, withTime = true): string {
  const d = new Date(t)
  const base = `${d.getDate()} ${MON[d.getMonth()]}`
  return withTime ? `${base} ${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}` : base
}

export const money = (n: number) => Math.round(n).toLocaleString('ru-RU') + ' ₽'

export const pct = (n: number) => `${n > 0 ? '+' : n < 0 ? '−' : ''}${Math.abs(n).toFixed(Math.abs(n) < 10 ? 1 : 0)}%`

export function plural(n: number, one: string, few: string, many: string): string {
  const m10 = n % 10
  const m100 = n % 100
  if (m10 === 1 && m100 !== 11) return one
  if (m10 >= 2 && m10 <= 4 && (m100 < 10 || m100 >= 20)) return few
  return many
}

export function hoursLabel([lo, hi]: [number, number]): string {
  const h = (x: number) => `${String(Math.floor(x)).padStart(2, '0')}:${x % 1 ? '30' : '00'}`
  return lo <= 0 && hi >= 24 ? 'любое' : `${h(lo)}–${hi >= 24 ? '24:00' : h(hi)}`
}
