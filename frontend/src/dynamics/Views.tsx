import { useEffect, useMemo, useRef, useState } from 'react'
import { PriceChart, Sparkline, domains, type ChartFormat, type ChartUnit } from './PriceChart'
import {
  addDays,
  ago,
  autoGrain,
  changeColor,
  changes,
  dayLabel,
  GRAINS,
  MOMENT_GAP,
  moments,
  PALETTE,
  same,
  heatColor,
  heatInk,
  heatMatrix,
  money,
  pct,
  plural,
  profileSeries,
  segments,
  snapLabel,
  timeTicks,
  toPct,
  type Change,
  type DynSnapshot,
  type Grain,
  type Seg,
  type Series,
} from './data'

// Виды динамики по нескольким дням вылета. Все получают линии «самая низкая цена по
// дню вылета» (Series на день, id = 'YYYY-MM-DD') и рисуют их по-разному.

type ViewProps = { series: Series[]; format: ChartFormat; unit: ChartUnit }

const MON_FULL = ['Январь', 'Февраль', 'Март', 'Апрель', 'Май', 'Июнь', 'Июль', 'Август', 'Сентябрь', 'Октябрь', 'Ноябрь', 'Декабрь']
const WD = ['Пн', 'Вт', 'Ср', 'Чт', 'Пт', 'Сб', 'Вс']

const scaled = (series: Series[], unit: ChartUnit) => (unit === 'pct' ? toPct(series) : series)

// Последняя цена серии, первая и изменение.
export function summary(s: Series): { last: number | null; first: number | null; diff: number | null; min: number | null; max: number | null } {
  const vals = s.points.filter((p) => p.v !== null)
  const lastP = s.points[s.points.length - 1]
  const last = lastP && lastP.v !== null ? lastP.v : null
  const first = vals.length ? vals[0].v : null
  const vs = vals.map((p) => p.v as number)
  return {
    last,
    first,
    diff: last !== null && first !== null ? last - first : null,
    min: vs.length ? Math.min(...vs) : null,
    max: vs.length ? Math.max(...vs) : null,
  }
}

function Delta({ diff, first }: { diff: number | null; first: number | null }) {
  if (diff === null || first === null) return null
  if (diff === 0) return <span className="dyn-delta">=</span>
  return (
    <span className={`dyn-delta ${diff > 0 ? 'up' : 'down'}`}>
      {diff > 0 ? '▲' : '▼'} {pct((diff / first) * 100)}
    </span>
  )
}

// ---------------------------------------------------------------- рядом (small multiples)

export function GridView({ series, format, unit, onPick }: ViewProps & { onPick?: (id: string) => void }) {
  // в «рядом» каждая карточка подписана — цвет один на всех
  const sc = useMemo(() => scaled(series, unit).map((s) => (series.length > PALETTE.length ? { ...s, color: PALETTE[0] } : s)), [series, unit])
  // время — общее (моменты снимков совпадают по горизонтали), шкала цен — своя у каждого дня:
  // с общей один дорогой день сплющивает линии остальных
  const dom = useMemo(() => domains(sc, format), [sc, format])
  return (
    <div className="dyn-grid-view">
      {sc.map((s, i) => {
        const sm = summary(series[i])
        return (
          <div key={s.id} className="dyn-mini-card">
            <div className="dyn-mini-h" onClick={() => onPick?.(s.id)}>
              <i style={{ background: s.color }} />
              <span className="dyn-mini-t">{s.label}</span>
              <b>{sm.last !== null ? money(sm.last) : '—'}</b>
              <Delta diff={sm.diff} first={sm.first} />
            </div>
            <PriceChart series={[s]} format={format} unit={unit} mini height={130} xDomain={dom?.x} emptyText="нет билетов" />
          </div>
        )
      })}
    </div>
  )
}

// ---------------------------------------------------------------- неделя

function weekStart(iso: string): string {
  const [y, m, d] = iso.split('-').map(Number)
  const wd = (new Date(Date.UTC(y, m - 1, d)).getUTCDay() + 6) % 7
  return addDays(iso, -wd)
}

export function WeekView({ series, format, unit }: ViewProps) {
  const weeks = useMemo(() => [...new Set(series.map((s) => weekStart(s.id)))], [series])
  const [week, setWeek] = useState(0)
  const [hidden, setHidden] = useState<Set<string>>(new Set())
  const w = Math.min(week, weeks.length - 1)
  const start = weeks[w]
  const days = Array.from({ length: 7 }, (_, i) => addDays(start, i))
  // дни недели — категориальная палитра по дню недели (цвет следует за днём)
  const inWeek = series.filter((s) => days.includes(s.id)).map((s) => ({ ...s, color: PALETTE[days.indexOf(s.id)] }))
  const shown = inWeek.filter((s) => !hidden.has(s.id))
  const cheapest = Math.min(...inWeek.map((s) => summary(s).last ?? Infinity))
  return (
    <div className="dyn-week">
      {weeks.length > 1 && (
        <div className="dyn-week-nav">
          <button className="btn-ghost" disabled={w === 0} onClick={() => setWeek(w - 1)}>‹</button>
          <span>
            Неделя {dayLabel(start).split(',')[0]} – {dayLabel(addDays(start, 6)).split(',')[0]}
          </span>
          <button className="btn-ghost" disabled={w >= weeks.length - 1} onClick={() => setWeek(w + 1)}>›</button>
        </div>
      )}
      <div className="dyn-week-strip">
        {days.map((d, i) => {
          const s = inWeek.find((x) => x.id === d)
          if (!s) return <div key={d} className="dyn-week-day off"><span className="wd">{WD[i]}</span><span className="dd">{+d.slice(8)}</span></div>
          const sm = summary(s)
          const off = hidden.has(d)
          return (
            <button
              key={d}
              className={`dyn-week-day ${off ? 'muted' : ''} ${sm.last === cheapest ? 'best' : ''}`}
              onClick={() => {
                const h = new Set(hidden)
                if (h.has(d)) h.delete(d)
                else h.add(d)
                setHidden(h)
              }}
              title={off ? 'Показать на графике' : 'Скрыть с графика'}
            >
              <span className="wd"><i style={{ background: off ? 'transparent' : s.color, borderColor: s.color }} />{WD[i]}</span>
              <span className="dd">{+d.slice(8)}</span>
              <b>{sm.last !== null ? money(sm.last) : '—'}</b>
              <Delta diff={sm.diff} first={sm.first} />
            </button>
          )
        })}
      </div>
      <PriceChart series={scaled(shown, unit)} format={format} unit={unit} emptyText="Все дни скрыты или без билетов." />
    </div>
  )
}

// ---------------------------------------------------------------- календарь

export function CalendarView({ series, onPick, picked }: { series: Series[]; onPick?: (id: string) => void; picked?: string | null }) {
  const byDay = useMemo(() => new Map(series.map((s) => [s.id, s])), [series])
  const lasts = series.map((s) => summary(s).last).filter((v): v is number => v !== null)
  const [lo, hi] = [Math.min(...lasts), Math.max(...lasts)]
  const months = [...new Set(series.map((s) => s.id.slice(0, 7)))]
  return (
    <div className="dyn-cal">
      <div className="dyn-cal-legend">
        Цвет — цена в последнем снимке: <span className="sw" style={{ background: heatColor(hi, lo, hi) }} /> дороже
        <span className="sw" style={{ background: heatColor((lo + hi) / 2, lo, hi) }} />
        <span className="sw" style={{ background: heatColor(lo, lo, hi) }} /> дешевле · под линией — минимум и максимум за историю
      </div>
      {months.map((ym) => {
        const [y, m] = ym.split('-').map(Number)
        // только недели, задевающие выбранные дни этого месяца
        const inMonth = series.filter((s) => s.id.startsWith(ym)).map((s) => s.id)
        const start = weekStart(inMonth[0])
        const end = addDays(weekStart(inMonth[inMonth.length - 1]), 6)
        const cells: (string | null)[] = []
        for (let d = start; d <= end; d = addDays(d, 1)) cells.push(d.startsWith(ym) ? d : null)
        return (
          <div key={ym} className="dyn-cal-month">
            <div className="dyn-cal-title">{MON_FULL[m - 1]} {y}</div>
            <div className="dyn-cal-grid">
              {WD.map((w) => <div key={w} className="dyn-cal-wd">{w}</div>)}
              {cells.map((d, i) => {
                if (!d) return <div key={i} className="dyn-cal-cell empty" />
                const s = byDay.get(d)
                if (!s) return <div key={i} className="dyn-cal-cell out"><span className="dn">{+d.slice(8)}</span></div>
                const sm = summary(s)
                const ink = sm.last !== null ? heatInk(sm.last, lo, hi) : undefined
                const val = (v: number) => (
                  <>
                    <span className="full">{money(v)}</span>
                    <span className="short">{short(v)}</span>
                  </>
                )
                return (
                  <button
                    key={i}
                    className={`dyn-cal-cell ${picked === d ? 'picked' : ''} ${sm.last === lo ? 'best' : ''}`}
                    style={sm.last !== null ? { background: heatColor(sm.last, lo, hi), color: ink } : undefined}
                    onClick={() => onPick?.(d)}
                  >
                    <span className="dn">{+d.slice(8)}</span>
                    {sm.last === lo && <span className="star" title="Дешевле всего">★</span>}
                    <span className="pr">
                      <b className="full">{sm.last !== null ? money(sm.last) : '—'}</b>
                      <b className="short">{sm.last !== null ? short(sm.last) : '—'}</b>
                      <Delta diff={sm.diff} first={sm.first} />
                    </span>
                    <Sparkline series={{ ...s, color: ink ?? '#e8ecf3' }} />
                    {sm.min !== null && sm.max !== null && sm.max > sm.min && (
                      <span className="mm">
                        <span className="mn" title="Самая низкая цена дня за историю">{val(sm.min)}</span>
                        <span className="mx" title="Самая высокая цена дня за историю">{val(sm.max)}</span>
                      </span>
                    )}
                  </button>
                )
              })}
            </div>
          </div>
        )
      })}
    </div>
  )
}

// ---------------------------------------------------------------- тепловая карта

const short = (v: number) => (v >= 100000 ? `${Math.round(v / 1000)}к` : `${(v / 1000).toFixed(1)}к`)

type HeatColor = 'price' | 'row' | 'change'
const HEAT_RANGES: [number, string][] = [
  [1, 'сутки'],
  [3, '3 дня'],
  [7, 'неделя'],
  [14, '2 недели'],
  [0, 'всё'],
]
const ROW_H = 20
const ROW_GAP = 2
const AXIS_H = 30

// Тепловая карта во времени: строка — день вылета, ось X — настоящее время наблюдения.
// Цена держится от снимка до следующего снимка с другой ценой — отрезок нужной ширины
// (частые снимки — узкие полосы, редкие — широкие). Цвет — цена или изменение к
// прошлому отрезку. Над картой — штрихи моментов, когда коллектор смотрел цены.
export function HeatmapView({ series, snapshots, flightLabel }: { series: Series[]; snapshots: DynSnapshot[]; flightLabel?: (fi: number) => string }) {
  const boxRef = useRef<HTMLDivElement>(null)
  const [w, setW] = useState(800)
  const [color, setColor] = useState<HeatColor>('price')
  const [range, setRange] = useState(0)
  const [hover, setHover] = useState<{ ri: number; t: number; x: number; y: number } | null>(null)
  useEffect(() => {
    const el = boxRef.current
    if (!el) return
    const ro = new ResizeObserver(() => setW(el.clientWidth))
    ro.observe(el)
    setW(el.clientWidth)
    return () => ro.disconnect()
  }, [])

  const now = useMemo(() => Date.now(), [series, snapshots])
  const moms = useMemo(() => moments(snapshots), [snapshots])
  const segs = useMemo(() => series.map((s) => segments(s, now)), [series, now])
  if (!moms.length || !segs.some((r) => r.some((g) => g.v !== null))) return <div className="dyn-chart-empty">Нет данных под фильтры.</div>
  const first = moms[0][0]
  const spanDays = (now - first) / 86400e3
  const t0 = range > 0 ? Math.max(first, now - range * 86400e3) : first
  const t1 = now
  const narrow = w < 560
  const LW = narrow ? 58 : 96
  const iw = Math.max(40, w - LW - 8)
  const x = (t: number) => LW + ((Math.min(t1, Math.max(t0, t)) - t0) / Math.max(1, t1 - t0)) * iw
  const H = AXIS_H + series.length * (ROW_H + ROW_GAP)
  const rowY = (ri: number) => AXIS_H + ri * (ROW_H + ROW_GAP)
  // подпись у самого правого края не помещается — без неё
  const ticks = timeTicks(t0, t1, iw, narrow ? 46 : 60).filter(({ t }) => x(t) <= LW + iw - 18)

  // шкала цены — по видимым отрезкам: общая или своя у строки
  const vis = (g: Seg) => g.t1 > t0 && g.v !== null
  const allV = segs.flat().filter(vis).map((g) => g.v as number)
  const [lo, hi] = allV.length ? [Math.min(...allV), Math.max(...allV)] : [0, 0]
  const rowRange = segs.map((r) => {
    const v = r.filter(vis).map((g) => g.v as number)
    return color === 'row' && v.length ? [Math.min(...v), Math.max(...v)] : [lo, hi]
  })
  const fill = (g: Seg, ri: number) =>
    g.v === null ? 'none' : color === 'change' ? changeColor(g.prev, g.v) : heatColor(g.v, rowRange[ri][0], rowRange[ri][1])
  const ink = (g: Seg, ri: number) => (color === 'change' || g.v === null ? '#e8ecf3' : heatInk(g.v, rowRange[ri][0], rowRange[ri][1]))
  const text = (g: Seg) => {
    if (g.v === null) return ''
    if (color !== 'change') return short(g.v)
    return g.prev === undefined || g.prev === null || same(g.prev, g.v) ? '' : pct((g.v / g.prev - 1) * 100)
  }

  function pick(e: React.MouseEvent<SVGSVGElement>) {
    const r = e.currentTarget.getBoundingClientRect()
    const mx = e.clientX - r.left
    const my = e.clientY - r.top
    const ri = Math.floor((my - AXIS_H) / (ROW_H + ROW_GAP))
    if (mx < LW || ri < 0 || ri >= series.length) return setHover(null)
    setHover({ ri, t: t0 + ((mx - LW) / iw) * (t1 - t0), x: mx, y: rowY(ri) + ROW_H })
  }
  const hs = hover ? segs[hover.ri].find((g) => g.t0 <= hover.t && hover.t < g.t1) : undefined

  return (
    <div className="dyn-heat">
      <div className="dyn-cal-legend">
        <span>
        Строка — день вылета, слева направо — время, когда смотрели: цена держится до следующего снимка с другой ценой.
        {color === 'change' ? (
          <>
            {' '}<span className="sw" style={{ background: changeColor(100, 90) }} /> подешевело{' '}
            <span className="sw" style={{ background: changeColor(100, 110) }} /> подорожало (ярче — сильнее)
          </>
        ) : (
          <>
            {' '}Ярче — дешевле
            {color === 'price' && (
              <>
                {' '}(<span className="sw" style={{ background: heatColor(lo, lo, hi) }} /> {money(lo)} …{' '}
                <span className="sw" style={{ background: heatColor(hi, lo, hi) }} /> {money(hi)})
              </>
            )}
          </>
        )}
        . Штрихи сверху — снимки; сдвиги меньше 0,5% (пересчёт валют) не делят полосу.
        </span>
      </div>
      <div className="dyn-heat-ctl">
        <span className="segbtns dyn-heat-mode">
          <button className={color === 'price' ? 'active' : ''} onClick={() => setColor('price')}>цена</button>
          <button className={color === 'row' ? 'active' : ''} onClick={() => setColor('row')} title="Своя шкала у каждого дня вылета — видно движение внутри дня">цена по строке</button>
          <button className={color === 'change' ? 'active' : ''} onClick={() => setColor('change')}>изменение</button>
        </span>
        <span className="dyn-spans">
          {HEAT_RANGES.filter(([d]) => d === 0 || d < spanDays).map(([d, l]) => (
            <button key={d} className={range === d ? 'active' : ''} onClick={() => setRange(d)}>
              {l}
            </button>
          ))}
        </span>
      </div>
      <div className="dyn-chart dyn-heat2" ref={boxRef}>
        <svg width={w} height={H} onMouseMove={pick} onClick={pick} onMouseLeave={() => setHover(null)} role="img" aria-label="Тепловая карта цен">
          {ticks.map(({ t, label, major }) => (
            <g key={t}>
              <line x1={x(t)} x2={x(t)} y1={AXIS_H - 9} y2={H} className={major ? 'dyn-heat-tick major' : 'dyn-heat-tick'} />
              <text x={x(t)} y={11} textAnchor="middle" className={major ? 'dyn-axis' : 'dyn-axis minor'}>
                {label}
              </text>
            </g>
          ))}
          {moms.filter(([, b]) => b >= t0).map(([a]) => (
            <line key={a} x1={x(a)} x2={x(a)} y1={AXIS_H - 8} y2={AXIS_H - 3} className="dyn-heat-snap" />
          ))}
          {series.map((s, ri) => (
            <g key={s.id}>
              <text x={4} y={rowY(ri) + ROW_H / 2 + 4} className="dyn-axis">
                {narrow ? s.label.split(',')[0] : s.label}
              </text>
              {segs[ri].filter((g) => g.t1 > t0).map((g) => {
                const X0 = x(g.t0)
                const W = Math.max(1, x(g.t1) - X0 - (x(g.t1) - X0 > 3 ? 1 : 0))
                const label = W >= 34 ? text(g) : ''
                return (
                  <g key={g.t0}>
                    <rect x={X0} y={rowY(ri)} width={W} height={ROW_H} rx={W > 6 ? 3 : 0} fill={fill(g, ri)} className={g.v === null ? 'dyn-heat-none' : undefined} />
                    {label && (
                      <text x={X0 + W / 2} y={rowY(ri) + ROW_H / 2 + 4} textAnchor="middle" className="dyn-heat-txt" fill={ink(g, ri)}>
                        {label}
                      </text>
                    )}
                  </g>
                )
              })}
            </g>
          ))}
          {hover && <line x1={hover.x} x2={hover.x} y1={AXIS_H - 3} y2={H} className="dyn-cross" />}
          {hover && <rect x={LW - 2} y={rowY(hover.ri) - 1} width={iw + 4} height={ROW_H + 2} className="dyn-heat-row" />}
        </svg>
        {hover && (
          <div className={`dyn-tip ${hover.x > w * 0.55 ? 'left' : ''}`} style={{ left: hover.x, top: hover.y + 6 }}>
            <div className="dyn-tip-h">Вылет {series[hover.ri].label}</div>
            {!hs ? (
              <div className="dyn-tip-row">в это время ещё не смотрели</div>
            ) : (
              <>
                <div className="dyn-tip-row">
                  <b>{hs.v === null ? 'нет билетов' : money(hs.v)}</b>
                  {hs.v !== null && hs.prev !== undefined && hs.prev !== null && !same(hs.prev, hs.v) && (
                    <span className={`dyn-delta ${hs.v > hs.prev ? 'up' : 'down'}`}>
                      {hs.v > hs.prev ? '▲' : '▼'} {money(Math.abs(hs.v - hs.prev))} ({pct((hs.v / hs.prev - 1) * 100)})
                    </span>
                  )}
                </div>
                <div className="dyn-tip-m">
                  с {snapLabel(hs.t0)} {hs.t1 >= t1 ? 'по сейчас' : `до ${snapLabel(hs.t1)}`} · {hs.n} {plural(hs.n, 'снимок', 'снимка', 'снимков')}
                </div>
                {hs.fi !== undefined && flightLabel && <div className="dyn-tip-m">{flightLabel(hs.fi)}</div>}
              </>
            )}
          </div>
        )}
      </div>
    </div>
  )
}

// ---------------------------------------------------------------- профиль по дням вылета

export function ProfileView({ series, snapshots, format, unit }: ViewProps & { snapshots: DynSnapshot[] }) {
  const [step, setStep] = useState(1)
  const prof = useMemo(() => profileSeries(series, snapshots, step), [series, snapshots, step])
  if (series.length < 2) return <div className="dyn-chart-empty">Профиль нужен для нескольких дней вылета — выберите диапазон дат.</div>
  return (
    <>
      <div className="dyn-cal-legend">
        Линия на каждый день наблюдения: старые — тусклые, свежие — светлее, <i className="sw" style={{ background: PALETTE[0] }} /> последний.
        <span className="segbtns dyn-heat-mode">
          {[1, 3, 7].map((n) => (
            <button key={n} className={step === n ? 'active' : ''} onClick={() => setStep(n)}>
              {n === 1 ? 'каждый день' : `раз в ${n} дня`.replace('раз в 7 дня', 'раз в неделю')}
            </button>
          ))}
        </span>
      </div>
      <PriceChart series={unit === 'pct' ? toPct(prof) : prof} format={format === 'band' ? 'line' : format} unit={unit} xKind="day" tipNewestFirst alwaysDots />
      <div className="dyn-note">
        Ось X — день вылета. Каждая линия — цены, увиденные в этот день наблюдения: точка есть только у дней вылета,
        которые в этот день действительно смотрели (коллектор обновляет каждый день вылета раз в 1–3 дня), линия
        соединяет только эти точки. Видно, какие дни подорожали и как сдвигался весь «профиль» цен. {prof.length}{' '}
        {plural(prof.length, 'линия', 'линии', 'линий')}.
      </div>
    </>
  )
}

// ---------------------------------------------------------------- один день

export function SingleView({ series, format, unit, day, setDay }: ViewProps & { day: string | null; setDay: (d: string) => void }) {
  const cur = series.find((s) => s.id === day) ?? series[0]
  if (!cur) return null
  const sm = summary(cur)
  return (
    <div>
      {series.length > 1 && (
        <div className="dyn-chips dyn-day-chips">
          {series.map((s) => (
            <button key={s.id} className={`dyn-chip ${s.id === cur.id ? 'active' : ''}`} onClick={() => setDay(s.id)}>
              {s.label}
            </button>
          ))}
        </div>
      )}
      <div className="dyn-single-h">
        Вылет <b>{cur.label}</b> · сейчас <b>{sm.last !== null ? money(sm.last) : '—'}</b> <Delta diff={sm.diff} first={sm.first} />
        {cur.points.length > 0 && <> · {cur.points.length} снимков, последний {snapLabel(cur.points[cur.points.length - 1].t)}</>}
      </div>
      <PriceChart series={scaled([{ ...cur, color: PALETTE[0] }], unit)} format={format} unit={unit} height={360} />
    </div>
  )
}

// ---------------------------------------------------------------- таблица

// Таблица «момент наблюдения × день вылета»: на конец каждого интервала (день, 6 или 3 ч,
// каждый снимок) — последняя известная цена (бледная — снимка в интервале не было,
// перенесена) и изменение к прошлой строке. «Только изменения» прячет строки, где ни
// одна цена не сдвинулась. Сверху вниз — от старых к новым, как на графике слева направо.
export function TableView({ series, snapshots, flightLabel }: { series: Series[]; snapshots: DynSnapshot[]; flightLabel?: (fi: number) => string }) {
  const [grain, setGrain] = useState<Grain>(() => autoGrain(snapshots))
  const [onlyChanged, setOnlyChanged] = useState(true)
  const { cols, rows } = useMemo(() => heatMatrix(series, snapshots, grain), [series, snapshots, grain])
  const [newestFirst, setNewestFirst] = useState(true)
  if (!cols.length) return <div className="dyn-chart-empty">Нет данных под фильтры.</div>
  // строки — только интервалы, когда хоть одна линия что-то видела (и что-то поменялось)
  const idx: number[] = []
  for (let ci = 0; ci < cols.length; ci++) {
    if (!rows.some((r) => r[ci].seen)) continue
    const prev = idx[idx.length - 1]
    if (onlyChanged && prev !== undefined && rows.every((r) => same(r[ci].v, r[prev].v))) continue
    idx.push(ci)
  }
  const seenN = cols.filter((_, ci) => rows.some((r) => r[ci].seen)).length
  const order = newestFirst ? [...idx].reverse() : idx
  const prevOf = (ci: number) => {
    const k = idx.indexOf(ci)
    return k > 0 ? idx[k - 1] : null
  }
  const one = series.length === 1
  return (
    <div className="dyn-table-view">
      <div className="dyn-cal-legend">
        Строка — когда смотрели цену; в клетке — последняя цена на конец интервала и изменение к предыдущей строке.
        Бледная — в этот интервал снимка не было, цена с прошлого снимка. Сдвиги меньше 0,5% (пересчёт валют) изменением
        не считаются.
      </div>
      <div className="dyn-heat-ctl">
        <span className="segbtns dyn-heat-mode">
          {GRAINS.map(([g, l]) => (
            <button key={g} className={grain === g ? 'active' : ''} onClick={() => setGrain(g)}>
              {l}
            </button>
          ))}
        </span>
        <span className="segbtns dyn-heat-mode">
          <button className={onlyChanged ? 'active' : ''} onClick={() => setOnlyChanged(true)} title="Прятать строки, где ни одна цена не изменилась">
            только изменения
          </button>
          <button className={!onlyChanged ? 'active' : ''} onClick={() => setOnlyChanged(false)}>все строки</button>
        </span>
        <span className="segbtns dyn-heat-mode">
          <button className={newestFirst ? 'active' : ''} onClick={() => setNewestFirst(true)}>сначала новые</button>
          <button className={!newestFirst ? 'active' : ''} onClick={() => setNewestFirst(false)}>сначала старые</button>
        </span>
        {onlyChanged && idx.length < seenN && (
          <span className="dyn-muted dyn-heat-sum">
            {idx.length} из {seenN} {plural(seenN, 'строки', 'строк', 'строк')}
          </span>
        )}
      </div>
      <div className="dyn-heat-wrap">
        <table className="dyn-ptable">
          <thead>
            <tr>
              <th className="corner">смотрели</th>
              {series.map((s) => (
                <th key={s.id}>{one ? 'цена' : s.label}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {order.map((ci) => {
              const prev = prevOf(ci)
              return (
                <tr key={ci}>
                  <th className="rowh">{cols[ci].label}</th>
                  {rows.map((r, si) => {
                    const c = r[ci]
                    const pv = prev === null ? null : r[prev].v
                    const d = c.v !== null && pv !== null && pv !== undefined && !same(c.v, pv) ? c.v - pv : null
                    return (
                      <td key={si} className={`${c.seen ? '' : 'carry'} ${d ? 'moved' : ''}`}>
                        {c.v === null ? (
                          <span className="dyn-muted">—</span>
                        ) : (
                          <>
                            <b>{money(c.v)}</b>
                            {d !== null && d !== 0 && (
                              <span className={`dyn-delta ${d > 0 ? 'up' : 'down'}`}>
                                {d > 0 ? '▲' : '▼'} {money(Math.abs(d))}
                              </span>
                            )}
                            {one && c.fi !== undefined && flightLabel && <div className="dyn-cell-sub">{flightLabel(c.fi)}</div>}
                          </>
                        )}
                      </td>
                    )
                  })}
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </div>
  )
}

// ---------------------------------------------------------------- лента изменений

const CHANGE_MIN: [number, string][] = [
  [0, 'любые'],
  [1, 'от 1%'],
  [3, 'от 3%'],
  [5, 'от 5%'],
]
const GROUPS_PAGE = 40

// Лента: когда и на сколько менялась цена каждой линии (день вылета или рейс), новые
// сверху; изменения одного момента наблюдения — одной группой.
export function ChangesView({ series, flightLabel }: { series: Series[]; flightLabel?: (fi: number) => string }) {
  const [dir, setDir] = useState<'all' | 'down' | 'up'>('all')
  const [minPct, setMinPct] = useState(0)
  const [pages, setPages] = useState(1)
  const all = useMemo(() => changes(series), [series])
  const now = Date.now()
  const rel = (c: Change) => (c.from !== null && c.to !== null ? (c.to / c.from - 1) * 100 : null)
  const list = all.filter((c) => {
    const r = rel(c)
    if (dir === 'down' && !(r !== null ? r < 0 : c.to !== null)) return false
    if (dir === 'up' && !(r !== null ? r > 0 : c.to === null)) return false
    return r === null || Math.abs(r) >= minPct
  })
  const groups: { t: number; items: Change[] }[] = []
  for (const c of list) {
    const g = groups[groups.length - 1]
    if (g && g.t - c.t <= MOMENT_GAP) g.items.push(c)
    else groups.push({ t: c.t, items: [c] })
  }
  const day = all.filter((c) => now - c.t <= 86400e3)
  const down = day.filter((c) => (rel(c) ?? 0) < 0).length
  const up = day.filter((c) => (rel(c) ?? 0) > 0).length
  const shown = groups.slice(0, pages * GROUPS_PAGE)
  return (
    <div className="dyn-changes">
      <div className="dyn-cal-legend">
        <span>
        Когда и на сколько менялась {series.length > 1 ? 'цена каждой линии' : 'цена'}; новые сверху. За сутки:{' '}
        <span className="dyn-delta down">▼ {down}</span> подешевели, <span className="dyn-delta up">▲ {up}</span> подорожали.
        Сдвиги меньше 0,5% (пересчёт валют) не показаны.
        </span>
      </div>
      <div className="dyn-heat-ctl">
        <span className="segbtns dyn-heat-mode">
          <button className={dir === 'all' ? 'active' : ''} onClick={() => setDir('all')}>все</button>
          <button className={dir === 'down' ? 'active' : ''} onClick={() => setDir('down')}>подешевело</button>
          <button className={dir === 'up' ? 'active' : ''} onClick={() => setDir('up')}>подорожало</button>
        </span>
        <span className="segbtns dyn-heat-mode">
          {CHANGE_MIN.map(([v, l]) => (
            <button key={v} className={minPct === v ? 'active' : ''} onClick={() => setMinPct(v)}>
              {l}
            </button>
          ))}
        </span>
      </div>
      {!shown.length ? (
        <div className="dyn-chart-empty">{all.length ? 'Под условия изменений нет.' : 'Цена не менялась ни в одном снимке.'}</div>
      ) : (
        <div className="dyn-ch-list">
          {shown.map((g) => (
            <div key={g.t} className="dyn-ch-group">
              <div className="dyn-ch-h">
                <b>{snapLabel(g.t)}</b> <span>{ago(g.t, now)}</span>
              </div>
              {g.items
                .sort((a, b) => (rel(a) ?? 0) - (rel(b) ?? 0))
                .map((c) => {
                  const r = rel(c)
                  const cls = r === null ? (c.to === null ? 'up' : 'down') : r > 0 ? 'up' : 'down'
                  return (
                    <div key={`${c.s.id}-${c.t}`} className="dyn-ch-row">
                      <i style={{ background: c.s.color }} />
                      <span className="dyn-ch-l">{c.s.label}</span>
                      <span className="dyn-ch-v">
                        <span className="dyn-ch-p">
                          {c.from === null ? 'нет билетов' : money(c.from)} → <b>{c.to === null ? 'нет билетов' : money(c.to)}</b>
                        </span>
                        <span className={`dyn-delta ${cls}`}>
                          {r === null ? (c.to === null ? 'пропали' : 'появились') : `${r > 0 ? '▲' : '▼'} ${money(Math.abs(c.to! - c.from!))} · ${pct(r)}`}
                        </span>
                      </span>
                      {flightLabel && c.fi !== undefined && c.fi !== c.prevFi && <span className="dyn-ch-f">{flightLabel(c.fi)}</span>}
                    </div>
                  )
                })}
            </div>
          ))}
          {groups.length > shown.length && (
            <button className="btn-ghost dyn-more" onClick={() => setPages(pages + 1)}>
              Ещё (осталось {groups.length - shown.length})
            </button>
          )}
        </div>
      )}
    </div>
  )
}
