import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { plural } from '../lib/format'

// Объём озера снимков (GET /api/lake — индекс коллектора): сколько занято, сколько
// прибавляется в день / неделю / месяц и на сколько дней истории хватит потолка ретеншна
// (LAKE_MAX_GB: дальше старые файлы удаляются). Дни — по UTC, как каталоги озера.

interface LakeDay {
  day: string
  files: number
  bytes: number
  repacked?: number // сколько файлов дня уже уплотнено (без ссылок на покупку)
}

interface LakeUsage {
  bytes: number
  files: number
  max_bytes: number
  days: LakeDay[]
}

const GB = 1024 ** 3
const MON = ['янв', 'фев', 'мар', 'апр', 'мая', 'июн', 'июл', 'авг', 'сен', 'окт', 'ноя', 'дек']

export const size = (b: number) => (b >= GB ? `${(b / GB).toFixed(b >= 100 * GB ? 0 : 1).replace('.', ',')} ГБ` : `${Math.round(b / 1024 ** 2)} МБ`)
const dayShort = (iso: string) => `${+iso.slice(8, 10)} ${MON[+iso.slice(5, 7) - 1]}`
const num = (n: number) => n.toLocaleString('ru-RU')

// Средний прирост в день: по полным дням — без сегодняшнего (ещё идёт) и без первого
// (озеро могло начаться с середины дня или ретеншн уже срезал его часть); последние 7.
// Файлы через двое суток уплотняются — если есть уплотнённые дни, считаем по ним: так
// озеро растёт в итоге (свежие дни пока весят больше).
export function dailyAvg(days: LakeDay[], today: string): { avg: number; n: number; packed: boolean } | null {
  let full = days.filter((d) => d.day < today)
  if (full.length > 1) full = full.slice(1)
  const packed = full.filter((d) => d.repacked !== undefined && d.repacked >= d.files)
  const use = (packed.length ? packed : full).slice(-7)
  if (!use.length) return null
  return { avg: use.reduce((s, d) => s + d.bytes, 0) / use.length, n: use.length, packed: packed.length > 0 }
}

export function LakePage() {
  const [data, setData] = useState<LakeUsage | null>(null)
  const [error, setError] = useState<string | null>(null)
  useEffect(() => {
    fetch(`${import.meta.env.VITE_API_BASE ?? '/api'}/lake`)
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
      .then((v: LakeUsage & { error?: string }) => (v.error ? setError(v.error) : setData(v)))
      .catch((e) => setError(String(e.message ?? e)))
  }, [])

  const today = new Date().toISOString().slice(0, 10)
  const avg = data ? dailyAvg(data.days, today) : null
  const maxDay = data ? Math.max(1, ...data.days.map((d) => d.bytes)) : 1
  const left = data && avg ? (data.max_bytes - data.bytes) / avg.avg : null

  return (
    <>
      <header className="hero">
        <h1>🗄️ Озеро снимков</h1>
        <div className="sub">
          <Link to="/dynamics" className="dyn-back">← Динамика цены</Link>
        </div>
      </header>
      {error && <div className="empty">Не удалось получить объём озера: {error}</div>}
      {!data && !error && <div className="empty">Загрузка…</div>}
      {data && (
        <>
          <div className="stats lake-stats">
            <div className="stat">
              <div className="n">{size(data.bytes)}</div>
              <div className="l">
                сейчас, {num(data.files)} {plural(data.files, 'файл', 'файла', 'файлов')} · {Math.round((data.bytes / data.max_bytes) * 100)}% от потолка {size(data.max_bytes)}
              </div>
            </div>
            <div className="stat">
              <div className="n">{avg ? size(avg.avg) : '—'}</div>
              <div className="l">
                в день{avg && <>, в среднем за {avg.n} {plural(avg.n, 'полный день', 'полных дня', 'полных дней')}{avg.packed && ' после уплотнения'}</>}
              </div>
            </div>
            <div className="stat">
              <div className="n">{avg ? size(avg.avg * 7) : '—'}</div>
              <div className="l">в неделю</div>
            </div>
            <div className="stat">
              <div className="n">{avg ? size(avg.avg * 30) : '—'}</div>
              <div className="l">в месяц</div>
            </div>
          </div>
          {avg && (
            <div className="lake-note">
              Потолка хватает на ~{Math.floor(data.max_bytes / avg.avg)} {plural(Math.floor(data.max_bytes / avg.avg), 'день', 'дня', 'дней')} истории
              {left !== null && left > 0
                ? `; дойдём до него через ~${Math.ceil(left)} ${plural(Math.ceil(left), 'день', 'дня', 'дней')}, дальше старые снимки удаляются.`
                : ' — старые снимки уже удаляются.'}
            </div>
          )}
          <div className="lake-days">
            {[...data.days].reverse().map((d) => (
              <div key={d.day} className="lake-day">
                <span className="lake-d" title={d.repacked !== undefined && d.repacked >= d.files ? 'уплотнён' : undefined}>
                  {dayShort(d.day)}{d.day === today ? ' (идёт)' : ''}
                </span>
                <span className="lake-bar">
                  <i style={{ width: `${(d.bytes / maxDay) * 100}%` }} />
                </span>
                <b>{size(d.bytes)}</b>
                <span className="lake-f">{num(d.files)} {plural(d.files, 'файл', 'файла', 'файлов')}</span>
              </div>
            ))}
          </div>
        </>
      )}
    </>
  )
}
