"""Склейка озера: файлы дня загрузки — по файлу на город, мелкие города — одним общим файлом.

Коллектор пишет файл на каждый запрос (снимок): ~11 тыс. в день. У Москвы и других крупных
городов окно запроса — день вылета, за сутки их сотни; у мелких — окно на месяц и больше,
файл маленький, и половину его занимает оглавление (у окна — row group на каждый день).
Каждый снимок повторяет почти те же рейсы, а сжатие видит только свой файл.

Через LAKE_COMPACT_AFTER_HOURS после конца дня загрузки обычные файлы серий (без ценовых
коридоров) этого дня склеиваются:
- город, у которого за день файлов на SMALL_CITY_BYTES и больше, — в
  `tickets/fetched=<день>/origin=<город>/<город>.compact.parquet`;
- остальные города вместе — в `tickets/fetched=<день>/origin=_small/_small.compact.parquet`.

Внутри:
- строки всех снимков, отсортированы (в общем файле — сначала по городу вылета) по дню
  вылета, направлению, рейсу и моменту снимка — повторы рядом, словари и zstd их схлопывают;
  ссылка на покупку обнулена (как в repack);
- row group — ~TARGET_ROWS строк, не режет день вылета города: читатели отсекают лишние по
  статистике `search_date` (и `origin` в общем файле);
- какие снимки внутри — в метаданных файла (ключ `flights.compact`, JSON): момент снимка
  (`at`, совпадает с колонкой `observed_at` его строк), город (папка), направление, окно дней
  вылета. Пустые снимки (билетов не было) тоже там — динамика видит, что день смотрели.

Имя не подходит под шаблон ключа серии, поэтому планировщик и прежние разборщики такой файл
пропускают. Замер на домашнем озере (11.12.2026): Москва за день 252 файла, 114 МБ → 33 МБ;
300 мелких городов 70 МБ → 7 МБ по файлу на город, 5 МБ одним файлом."""
import json
import re
from typing import Any, Callable, Dict, List, Optional, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from collector.lake import SCHEMA, TICKETS_PREFIX, parse_file_key

SUFFIX = ".compact.parquet"
META_KEY = "flights.compact"
# Папка общего файла мелких городов (код города не бывает с «_»).
SMALL = "_small"
# Город мельче этого (сумма его файлов за день) — в общий файл.
SMALL_CITY_BYTES = 1_000_000
# Строк в row group (не меньше; день вылета города не режем): ~день вылета Москвы — динамика
# читает только нужные дни (крупнее — лишние дни разбираются зря; +4% места против 50 тыс.).
TARGET_ROWS = 5_000
TARGET_ROWS_SHARED = 5_000
# Статистики min/max — только у колонок, по которым отсекают row group'ы: у длинных строк
# (цепочки, плечи в JSON) они раздувают оглавление до ~4 КБ на row group, а его читают целиком.
STATS = ["search_date", "origin", "destination"]
LEVEL = 9
_KEY_RE = re.compile(r"^" + TICKETS_PREFIX + r"/fetched=(?P<day>\d{4}-\d{2}-\d{2})/origin=(?P<dir>[^/]+)/"
                     r"(?P<origin>[^/]+)" + re.escape(SUFFIX) + r"$")
SORT = ["search_date", "destination", "departure_at", "flight_number", "airline", "observed_at"]


def compact_key(fetched: str, origin_dir: str) -> str:
    return f"{TICKETS_PREFIX}/fetched={fetched}/origin={origin_dir}/{origin_dir}{SUFFIX}"


def parse_compact_key(key: str) -> Optional[Dict[str, str]]:
    """{fetched, origin} склеенного файла (origin = SMALL у общего); None — не он."""
    m = _KEY_RE.match(key)
    if not m or m.group("dir") != m.group("origin"):
        return None
    return {"fetched": m.group("day"), "origin": m.group("origin")}


def group_of(key: str) -> Optional[Tuple[str, str]]:
    """(день загрузки, папка города) обычного файла серии, который можно склеить; None —
    нельзя: склеенный, прежняя раскладка date=, с параметрами (коридоры цен — запросы
    приложения, их оставляем как есть) или чужой."""
    if not key.startswith(TICKETS_PREFIX + "/fetched=") or key.endswith(SUFFIX):
        return None
    meta = parse_file_key(key)
    if not meta or meta["params_key"]:
        return None
    parts = key.split("/")
    return parts[1][len("fetched="):], parts[2][len("origin="):]


def _day_of(pf: pq.ParquetFile, rg: int) -> Optional[str]:
    """День вылета row group'ы исходного файла (в них по одному дню): по статистике, иначе
    по первой строке."""
    md = pf.metadata.row_group(rg)
    if md.num_rows == 0:
        return None
    idx = pf.schema_arrow.get_field_index("search_date")
    st = md.column(idx).statistics
    if st is not None and st.has_min_max and st.min == st.max:
        return st.min
    return pf.read_row_group(rg, columns=["search_date"]).column(0)[0].as_py()


def _prepare(t: pa.Table, at: str) -> pa.Table:
    """Порция исходного файла в схеме озера: ссылка обнулена, момент снимка — из имени файла
    (по нему читатели находят строки снимка)."""
    t = t.cast(SCHEMA)
    n = t.num_rows
    i = SCHEMA.get_field_index("link")
    t = t.set_column(i, SCHEMA.field(i), pa.nulls(n, pa.string()))
    i = SCHEMA.get_field_index("observed_at")
    return t.set_column(i, SCHEMA.field(i), pa.array([at] * n, pa.string()))


def build(sources: List[Tuple[str, Callable[[], Any]]], shared: bool = False) -> Tuple[bytes, Dict[str, Any]]:
    """Склеенный файл из обычных файлов одного дня загрузки: (байты, метаданные).
    sources — [(ключ, открыть)]: открыть() даёт источник для pq.ParquetFile (с close);
    открыт одновременно один (тысячи мелких файлов не упираются в лимит дескрипторов).
    shared — общий файл нескольких городов: порядок и row group'ы — по городу."""
    snaps: List[Dict[str, Any]] = []
    # (город, день вылета, источник, row group, строк)
    pieces: List[Tuple[str, str, int, int, int]] = []
    ats: List[str] = []
    for i, (key, opener) in enumerate(sources):
        meta = parse_file_key(key)
        origin = key.split("/")[2][len("origin="):]
        at = meta["observed"].isoformat(timespec="seconds")
        snaps.append({"at": at, "origin": origin, "destination": meta["destination"],
                      "day": meta["day"], "day_to": meta["day_to"] or meta["day"]})
        ats.append(at)
        with opener() as f:
            pf = pq.ParquetFile(f)
            for rg in range(pf.num_row_groups):
                day = _day_of(pf, rg)
                if day is not None:
                    pieces.append((origin if shared else "", day, i, rg, pf.metadata.row_group(rg).num_rows))
    snaps.sort(key=lambda s: (s["origin"], s["at"], s["destination"] or "", s["day"]))
    meta = {"v": 1, "snapshots": snaps}
    pieces.sort()
    # порции: подряд, пока строк меньше target (день вылета города не режем)
    chunks: List[List[Tuple[str, str, int, int, int]]] = []
    rows = 0
    target = TARGET_ROWS_SHARED if shared else TARGET_ROWS
    for p in pieces:
        if chunks and (rows < target or chunks[-1][-1][:2] == p[:2]):
            chunks[-1].append(p)
            rows += p[4]
        else:
            chunks.append([p])
            rows = p[4]
    order = (["origin"] if shared else []) + SORT
    sink = pa.BufferOutputStream()
    with pq.ParquetWriter(sink, SCHEMA, compression="zstd", compression_level=LEVEL, write_statistics=STATS) as w:
        for chunk in chunks:
            by_src: Dict[int, List[int]] = {}
            for _, _, src, rg, _ in chunk:
                by_src.setdefault(src, []).append(rg)
            parts = []
            for src, rgs in by_src.items():
                with sources[src][1]() as f:
                    pf = pq.ParquetFile(f)
                    parts.extend(_prepare(pf.read_row_group(rg), ats[src]) for rg in rgs)
            t = pa.concat_tables(parts).sort_by([(c, "ascending") for c in order])
            w.write_table(t, row_group_size=t.num_rows)
            del t, parts
        if not chunks:
            w.write_table(SCHEMA.empty_table())
        w.add_key_value_metadata({META_KEY: json.dumps(meta, ensure_ascii=False, separators=(",", ":"))})
    return sink.getvalue().to_pybytes(), meta


def read_meta(source) -> Dict[str, Any]:
    """Метаданные склеенного файла (snapshots)."""
    md = pq.ParquetFile(source).metadata.metadata or {}
    return json.loads(md.get(META_KEY.encode(), b'{"snapshots": []}'))
