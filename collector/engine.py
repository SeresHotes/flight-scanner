"""Движок коллектора: очередь серий с приоритетами и один воркер-поток.

Единица очереди — серия (направление × день × параметры), единица работы —
одна страница GraphQL. После каждой страницы серия возвращается в очередь, а
воркер берёт самое приоритетное задание: запрос приложения (`app`) вытесняет
фоновую серию (`crawl`) на границе страницы, та продолжает с того же offset,
когда очередь приложения пуста. Одинаковые серии от разных клиентов склеиваются;
свежая серия из индекса отдаётся без обращения к источнику.

Готовая серия уходит в индекс и в буфер озера (LakeWriter); результат для
приложения хранится в памяти до первого чтения `result()`."""
import heapq
import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import requests

from collector.index import Index, series_key, utcnow
from collector.lake import LakeWriter, TICKETS_PREFIX, series_table
from collector.ratelimit import RateLimiter
from core.series_arrow import tickets_from_table
from collector import compact
from collector.repack import repack_bytes
from core import graphql_api

PRIORITY = {"app": 0, "crawl": 1}
MAX_NETWORK_RETRIES = 3
GIB = 1024 ** 3
# Уплотнение — раз в минуту порцией (Engine.run_repack); свежие файлы ретеншн по месту не трогает.
REPACK_INTERVAL = 60.0
MIN_FREE_KEEP_HOURS = 48


class NotReady(Exception):
    """Результат запрошен у незавершённого задания."""


@dataclass
class SeriesRequest:
    origin: Optional[str]
    destination: Optional[str]
    day: str
    value_min: Optional[int] = None
    value_max: Optional[int] = None
    direct: Optional[bool] = None
    with_baggage: Optional[bool] = None
    max_pages: int = graphql_api.MAX_PAGES
    # Последний день вылета включительно: серия «окно дат» (фоновый сборщик). Ответ
    # раскладывается по дням — в индексе и озере это обычные посуточные серии.
    day_to: Optional[str] = None

    def __post_init__(self) -> None:
        self.origin = (self.origin or None) and self.origin.upper()
        self.destination = (self.destination or None) and self.destination.upper()
        if not self.origin and not self.destination:
            raise ValueError("нужен хотя бы один из origin/destination")
        self.max_pages = max(1, int(self.max_pages))
        if self.day_to == self.day:
            self.day_to = None
        if self.day_to is not None and self.day_to < self.day:
            raise ValueError("day_to раньше day")

    @property
    def days(self) -> List[str]:
        """Дни вылета серии (один или окно)."""
        if self.day_to is None:
            return [self.day]
        d, end = date.fromisoformat(self.day), date.fromisoformat(self.day_to)
        return [(d + timedelta(days=i)).isoformat() for i in range((end - d).days + 1)]

    @property
    def params_key(self) -> str:
        return graphql_api.params_key(self.value_min, self.value_max, self.direct, self.with_baggage)

    @property
    def key(self) -> tuple:
        return series_key(self.origin, self.destination, self.day, self.params_key) + (self.day_to or "",)

    def params(self, floor: Optional[int] = None) -> Dict[str, Any]:
        """floor — нижняя граница цены при продолжении серии за потолком offset."""
        value_min = self.value_min if floor is None else max(floor, self.value_min or 0)
        return graphql_api.build_params(self.origin, self.destination, self.day, day_to=self.day_to,
                                        value_min=value_min, value_max=self.value_max,
                                        direct=self.direct, with_baggage=self.with_baggage)

    @property
    def label(self) -> str:
        days = f"{self.day}..{self.day_to}" if self.day_to else self.day
        return f"{self.origin or 'ANY'}→{self.destination or 'ANY'} {days}" + (
            f" [{self.params_key}]" if self.params_key else "")


@dataclass
class Job:
    req: SeriesRequest
    client: str
    priority: int
    seq: int
    id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    created: float = 0.0
    started: Optional[float] = None
    finished: Optional[float] = None
    pages: int = 0
    tickets: List[Dict[str, Any]] = field(default_factory=list)
    exhausted: bool = False
    error: Optional[str] = None
    done: bool = False
    cached: bool = False
    consumed: bool = False
    keep_result: bool = True
    retries: int = 0
    # Продолжение за потолком offset: запрос с value_min = цена последнего билета,
    # страницы считаются от seg_start; билеты на границе цены отсекаются по ссылке.
    floor: Optional[int] = None
    seg_start: int = 0
    boundary_links: set = field(default_factory=set)
    series_id: Optional[int] = None
    series_row: Optional[Dict[str, Any]] = None
    event: threading.Event = field(default_factory=threading.Event)

    @property
    def status(self) -> str:
        if self.done:
            return "error" if self.error else "done"
        return "running" if self.started is not None else "queued"

    def public(self) -> Dict[str, Any]:
        tickets = (self.series_row or {}).get("tickets", 0) if self.cached else len(self.tickets)
        return {"id": self.id, "status": self.status, "client": self.client,
                "priority": "app" if self.priority == 0 else "crawl",
                "pages": self.pages, "tickets": tickets,
                "exhausted": self.exhausted, "cached": self.cached, "error": self.error,
                "series": self.req.label}


class Counters:
    """Накопительные счётчики для /v1/stats (метрики считают дельты по минутам)."""

    def __init__(self):
        self._lock = threading.Lock()
        self._c: Counter = Counter()
        self._app_latency_total = 0.0
        self._app_latency_n = 0

    def inc(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._c[name] += n

    def latency(self, seconds: float) -> None:
        with self._lock:
            self._app_latency_total += seconds
            self._app_latency_n += 1

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            out = dict(self._c)
            out["app_latency_avg_s"] = (round(self._app_latency_total / self._app_latency_n, 2)
                                        if self._app_latency_n else None)
            out["app_latency_total_s"] = round(self._app_latency_total, 2)
            out["app_latency_n"] = self._app_latency_n
            return out


class Engine:
    def __init__(self, settings, store, index: Index, page_fn=None, limiter: Optional[RateLimiter] = None,
                 clock=time.monotonic, sleep=time.sleep, now=utcnow):
        self.settings = settings
        self.store = store
        self.index = index
        self.writer = LakeWriter(store, index)
        self.limiter = limiter or RateLimiter(settings.rate_per_minute, clock=clock, sleep=sleep)
        self._session = requests.Session()
        self._page_fn = page_fn or self._query_page
        self._clock = clock
        self._sleep = sleep
        self._now = now
        self.counters = Counters()
        self._cv = threading.Condition()
        self._heap: List[tuple] = []
        self._seq = 0
        self._by_key: Dict[tuple, Job] = {}
        self._jobs: Dict[str, Job] = {}
        self._running: Optional[Job] = None
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []
        self._last_retention = clock()
        self._last_repack = clock()
        self.started_at = now()
        self.crawler_stats: Dict[str, Any] = {}
        self.bucket_stats: Dict[str, Any] = {}

    # ------------------------------ lifecycle ------------------------------

    def start(self) -> None:
        self.reconcile_files()
        self._stop.clear()
        for name, target in (("collector-worker", self._worker), ("collector-housekeeping", self._housekeeping)):
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        with self._cv:
            self._cv.notify_all()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads = []

    def reconcile_files(self) -> int:
        """Файлы озера, неизвестные индексу (потерянный индекс), — в учёт объёма."""
        try:
            objects = self.store.list(TICKETS_PREFIX + "/")
        except Exception as e:  # озеро недоступно — не валим старт
            print(f"[collector] сверка озера не удалась: {e}")
            return 0
        return self.index.import_files((o.key, o.size) for o in objects)

    # ------------------------------ submit ---------------------------------

    def submit(self, req: SeriesRequest, client: str = "app",
               ttl_seconds: Optional[float] = None) -> Job:
        if client not in PRIORITY:
            raise ValueError(f"неизвестный клиент {client!r}")
        priority = PRIORITY[client]
        ttl = self.settings.ttl_seconds if ttl_seconds is None else ttl_seconds
        self.counters.inc(f"submitted_{client}")
        with self._cv:
            existing = self._by_key.get(req.key)
            if existing is not None and not existing.done:
                self.counters.inc("dedup")
                if priority < existing.priority:
                    existing.priority = priority
                    heapq.heappush(self._heap, (priority, existing.seq, existing))
                    self._cv.notify()
                if req.max_pages > existing.req.max_pages:
                    existing.req.max_pages = req.max_pages
                if client == "app":
                    existing.keep_result = True
                return existing
            row = self.index.fresh(req.origin, req.destination, req.day, req.params_key, ttl,
                                   min_pages=req.max_pages, now=self._now())
            if row is not None and self._readable(row):
                self.counters.inc(f"cache_hit_{client}")
                job = Job(req=req, client=client, priority=priority, seq=-1, created=self._clock(),
                          pages=row["pages"], exhausted=bool(row["exhausted"]), done=True,
                          cached=True, series_row=row, series_id=row["id"])
                job.finished = job.created
                job.event.set()
                self._jobs[job.id] = job
                return job
            self._seq += 1
            job = Job(req=req, client=client, priority=priority, seq=self._seq,
                      created=self._clock(), keep_result=(client == "app"))
            self._jobs[job.id] = job
            self._by_key[req.key] = job
            heapq.heappush(self._heap, (priority, job.seq, job))
            self._cv.notify()
            return job

    def _readable(self, row: Dict[str, Any]) -> bool:
        """У свежей серии есть файл в озере (запись могла сорваться — тогда перечитаем)."""
        return bool(row.get("file_key"))

    def exists(self, origin: Optional[str], destination: Optional[str], day: str, params_key: str,
               min_pages: Optional[int] = None, ttl_seconds: Optional[float] = None) -> bool:
        ttl = self.settings.ttl_seconds if ttl_seconds is None else ttl_seconds
        row = self.index.fresh(origin, destination, day, params_key, ttl, min_pages=min_pages,
                               now=self._now())
        return row is not None and self._readable(row)

    def get_job(self, job_id: str) -> Optional[Job]:
        with self._cv:
            return self._jobs.get(job_id)

    def wait(self, job: Job, timeout: Optional[float] = None) -> bool:
        return job.event.wait(timeout)

    def result(self, job: Job, as_table: bool = False) -> Dict[str, Any]:
        """Серия в формате graphql_api.fetch_series (+ cached). Билеты отдаются
        один раз: после чтения задание держит только метаданные. as_table — вместо
        "tickets" (словари) ключ "table": Arrow-таблица в схеме озера (без разбора
        в словари — её коллектор отдаёт планировщику IPC-потоком)."""
        if not job.done:
            raise NotReady(job.id)
        if job.cached:
            data = self._load(job.series_row, as_table)
        elif job.consumed and job.series_id is not None and not job.error:
            row = self.index.get(job.req.origin, job.req.destination, job.req.day, job.req.params_key)
            data = self._load(row if row and row["id"] == job.series_id else None, as_table)
        else:
            tickets, job.tickets, job.consumed = job.tickets, [], True
            data = series_table(tickets, job.series_id or 0, "") if as_table else tickets
        return {"table" if as_table else "tickets": data, "pages": job.pages,
                "exhausted": job.exhausted, "error": bool(job.error) and not job.cached,
                "cached": job.cached}

    def _load(self, row: Optional[Dict[str, Any]], as_table: bool = False):
        if not row or int(row.get("tickets") or 0) == 0 or not row.get("file_key"):
            return series_table([], 0, "") if as_table else []
        file_key, row_group = row["file_key"], int(row["row_group"] or 0)
        if row_group < 0:  # склеенный файл: строки серии — по series_id
            table = self.writer.read_compact_table(file_key, int(row["id"]), row["search_date"])
            return table if as_table else tickets_from_table(table)
        return self.writer.read_table(file_key, row_group) if as_table else self.writer.read(file_key, row_group)

    # ------------------------------ worker ---------------------------------

    def _worker(self) -> None:
        while not self._stop.is_set():
            with self._cv:
                while not self._heap and not self._stop.is_set():
                    self._cv.wait(timeout=1.0)
                if self._stop.is_set():
                    return
            self.step()

    def step(self) -> Optional[Job]:
        """Одна страница самого приоритетного задания (синхронно; воркер зовёт в
        цикле, тесты — напрямую). None — очередь пуста."""
        with self._cv:
            job = None
            while self._heap:
                prio, _, cand = heapq.heappop(self._heap)
                if cand.done or prio != cand.priority:
                    continue  # устаревшая запись (задание переприоритезировано)
                job = cand
                break
            if job is None:
                return None
            if job.started is None:
                job.started = self._clock()
            self._running = job
        try:
            self._fetch_page(job)
        except Exception as e:  # защита воркера от неожиданного
            print(f"[collector] {job.req.label}: {e!r}")
            self._finish(job, error=repr(e))
        with self._cv:
            self._running = None
            if not job.done:
                heapq.heappush(self._heap, (job.priority, job.seq, job))
        return job

    def _query_page(self, params: Dict[str, Any], offset: int, limit: int) -> List[Dict[str, Any]]:
        return graphql_api.query_page(params, offset, limit, session=self._session, throttle=False)

    def _continue_by_price(self, job: Job) -> bool:
        """Упёрлись в потолок offset (offset + limit ≤ 15 000): продолжаем тот же запрос с value_min =
        цена последнего билета (сортировка VALUE_ASC). False — продолжать нечем."""
        prices = [t["price"] for t in job.tickets if t.get("price") is not None]
        if not prices:
            return False
        floor = int(max(prices))
        if job.floor is not None and floor <= job.floor:
            return False  # весь сегмент одной цены — граница не сдвигается
        job.floor, job.seg_start = floor, job.pages
        job.boundary_links = {t.get("link") for t in job.tickets
                              if t.get("price") is not None and t["price"] >= floor}
        self.counters.inc("price_continuations")
        return True

    def _fetch_page(self, job: Job) -> None:
        if (job.pages - job.seg_start) * graphql_api.PAGE_LIMIT > graphql_api.MAX_OFFSET \
                and not self._continue_by_price(job):
            self._finish(job)
            return
        offset = (job.pages - job.seg_start) * graphql_api.PAGE_LIMIT
        self.limiter.wait()
        try:
            raw = self._page_fn(job.req.params(job.floor), offset, graphql_api.PAGE_LIMIT)
        except graphql_api.RateLimited as e:
            pause = self.limiter.on_429(e.retry_after)
            self.counters.inc("http_429")
            print(f"[collector] 429 на {job.req.label}, пауза {pause:.0f} с")
            return
        except graphql_api.GraphQLError as e:
            if "paging depth" in str(e) and job.pages > job.seg_start:
                # Потолок глубины оказался ниже расчётного: не выбрасываем собранное —
                # продолжаем по цене (или закрываем серию, как на потолке MAX_OFFSET).
                self.counters.inc("paging_depth_hits")
                if not self._continue_by_price(job):
                    self._finish(job)
                return
            self.counters.inc("source_errors")
            self._finish(job, error=str(e)[:500])
            return
        except (requests.RequestException, ValueError) as e:
            job.retries += 1
            self.counters.inc("network_errors")
            if job.retries > MAX_NETWORK_RETRIES:
                self._finish(job, error=f"network: {e}"[:500])
            else:
                print(f"[collector] {job.req.label} стр. {job.pages + 1}: {e} (повтор {job.retries})")
            return
        self.limiter.on_success()
        job.retries = 0
        job.pages += 1
        self.counters.inc(f"pages_{job.client}")
        for t in raw:
            f = graphql_api.normalize_ticket(t, job.req.origin, job.req.destination, job.req.day)
            if f is not None and not (job.boundary_links and f.get("link") in job.boundary_links):
                job.tickets.append(f)
        if len(raw) < graphql_api.PAGE_LIMIT:
            job.exhausted = True
        if job.exhausted or job.pages >= job.req.max_pages:
            self._finish(job)

    def _finish(self, job: Job, error: Optional[str] = None) -> None:
        now = self._now()
        req = job.req
        if error is None and req.day_to is not None:
            self._finish_window(job, now)
        elif error is None:
            sid = self.index.put(req.origin, req.destination, req.day, req.params_key,
                                 pages=job.pages, exhausted=job.exhausted, tickets=len(job.tickets),
                                 client=job.client, fetched_at=now)
            job.series_id = sid
            try:
                self.writer.write(sid, req.origin, req.destination, req.day, req.params_key,
                                  job.tickets, now)
            except Exception as e:  # озеро недоступно: серия без файла → кэшем не считается
                self.counters.inc("lake_write_errors")
                print(f"[collector] запись {req.label} в озеро не удалась: {e!r}")
        if error is None:
            cities: Counter = Counter()
            for t in job.tickets:
                cities[t.get("destination") or ""] += 1
                cities[t.get("origin") or ""] += 1
            cities.pop("", None)
            self.index.touch_cities(dict(cities), now=now)
            self.counters.inc(f"series_{job.client}")
            self.counters.inc("tickets", len(job.tickets))
        else:
            # Ошибка источника: помним, чтобы сборщик не долбил направление постоянно,
            # но кэшем такая серия не считается (index.fresh пропускает error=1).
            self.index.put_days(req.origin, req.destination, req.params_key,
                                [(d, job.pages if i == 0 else 0, 0) for i, d in enumerate(req.days)],
                                exhausted=False, error=True, client=job.client, fetched_at=now,
                                error_msg=error)
            self.counters.inc(f"failed_{job.client}")
        job.error = error
        job.done = True
        job.finished = self._clock()
        if job.client == "app" or job.keep_result:
            self.counters.latency(job.finished - job.created)
        with self._cv:
            if self._by_key.get(req.key) is job:
                self._by_key.pop(req.key, None)
        if not job.keep_result:
            job.tickets = []
        job.event.set()

    def _finish_window(self, job: Job, now: datetime) -> None:
        """Окно дат → посуточные серии: билеты по дню вылета, строка индекса на каждый
        день (страницы — на первом, чтобы сумма по индексу оставалась честной), один
        файл озера на окно (row group на непустой день)."""
        req = job.req
        by_day: Dict[str, List[Dict[str, Any]]] = {d: [] for d in req.days}
        outside = 0
        for t in job.tickets:
            day = (t.get("departure_at") or "")[:10]
            if day in by_day:
                t["search_date"] = day
                by_day[day].append(t)
            else:
                outside += 1
        if outside:
            self.counters.inc("window_outside_tickets", outside)
        days = list(by_day)
        ids = self.index.put_days(req.origin, req.destination, req.params_key,
                                  [(d, job.pages if i == 0 else 0, len(by_day[d])) for i, d in enumerate(days)],
                                  exhausted=job.exhausted, client=job.client, fetched_at=now)
        job.series_id = ids[0]
        try:
            self.writer.write_window([(sid, d, by_day[d]) for sid, d in zip(ids, days)],
                                     req.origin, req.destination, req.day, req.day_to,
                                     req.params_key, now)
        except Exception as e:  # озеро недоступно: серии без файла → кэшем не считаются
            self.counters.inc("lake_write_errors")
            print(f"[collector] запись {req.label} в озеро не удалась: {e!r}")

    # --------------------------- housekeeping ------------------------------

    def _housekeeping(self) -> None:
        while not self._stop.wait(1.0):
            try:
                self._purge_jobs()
                if self._clock() - self._last_retention >= self.settings.retention_interval_seconds:
                    self._last_retention = self._clock()
                    self.run_retention()
                    self.refresh_bucket_stats()
                if self._clock() - self._last_repack >= REPACK_INTERVAL:
                    self._last_repack = self._clock()
                    self.run_compact()
                    self.run_repack()
            except Exception as e:
                print(f"[collector] housekeeping: {e!r}")

    def _purge_jobs(self) -> None:
        cutoff = self._clock() - self.settings.job_keep_seconds
        with self._cv:
            stale = [jid for jid, j in self._jobs.items()
                     if j.done and (j.finished or 0) < cutoff]
            for jid in stale:
                self._jobs.pop(jid, None)

    def refresh_bucket_stats(self) -> Dict[str, Any]:
        """Объём и число объектов всего бакета (листинг S3; для метрик, раз в интервал
        ретеншна — на сотни тысяч объектов это сотни запросов, чаще не нужно)."""
        try:
            objects = self.store.list("")
        except Exception as e:
            print(f"[collector] листинг бакета не удался: {e!r}")
            return self.bucket_stats
        self.bucket_stats = {"bytes": sum(o.size for o in objects), "objects": len(objects),
                             "at": self._now().isoformat(timespec="seconds")}
        return self.bucket_stats

    def run_retention(self) -> List[str]:
        """Удаляем самые старые файлы, если озеро больше LAKE_MAX_GB (до 95 % порога) или
        на диске локального озера свободно меньше LAKE_MIN_FREE_GB (с запасом 1 ГБ; файлы
        последних двух суток так не трогаем). Байты индекса — размер файлов; на диске
        освобождается не больше (сжатие ZFS), недобор доберёт следующий проход."""
        max_bytes = int(self.settings.lake_max_gb * GIB)
        total = self.index.files_bytes()
        over = total - int(max_bytes * 0.95) if max_bytes > 0 and total > max_bytes else 0
        min_free = int(self.settings.lake_min_free_gb * GIB)
        free = self.store.free_bytes() if min_free > 0 else None
        short = min_free - free + GIB if free is not None and free < min_free else 0
        if over <= 0 and short <= 0:
            return []
        keep_after = (self._now() - timedelta(hours=MIN_FREE_KEEP_HOURS)).isoformat()
        doomed: List[str] = []
        freed = 0
        for f in self.index.files_oldest_first():
            if freed >= max(over, short) or (freed >= over and f["created_at"] >= keep_after):
                break
            doomed.append(f["key"])
            freed += int(f["bytes"])
        if doomed:
            self.store.delete(doomed)
            self.index.delete_files(doomed)
            self.counters.inc("files_deleted", len(doomed))
            why = "мало места на диске" if short > 0 else "потолок LAKE_MAX_GB"
            print(f"[collector] ретеншн ({why}): удалено {len(doomed)} файлов, "
                  f"озеро {(total - freed) / GIB:.1f} ГБ")
        return doomed

    def run_repack(self, budget_seconds: float = 20.0) -> int:
        """Уплотняет файлы старше LAKE_REPACK_AFTER_HOURS (collector/repack.py) — не дольше
        budget_seconds за вызов, чтобы не держать housekeeping; хвост — в следующий раз."""
        hours = self.settings.repack_after_hours
        if hours <= 0:
            return 0
        before = (self._now() - timedelta(hours=hours)).isoformat()
        t0 = time.monotonic()
        done = saved = 0
        while time.monotonic() - t0 < budget_seconds:
            keys = self.index.files_to_repack(before, 100, skip_plain=self.settings.compact_after_hours > 0)
            if not keys:
                break
            for key in keys:
                try:
                    with self.store.open_input_file(key) as f:
                        data = f.read()
                    new = repack_bytes(data)
                    if len(new) < len(data):
                        self.store.put_bytes(key, new)
                        saved += len(data) - len(new)
                    self.index.mark_repacked(key, min(len(new), len(data)))
                    done += 1
                except Exception as e:  # файл пропал или битый: больше не пробуем
                    self.counters.inc("repack_errors")
                    print(f"[collector] уплотнение {key}: {e!r}")
                    self.index.mark_repack_failed(key)
                if time.monotonic() - t0 >= budget_seconds:
                    break
        if done:
            self.counters.inc("files_repacked", done)
            self.counters.inc("repack_saved_bytes", saved)
        return done

    def run_compact(self, budget_seconds: float = 30.0) -> int:
        """Склеивает обычные файлы дней загрузки, кончившихся раньше чем LAKE_COMPACT_AFTER_HOURS
        назад (collector/compact.py): день за днём, в дне — крупные города по одному, мелкие
        (меньше SMALL_CITY_BYTES за день) — одним общим файлом; пока не выйдет budget_seconds
        (начатый файл доделывается). Возвращает число записанных склеенных файлов."""
        hours = self.settings.compact_after_hours
        if hours <= 0:
            return 0
        before_day = (self._now() - timedelta(hours=hours)).date().isoformat()
        t0 = time.monotonic()
        written = 0
        while time.monotonic() - t0 < budget_seconds and not self._stop.is_set():
            found = self.index.compact_day_files(before_day)
            if not found:
                break
            day, files = found
            by_dir: Dict[str, List[Tuple[str, int]]] = {}
            bad = []
            for key, size in files:
                g = compact.group_of(key)
                if g is None or g[0] != day:
                    bad.append(key)
                else:
                    by_dir.setdefault(g[1], []).append((key, size))
            if bad:
                self.index.mark_compact_failed(bad)
                continue
            small: List[str] = []
            out_of_time = False
            for origin, items in sorted(by_dir.items()):
                keys = [k for k, _ in items]
                target = compact.compact_key(day, origin)
                if self.index.has_file(target):
                    self._drop_compacted(keys)      # склейка прервалась после записи файла
                elif sum(sz for _, sz in items) < compact.SMALL_CITY_BYTES:
                    small.extend(keys)
                else:
                    written += self._compact_group(target, keys, shared=False)
                    if time.monotonic() - t0 >= budget_seconds or self._stop.is_set():
                        out_of_time = True
                        break
            if out_of_time or not small:
                continue
            target = compact.compact_key(day, compact.SMALL)
            if self.index.has_file(target):
                self._drop_compacted(small)
            else:
                written += self._compact_group(target, small, shared=True)
        return written

    def _drop_compacted(self, keys: List[str]) -> None:
        """Исходные файлы уже внутри склеенного (его запись и учёт прошли, удаление — нет)."""
        self.store.delete(keys)
        self.index.delete_files(keys)

    def _compact_group(self, target: str, keys: List[str], shared: bool) -> int:
        """Склеенный файл в озеро → индекс на него → исходные удаляются. Сбой — битые
        исходные (или все, если битых не нашлось) больше не склеиваются."""
        try:
            data, _ = compact.build([(k, lambda k=k: self.store.open_input_file(k)) for k in keys], shared=shared)
            before = sum(self.index.files_bytes_of(keys))
            self.store.put_bytes(target, data)
            self.index.replace_with_compact(target, len(data), keys)
            self.store.delete(keys)
        except Exception as e:
            self.counters.inc("compact_errors")
            print(f"[collector] склейка {target}: {e!r}")
            self.index.mark_compact_failed(self._unreadable(keys) or keys)
            return 0
        self.counters.inc("files_compacted", len(keys))
        self.counters.inc("compact_saved_bytes", max(before - len(data), 0))
        return 1

    def _unreadable(self, keys: List[str]) -> List[str]:
        import pyarrow.parquet as pq
        bad = []
        for k in keys:
            try:
                with self.store.open_input_file(k) as f:
                    pq.ParquetFile(f).read()
            except Exception:
                bad.append(k)
        return bad

    # -------------------------------- stats --------------------------------

    def queue_stats(self) -> Dict[str, Any]:
        with self._cv:
            queued: Counter = Counter()
            seen = set()
            for prio, _, job in self._heap:
                if job.done or prio != job.priority or job.id in seen:
                    continue
                seen.add(job.id)
                queued["app" if prio == 0 else "crawl"] += 1
            running = self._running.public() if self._running else None
            jobs = len(self._jobs)
        return {"queued_app": queued["app"], "queued_crawl": queued["crawl"],
                "running": running, "jobs_in_memory": jobs}

    def queue_keys(self) -> List[Dict[str, Any]]:
        """Серии в очереди и в работе: сборщик исключает их из подачи, чтобы каждый
        тик добавлять новые, а не повторять уже стоящие (склейка сделала бы их no-op)."""
        with self._cv:
            seen = set()
            out = []
            jobs = ([self._running] if self._running else []) + [j for _, _, j in self._heap]
            for job in jobs:
                if job.done or job.id in seen:
                    continue
                seen.add(job.id)
                out.append({"origin": job.req.origin, "destination": job.req.destination,
                            "day": job.req.day, "day_to": job.req.day_to,
                            "params_key": job.req.params_key,
                            "priority": "app" if job.priority == 0 else "crawl"})
        return out

    def stats(self) -> Dict[str, Any]:
        st = self.queue_stats()
        st.update({
            "counters": self.counters.snapshot(),
            "rate_per_minute": self.limiter.per_minute,
            "total_429": self.limiter.total_429,
            "lake": {"files": len(self.index.files_oldest_first()), "bytes": self.index.files_bytes(),
                     "max_bytes": int(self.settings.lake_max_gb * GIB),
                     "files_written": self.writer.files_written},
            "index": self.index.age_stats(now=self._now()),
            "cities": len(self.index.cities()),
            "started_at": self.started_at.isoformat(timespec="seconds"),
            "crawler": self.crawler_stats,
        })
        return st
