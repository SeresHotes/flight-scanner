"""Движок коллектора: приоритеты и вытеснение по страницам, склейка одинаковых
серий, кэш из индекса и озера, ошибки источника, 429, ретеншн, round-trip билета."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from collector import lake
from collector.config import Settings
from collector.engine import Engine, SeriesRequest
from collector.index import Index
from collector.ratelimit import RateLimiter
from collector.store import LocalStore
from core import graphql_api as g

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "graphql_tickets.json").read_text())


def _raw(i, origin="MOW", dest="SEL"):
    return {"value": 1000 + i, "main_airline": "XX", "number_of_changes": 0,
            "departure_at": "2026-10-15T10:00:00+03:00", "origin_city_iata": origin,
            "destination_city_iata": dest, "ticket_link": "/MOW1510SEL1?t=x",
            "segments": [{"transfers": [], "flight_legs": [{
                "origin": "SVO", "destination": "ICN", "departure_at": "2026-10-15T10:00:00+03:00",
                "arrival_at": "2026-10-15T23:00:00+09:00", "flight_number": str(i)}]}]}


class Source:
    """Сценарий страниц: {(origin, destination): [размеры страниц]}; журнал вызовов."""

    def __init__(self, sizes):
        self.sizes = sizes
        self.calls = []
        self.fail = {}      # (origin, dest) → исключение на следующий вызов

    def __call__(self, params, offset, limit):
        key = (params.get("origin", ""), params.get("destination", ""))
        self.calls.append((key, offset))
        exc = self.fail.pop(key, None)
        if exc is not None:
            raise exc
        idx = offset // g.PAGE_LIMIT
        sizes = self.sizes.get(key, [0])
        n = sizes[idx] if idx < len(sizes) else 0
        dest = key[1] or ("BKK" if idx % 2 else "SEL")
        return [_raw(offset + k, key[0] or "MOW", dest) for k in range(n)]


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


@pytest.fixture
def env(tmp_path):
    clock = Clock()
    settings = Settings(db_path=":memory:", lake_local_root=str(tmp_path / "lake"),
                        s3_bucket=None, rate_per_minute=6000, lake_max_gb=1.0, ttl_seconds=3600)
    source = Source({("MOW", "SEL"): [400, 400, 37], ("MOW", ""): [400, 5], ("SEL", ""): [3]})
    limiter = RateLimiter(6000, clock=clock, sleep=clock.sleep)
    engine = Engine(settings, LocalStore(settings.lake_local_root), Index(":memory:"),
                    page_fn=source, limiter=limiter, clock=clock, sleep=clock.sleep)
    engine.source, engine.clock = source, clock
    return engine


def _run(engine, limit=100):
    for _ in range(limit):
        if engine.step() is None:
            return


def test_app_preempts_crawl_on_page_boundary(env):
    crawl = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="crawl")
    assert env.step() is crawl and crawl.pages == 1 and not crawl.done
    app = env.submit(SeriesRequest("MOW", None, "2026-10-15"), client="app")
    assert env.step() is app          # приложение вытеснило фоновую серию
    assert env.step() is app and app.done and app.pages == 2 and app.exhausted
    assert env.step() is crawl and crawl.pages == 2
    assert env.step() is crawl and crawl.done and crawl.exhausted and crawl.pages == 3
    assert [c for c in env.source.calls] == [(("MOW", "SEL"), 0), (("MOW", ""), 0), (("MOW", ""), 400),
                                             (("MOW", "SEL"), 400), (("MOW", "SEL"), 800)]
    # Результат приложения: 405 билетов; фоновая серия результат не держит.
    res = env.result(app)
    assert (len(res["tickets"]), res["pages"], res["exhausted"], res["cached"]) == (405, 2, True, False)
    assert crawl.tickets == [] and env.index.get("MOW", "SEL", "2026-10-15", "")["tickets"] == 837
    stats = env.stats()
    assert stats["counters"]["pages_app"] == 2 and stats["counters"]["pages_crawl"] == 3
    assert stats["cities"] >= 2  # MOW, SEL, BKK из билетов


def test_same_series_is_merged_and_reprioritized(env):
    crawl = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15", max_pages=2), client="crawl")
    other = env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="crawl")
    app = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15", max_pages=3), client="app")
    assert app is crawl and crawl.priority == 0 and crawl.req.max_pages == 3 and crawl.keep_result
    assert env.step() is crawl          # приоритет поднят — идёт раньше other
    _run(env)
    assert crawl.done and other.done and len(env.result(crawl)["tickets"]) == 837
    assert env.queue_stats()["queued_app"] == 0 and env.queue_stats()["queued_crawl"] == 0
    assert env.stats()["counters"]["dedup"] == 1


def test_series_file_per_key_and_cache_hit_from_file(env):
    first = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="app")
    _run(env)
    tickets = env.result(first)["tickets"]
    # Файл записан сразу по готовности, путь = ключ серии + момент загрузки.
    row = env.index.get("MOW", "SEL", "2026-10-15", "")
    key = row["file_key"]
    assert key.startswith("tickets/fetched=") and "/origin=MOW/MOW-SEL__2026-10-15__" in key
    assert key.endswith("Z.parquet")
    assert row["row_group"] == 0 and (Path(env.settings.lake_local_root) / key).exists()
    meta = lake.parse_file_key(key)
    assert (meta["origin"], meta["destination"], meta["day"], meta["params_key"]) == ("MOW", "SEL", "2026-10-15", "")
    assert env.index.files_bytes() > 0 and env.writer.files_written == 1
    # Повторный запрос — из файла range-чтением, без похода в источник.
    second = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="app")
    assert second.cached and second.done
    assert env.result(second)["tickets"] == tickets and env.stats()["counters"]["cache_hit_app"] == 1
    assert env.source.calls.count((("MOW", "SEL"), 0)) == 1
    assert env.exists("MOW", "SEL", "2026-10-15", "", min_pages=3)
    assert not env.exists("MOW", "SEL", "2026-10-15", "max=1000")
    # ANY-конец и коридор цен — в пути.
    env.submit(SeriesRequest(None, "SEL", "2026-10-15", value_min=20000, value_max=40000), client="app")
    _run(env)
    key_any = env.index.get(None, "SEL", "2026-10-15", "min=20000&max=40000")["file_key"]
    assert "/origin=ANY/ANY-SEL__2026-10-15__min=20000,max=40000__" in key_any
    assert lake.parse_file_key(key_any)["params_key"] == "min=20000&max=40000"
    # Просят глубже, чем есть в неисчерпанной серии → не кэш.
    env.source.sizes[("MOW", "")] = [400, 400, 400]
    trunc = env.submit(SeriesRequest("MOW", None, "2026-10-15", max_pages=2), client="app")
    _run(env)
    assert trunc.done and not trunc.exhausted
    assert env.submit(SeriesRequest("MOW", None, "2026-10-15", max_pages=2), client="app").cached
    assert not env.submit(SeriesRequest("MOW", None, "2026-10-15", max_pages=3), client="app").cached


def test_empty_series_is_written_as_empty_file(env):
    env.source.sizes[("LED", "")] = [0]
    job = env.submit(SeriesRequest("LED", None, "2026-10-15"), client="crawl")
    _run(env)
    row = env.index.get("LED", None, "2026-10-15", "")
    assert job.done and row["tickets"] == 0 and row["file_key"].endswith("Z.parquet")
    assert env.writer.read(row["file_key"]) == []
    assert env.submit(SeriesRequest("LED", None, "2026-10-15"), client="app").cached


def test_refetch_keeps_history_as_new_file(env):
    env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="crawl")
    _run(env)
    first_key = env.index.get("SEL", None, "2026-10-15", "")["file_key"]
    later = datetime.now(timezone.utc) + timedelta(hours=2)
    env._now = lambda: later
    env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="crawl")
    _run(env)
    second_key = env.index.get("SEL", None, "2026-10-15", "")["file_key"]
    assert second_key != first_key and second_key.endswith(later.strftime("__%H-%M-%SZ.parquet"))
    assert f"/fetched={later:%Y-%m-%d}/" in second_key
    files = [f["key"] for f in env.index.files_oldest_first()]
    assert files == [first_key, second_key]   # старая копия осталась (история цен)


def test_stale_series_is_refetched(env):
    env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="crawl")
    _run(env)
    env._now = lambda: datetime.now(timezone.utc) + timedelta(hours=2)   # TTL = 1 ч
    job = env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="crawl")
    assert not job.cached
    _run(env)
    assert env.source.calls.count((("SEL", ""), 0)) == 2


def test_source_error_marks_series_and_is_not_cached(env):
    env.source.fail[("SEL", "")] = g.GraphQLError("city SEL not found")
    job = env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="app")
    _run(env)
    assert job.done and job.error and job.status == "error"
    res = env.result(job)
    assert res["error"] and res["tickets"] == []
    row = env.index.get("SEL", None, "2026-10-15", "")
    assert row["error"] == 1 and not env.exists("SEL", None, "2026-10-15", "")
    assert env.index.coverage()[0][6] is True  # флаг error в покрытии для сборщика
    # Повторный запрос идёт в источник заново.
    again = env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="app")
    assert not again.cached
    _run(env)
    assert again.done and not again.error and len(env.result(again)["tickets"]) == 3


def test_429_pauses_and_requeues_without_losing_pages(env):
    env.source.fail[("MOW", "SEL")] = g.RateLimited(retry_after=7)
    job = env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="app")
    t0 = env.clock()
    assert env.step() is job and job.pages == 0 and not job.done
    assert env.stats()["counters"]["http_429"] == 1
    assert env.step() is job and job.pages == 1
    assert env.clock() - t0 >= 7           # пауза Retry-After выдержана
    _run(env)
    assert job.done and job.pages == 3 and env.limiter.total_429 == 1


def test_network_error_retries_then_fails(env):
    import requests
    job = env.submit(SeriesRequest("SEL", None, "2026-10-15"), client="app")
    for _ in range(4):
        env.source.fail[("SEL", "")] = requests.ConnectionError("down")
        env.step()
    assert job.done and job.error.startswith("network") and env.stats()["counters"]["network_errors"] == 4


def test_retention_deletes_oldest_files(env):
    env.settings.lake_max_gb = 0  # 0 = без ретеншна
    days = ["2026-10-15", "2026-10-16", "2026-10-17"]
    for d in days:
        env.submit(SeriesRequest("MOW", "SEL", d), client="crawl")
        _run(env)
    files = env.index.files_oldest_first()
    assert len(files) == 3 and env.run_retention() == []
    total = env.index.files_bytes()
    env.settings.lake_max_gb = (total - 1) / (1024 ** 3)   # чуть меньше объёма → удалить старейший
    doomed = env.run_retention()
    assert doomed == [files[0]["key"]]
    assert not (Path(env.settings.lake_local_root) / files[0]["key"]).exists()
    assert env.index.get("MOW", "SEL", days[0], "") is None          # серия выпала из индекса
    assert env.index.get("MOW", "SEL", days[1], "") is not None
    assert len(env.index.files_oldest_first()) == 2


def test_reconcile_imports_unknown_files(env):
    env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="crawl")
    _run(env)
    key = env.index.get("MOW", "SEL", "2026-10-15", "")["file_key"]
    size = env.index.files_bytes()
    fresh = Engine(env.settings, env.store, Index(":memory:"), page_fn=env.source)
    assert fresh.reconcile_files() == 1
    imported = fresh.index.files_oldest_first()[0]
    assert imported["key"] == key and fresh.index.files_bytes() == size
    assert imported["created_at"] == lake.parse_file_key(key)["observed"].isoformat()


def test_ticket_round_trip_through_parquet(tmp_path):
    tickets = [g.normalize_ticket(t, "MOW", None, "2026-10-15") for t in FIXTURE["mow_any"]]
    tickets = [t for t in tickets if t is not None]
    assert tickets
    store = LocalStore(str(tmp_path))
    index = Index(":memory:")
    writer = lake.LakeWriter(store, index)
    sid = index.put("MOW", None, "2026-10-15", "", pages=1, exhausted=True, tickets=len(tickets))
    observed = datetime(2026, 9, 28, 16, 31, 35, tzinfo=timezone.utc)
    key = writer.write(sid, "MOW", None, "2026-10-15", "", tickets, observed)
    assert key == "tickets/fetched=2026-09-28/origin=MOW/MOW-ANY__2026-10-15__16-31-35Z.parquet"
    assert writer.read(key) == tickets
    assert lake.parse_file_key("tickets/observed=2026-09-28/part-x.parquet") is None
    assert lake.parse_file_key(key) == {"origin": "MOW", "destination": None, "day": "2026-10-15",
                                        "day_to": None, "params_key": "", "observed": observed}


def test_parse_legacy_date_layout_keys():
    old = lake.parse_file_key("tickets/date=2026-11-08/origin=XCR/XCR-ANY__to=2026-11-29__2026-09-30T07-48-26Z.parquet")
    assert (old["origin"], old["day"], old["day_to"], old["params_key"]) == ("XCR", "2026-11-08", "2026-11-29", "")
    assert old["observed"] == datetime(2026, 9, 30, 7, 48, 26, tzinfo=timezone.utc)
    corr = lake.parse_file_key("tickets/date=2026-10-15/origin=ANY/ANY-SEL__min=1,max=2__2026-09-28T16-32-01Z.parquet")
    assert (corr["origin"], corr["destination"], corr["day_to"], corr["params_key"]) == (None, "SEL", None, "min=1&max=2")
    new = lake.series_file_key(None, "SEL", "2026-10-15", "min=1&max=2", corr["observed"])
    assert new == "tickets/fetched=2026-09-28/origin=ANY/ANY-SEL__2026-10-15__min=1,max=2__16-32-01Z.parquet"
    assert lake.parse_file_key(new) == corr
    # Внутренние коды источника кириллицей (АУР, БИХ) — тоже по схеме.
    cyr = lake.parse_file_key("tickets/date=2026-09-28/origin=АУР/АУР-ANY__2026-09-28T18-33-46Z.parquet")
    assert (cyr["origin"], cyr["destination"], cyr["day"]) == ("АУР", None, "2026-09-28")
    moved = lake.series_file_key("АУР", None, cyr["day"], "", cyr["observed"])
    assert moved == "tickets/fetched=2026-09-28/origin=АУР/АУР-ANY__2026-09-28__18-33-46Z.parquet"
    assert lake.parse_file_key(moved)["origin"] == "АУР"


def test_repack_drops_links_keeps_row_groups(env):
    """Уплотнение: файл старше LAKE_REPACK_AFTER_HOURS переписан тем же ключом без ссылок,
    row group'ы и серии из индекса читаются как раньше, размер в индексе обновлён."""
    env.submit(SeriesRequest("MOW", None, "2026-10-15", day_to="2026-10-16"), client="crawl")
    env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="crawl")
    _run(env)
    files = env.index.files_oldest_first()
    before = {s: env.writer.read(*_placement(env, *s)) for s in [("MOW", None, "2026-10-15"), ("MOW", "SEL", "2026-10-15")]}
    assert all(t["link"] for ts in before.values() for t in ts)
    env.settings.compact_after_hours = 0              # иначе обычные файлы ждут склейки
    assert env.run_repack() == 0                      # ещё свежие
    later = datetime.now(timezone.utc) + timedelta(hours=49)
    env._now = lambda: later
    assert env.run_repack() == len(files)
    assert env.run_repack() == 0                      # повтор — ничего
    root = Path(env.settings.lake_local_root)
    for f in env.index.files_oldest_first():
        assert f["bytes"] == (root / f["key"]).stat().st_size
    for s, old in before.items():
        new = env.writer.read(*_placement(env, *s))
        assert [t["link"] for t in new] == [None] * len(old)
        assert [{**t, "link": None} for t in old] == new
    usage = env.index.files_by_day()
    assert sum(d["repacked"] for d in usage) == len(files)


def _placement(env, origin, dest, day):
    row = env.index.get(origin, dest, day, "")
    return row["file_key"], row["row_group"]


def test_repack_bytes_same_layout(env):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from collector.repack import repack_bytes
    env.submit(SeriesRequest("MOW", None, "2026-10-15", day_to="2026-10-17"), client="crawl")
    _run(env)
    key = env.index.files_oldest_first()[0]["key"]
    data = (Path(env.settings.lake_local_root) / key).read_bytes()
    new = repack_bytes(data)
    a, b = pq.ParquetFile(pa.BufferReader(data)), pq.ParquetFile(pa.BufferReader(new))
    assert a.schema_arrow == b.schema_arrow and a.num_row_groups == b.num_row_groups
    for i in range(a.num_row_groups):
        x, y = a.read_row_group(i), b.read_row_group(i)
        assert x.num_rows == y.num_rows and y.column("link").null_count == y.num_rows
        assert x.drop_columns(["link"]).equals(y.drop_columns(["link"]))


def test_retention_keeps_disk_free(env):
    """LAKE_MIN_FREE_GB: мало места на диске — удаляем старейшие, но не последние двое суток."""
    env.settings.lake_max_gb = 0
    env.settings.lake_min_free_gb = 10
    t0 = datetime.now(timezone.utc) - timedelta(days=5)
    for i, d in enumerate(["2026-10-15", "2026-10-16", "2026-10-17"]):
        moment = t0 + timedelta(days=2 * i)           # 5, 3 и 1 день назад
        env._now = lambda m=moment: m
        env.submit(SeriesRequest("MOW", "SEL", d), client="crawl")
        _run(env)
    env._now = lambda: datetime.now(timezone.utc)
    files = env.index.files_oldest_first()
    env.store.free_bytes = lambda: 20 * 1024 ** 3
    assert env.run_retention() == []
    env.store.free_bytes = lambda: 9 * 1024 ** 3      # не хватает ~1 ГБ: удаляется всё, что старше 2 суток
    assert env.run_retention() == [files[0]["key"], files[1]["key"]]
    assert [f["key"] for f in env.index.files_oldest_first()] == [files[2]["key"]]


def _lake_rows(root, keys):
    import pyarrow as pa
    import pyarrow.parquet as pq
    rows = []
    for k in keys:
        meta = lake.parse_file_key(k)
        t = pq.ParquetFile(root / k).read()
        for r in t.to_pylist():
            rows.append({**r, "link": None, "observed_at": meta["observed"].isoformat(timespec="seconds")})
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True))


def _two_snapshot_day(env):
    """Два прохода за один день загрузки (5 дней назад): MOW→ANY окном, MOW→SEL, пустой LED,
    плюс серия с коридором цен. Возвращает момент первого прохода."""
    day0 = (datetime.now(timezone.utc) - timedelta(days=5)).replace(hour=8, minute=0, second=0, microsecond=0)
    for h in (0, 2):
        env._now = lambda m=day0 + timedelta(hours=h): m
        env.submit(SeriesRequest("MOW", None, "2026-10-15", day_to="2026-10-16"), client="crawl", ttl_seconds=0)
        env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="crawl", ttl_seconds=0)
        env.submit(SeriesRequest("LED", None, "2026-10-15"), client="crawl", ttl_seconds=0)   # пусто
        _run(env)
    env.submit(SeriesRequest("MOW", "SEL", "2026-10-15", value_max=99999), client="crawl", ttl_seconds=0)
    _run(env)
    return day0


def test_compact_merges_day_of_city(env, monkeypatch):
    """Склейка: обычные файлы дня загрузки и города — один файл с теми же строками (без ссылок),
    снимки (и пустые) — в метаданных; файлы с параметрами не трогаются; серии читаются."""
    from collector import compact
    monkeypatch.setattr(compact, "SMALL_CITY_BYTES", 0)   # все города — «крупные»
    root = Path(env.settings.lake_local_root)
    day0 = _two_snapshot_day(env)
    keys = [f["key"] for f in env.index.files_oldest_first()]
    plain = [k for k in keys if compact.group_of(k)]
    params = [k for k in keys if not compact.group_of(k)]
    assert len(plain) == 6 and len(params) == 1
    before_rows = _lake_rows(root, [k for k in plain if "/origin=MOW/" in k])
    latest = env.writer.read(*_placement(env, "MOW", "SEL", "2026-10-15"))

    env._now = lambda: day0 + timedelta(hours=40)       # день ещё не «остыл»
    assert env.run_compact() == 0
    env._now = lambda: day0 + timedelta(hours=70)
    assert env.run_compact() == 2                       # MOW и LED
    assert env.run_compact() == 0
    fetched = day0.date().isoformat()
    mow, led = compact.compact_key(fetched, "MOW"), compact.compact_key(fetched, "LED")
    left = sorted(f["key"] for f in env.index.files_oldest_first())
    assert left == sorted([mow, led, *params])
    assert sorted(str(p.relative_to(root)) for p in root.rglob("*.parquet")) == left
    assert _lake_rows(root, []) == [] and before_rows
    import pyarrow.parquet as pq
    got = sorted(pq.ParquetFile(root / mow).read().to_pylist(), key=lambda r: json.dumps(r, sort_keys=True))
    assert got == before_rows
    snaps = compact.read_meta(str(root / mow))["snapshots"]
    assert len(snaps) == 4 and {s["destination"] for s in snaps} == {None, "SEL"}
    assert {(s["day"], s["day_to"]) for s in snaps if s["destination"] is None} == {("2026-10-15", "2026-10-16")}
    assert len(compact.read_meta(str(root / led))["snapshots"]) == 2
    # серия — из склеенного файла по series_id
    assert env.index.get("MOW", "SEL", "2026-10-15", "")["row_group"] == -1
    row = env.index.get("MOW", "SEL", "2026-10-15", "")
    key = lambda t: json.dumps(t, sort_keys=True)     # порядок в склеенном — по рейсам
    assert sorted(env._load(row), key=key) == sorted(({**t, "link": None} for t in latest), key=key)
    usage = env.index.files_by_day()
    assert sum(d["files"] for d in usage) == 3 and sum(d["repacked"] for d in usage) == 2
    assert {f["key"]: f["bytes"] for f in env.index.files_oldest_first()}[mow] == (root / mow).stat().st_size
    # потерянный индекс: склеенный файл узнаётся по имени
    idx = Index(":memory:")
    idx.import_files((str(p.relative_to(root)), p.stat().st_size) for p in root.rglob("*.parquet"))
    imported = {f["key"]: f for f in idx.files_oldest_first()}
    assert imported[mow]["created_at"].startswith(fetched)
    assert idx.compact_day_files("9999-01-01") is None


def test_compact_small_cities_share_file(env):
    """Мелкие города дня — одним общим файлом: строки по городам, снимки с городом в метаданных."""
    from collector import compact
    import pyarrow.parquet as pq
    root = Path(env.settings.lake_local_root)
    day0 = _two_snapshot_day(env)
    plain = [f["key"] for f in env.index.files_oldest_first() if compact.group_of(f["key"])]
    before_rows = _lake_rows(root, plain)
    env._now = lambda: day0 + timedelta(hours=70)
    assert env.run_compact() == 1
    shared = compact.compact_key(day0.date().isoformat(), compact.SMALL)
    assert compact.parse_compact_key(shared) == {"fetched": day0.date().isoformat(), "origin": compact.SMALL}
    assert sum(1 for f in env.index.files_oldest_first() if compact.group_of(f["key"])) == 0
    assert not (root / "tickets" / f"fetched={day0.date().isoformat()}" / "origin=LED").exists()   # пустая папка убрана
    t = pq.ParquetFile(root / shared).read()
    got = sorted(t.to_pylist(), key=lambda r: json.dumps(r, sort_keys=True))
    assert got == before_rows
    origins = t.column("origin").to_pylist()
    assert origins == sorted(origins)
    snaps = compact.read_meta(str(root / shared))["snapshots"]
    assert sorted({s["origin"] for s in snaps}) == ["LED", "MOW"] and len(snaps) == 6
    row = env.index.get("MOW", "SEL", "2026-10-15", "")
    assert row["file_key"] == shared and len(env._load(row)) == 837


def test_compact_resumes_after_crash(env):
    """Склеенный файл уже в учёте, а исходные остались (обрыв перед удалением) — их просто
    удаляем, склеенный не перезаписываем."""
    from collector import compact
    root = Path(env.settings.lake_local_root)
    day0 = (datetime.now(timezone.utc) - timedelta(days=5)).replace(hour=8, minute=0, second=0, microsecond=0)
    env._now = lambda: day0
    env.submit(SeriesRequest("MOW", "SEL", "2026-10-15"), client="crawl")
    _run(env)
    key = env.index.files_oldest_first()[0]["key"]
    data = (root / key).read_bytes()
    env._now = lambda: day0 + timedelta(hours=70)
    assert env.run_compact() == 1
    (root / key).parent.mkdir(parents=True, exist_ok=True)
    (root / key).write_bytes(data)
    env.index.import_files([(key, len(data))])
    assert env.run_compact() == 0
    assert not (root / key).exists()
    assert [f["key"] for f in env.index.files_oldest_first()] == [compact.compact_key(day0.date().isoformat(), compact.SMALL)]
