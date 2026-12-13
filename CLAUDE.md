# Flight Scanner — заметки для агентов

## Деплой и проверка изменений

**Пока у нас нет dev-окружения — изменения проверяются только на проде, поэтому
готовый PR всегда мержим в `main`.**

- «dev-окружение» здесь = отдельный **доступный из интернета** стенд (staging),
  куда можно выкатить и посмотреть. Локальный запуск на компьютере **не считается**
  dev-окружением.
- Такого стенда сейчас нет. Единственный способ увидеть изменения «вживую» —
  выкатить их на прод.
- Поэтому рабочий цикл: ветка → PR → **мерж в `main`**. Мерж в `main` запускает
  автодеплой (GitHub Actions `.github/workflows/deploy.yml` собирает образы →
  Container Registry → VM подхватывает таймером `flights-update`, ~2 мин) и
  изменения появляются на `https://flights.sereshotes.dev`.
- Не оставляй проверенный PR висеть черновиком «на потом»: без dev-стенда это
  единственный путь довести изменение до проверки. Мержим (после того как
  typecheck/сборка/локальная логика зелёные).

Когда появится настоящий dev-стенд (задеплоенный staging), это правило пересмотрим:
проверять на staging, а в `main` мержить уже после ревью.

## Полезное

- Архитектура и фазы — `docs/PLAN.md`; локальный запуск — `docs/RUN.md`.
- Коллектор и Parquet-озеро (очередь к GraphQL с приоритетами app > crawl, лимит
  ручки, серии в S3, индекс, ретеншн, фазы 1–5) — `docs/COLLECTOR.md`. На VM контейнеры:
  `planner` (**Rust**, крейт `planner/`, axum `/api/*`), `dynamics` (бинарник
  `flights-dynamics` того же крейта и образа: только `/api/dynamics`, `/api/airports`, `/api/health`;
  Caddy шлёт ему `/api/dynamics`), `collector` (Python, порт 8001,
  единственный с токеном и S3), `crawler` (Python, фоновый обход по календарю: курсор идёт по дням вылета на 180
  дней, на каждом дне — все города, по кругу; только HTTP к коллектору) + `web`. Склад билетов (текущее состояние серий X→ANY)
  живёт в памяти `planner` (`lakestore.rs`/`lakesync.rs`, `docs/TICKETS.md`): читает озеро
  из S3 сам (только список и GET), снапшот `data/store.snap`; сервис `tickets` с Postgres
  удалён 01.10.2026. VM: 2 vCPU, 8 ГБ, диск 100 ГБ, статический IP.
  Прод-compose `deploy/compose.prod.yml` едет в образе planner; на уже созданной
  VM один раз запускается `deploy/vm-migrate.sh`.
- Дашборд «Flights · Коллектор» — в общей Grafana observatory
  (https://grafana.sereshotes.dev, папка «Flights»). VM observatory сама берёт с main
  `analytics/observatory.yaml`, SQL и дашборды (`analytics/README.md`); руками ничего не заливается.
- Все ручки Travelpayouts/Aviasales (GraphQL-схема, REST Data API, Search API, справочники, лимиты) — `docs/travelpayouts/README.md`.
- Инфраструктура прод-деплоя (Terraform + cloud-init + registry) — `infra/terraform/`.
  State — в бакете `sereshotes-flights-tfstate` (локально `./tf.sh plan|apply`). GitHub Actions
  ходят в Yandex Cloud без ключей (OIDC-федерация, environment `prod` = только `main`), секреты —
  в Lockbox. Без SSH (облачная сессия): `gh workflow run ops.yml -f command='…'` (команда на VM),
  `gh workflow run terraform.yml -f command=plan|apply`; логи публичные — секреты не печатать.
- Фронтенд: Vite + React + TS (`frontend/`), только планировщик: `pages/PlanPage`
  (`/`, запрос) → `pages/CombosPage` (`/combos/:job`) → `pages/RoutesPage`
  (`/routes/:job`); общее — `frontend/src/planner/` (запрос `query.ts`, API `api.ts`).
- Динамика цены — отдельная страница `/dynamics` (`pages/DynamicsPage`, `frontend/src/dynamics/`)
  и ручка `GET /api/dynamics?origin&destination&from&to&history` (`planner/src/dynamics.rs`).
  С 09.12.2026 её обслуживает отдельный процесс `flights-dynamics` (`planner/src/bin/flights-dynamics.rs`,
  `api::dynamics_router`, порт 8002): без склада, джоб и коллектора, аэропорт → город — по
  `core/geo.json`, автокомплит — по `core/airport_network.json` (в репозитории с 09.12.2026,
  OurAirports, `scripts/build_airports.py`; без файла — по `core/city_names.json`). Так
  динамику можно поднять отдельно от планировщика (домашний сервер владельца: коллектор +
  краулер + динамика + та же статика, страницы планировщика там не работают). У планировщика
  ручка осталась (совместимость). Горячие направления краулера (`CRAWL_HOT_ROUTES`,
  `docs/COLLECTOR.md`) обновляются чаще общего прохода — у них больше снимков для динамики.
  Сама ручка:
  история цены направления по снимкам озера — каждый файл X→ANY (и X→Y) без коридора цен,
  чьё окно задевает дни вылета (≤ 31), = снимок на момент загрузки. Читает S3 сам (список
  `tickets/fetched=<день>/origin=<город>/` за `history` дней; из файла — хвост с футером и
  Range-запросы только нужных колонок и row group'ов дней, без `link`/`transfer_points_json`),
  со складом и джобами не связана. Считает в фоне: ответ `{pending, done, total}`, фронт
  опрашивает; кэш ответа 10 мин, выжимок файлов — 600 тыс. строк. Фильтры, режимы
  («самая низкая цена» / «конкретный рейс»), виды (один график, рядом, неделя, календарь,
  тепловая карта во времени, таблица по дням / 6 ч / 3 ч / снимкам, лента изменений, по дням вылета, один день, все сразу), форматы (линия, ступеньки, область,
  точки, столбики, коридор) и шкалу ₽/% считает фронт. Сдвиг цены меньше 0,5% (пересчёт валют) изменением не считается
  (`NOISE` в `frontend/src/dynamics/data.ts`).
  Объём озера — страница `/lake` (`pages/LakePage`): `GET /api/lake` → коллектор `/v1/lake/usage`
  (индекс файлов по дням загрузки, потолок `LAKE_MAX_GB`).
  Файлы старше 48 ч коллектор уплотняет (`collector/repack.py`: `link` = null, схема и row group'ы
  прежние) — «файл неизменяем» верно для всех колонок, кроме `link`.

## Планировщик v2 (docs/PLANNER_V2.md)

Единый запрос `PlanQuery` (`planner/src/planquery.rs`; скелет + фильтры городов/плеч/длины
поездки, `maxResults`; бюджет `maxCost` удалён 01.10.2026): `POST /api/plan/run` → джоба = рейсы по
остановкам (ключ `collect_key` — виды, города, окна, радиус; TTL сутки). Сбор (`collect.rs`):
рейсы — из склада билетов в памяти планировщика (`lakestore`, одна выборка на плечо:
X→ANY, ANY→Y, пара, ANY→ANY — после плеч с городом, сужен городами соседних плеч), серии
«направление × день» через коллектор/GraphQL — только за городами и днями без покрытия
в складе; все фильтры — при чтении: параметр `f` (JSON фильтров) у `GET /api/plan/jobs/{id}`,
`…/combos`, `…/routes` — вид под фильтры стыкуется из сохранённых рейсов в фоне
(этап «Стыковка»), кэш в памяти по `(джоба, view_key)`. Рейсы джобы — колонками
(`flightcols.FlightCols`), собираются копированием горячих колонок склада без разбора билетов
(доли секунды; `docs/TICKETS.md`), держатся в памяти (вытесненная джоба собирается заново,
на диск не пишутся); полный рейс — только для результата. `…/routes?offset&limit&combos=`
— страница маршрутов (полные сегменты: багаж, пересадки, hidden-city). Фильтры
плеча применяются до перебора, городов — внутри A*, длина поездки — при выдаче.
Старый `POST /api/plan/gather` = тот же запуск с открытыми фильтрами. Наборы
городов считает бэк (`planner/src/overview.rs`, этап «combos» джобы) — только
`COMBOS_TOP` = 1000 самых дешёвых по minPrice, ветки дороже K-го отсекаются по той же
нижней оценке хвоста, что у A* (`truncated` в ответе, если наборов больше) —
`…/combos?sort&offset&limit` (сортировки count/transfers — внутри этой тысячи). «Любой» — и первой/последней
остановкой, хоть все сразу (плечо без городов — весь склад за дни плеча); несколько
«любых» подряд разрешены (с 01.10.2026, рейсы из склада); предохранители (потолок суммарной ширины окон
`MAX_TOTAL_WINDOW_DAYS` убран 02.10.2026): перебор маршрутов ≤ `MAX_SEARCH_STEPS` (3 млн,
джоба падает с понятным текстом), обход наборов ≤ `MAX_COMBO_STEPS` (2 млн, `incomplete`),
потолка рейсов в джобе нет (с 02.10.2026; ~0,3–0,6 КБ на рейс на проде, `docs/TICKETS.md`) —
память ограничивает контейнер планировщика (`mem_limit` 10 ГБ из 12 в `deploy/compose.prod.yml`):
кончилась — docker поднимает только его, склад — из снапшота за ~10 с. Фронт ничего не считает: запрос в URL, страницы
результата поллят `/api/plan/jobs/{id}` (прогресс + сводка) и листают
`/combos` и `/routes` с бэка.

Пропуск остановки (с 02.10.2026): `stops[].skip` + условия перелёта в обход `cities[].bypass`;
плечи в обход собираются отдельными плечами джобы (`stops::leg_specs`), перебор и наборы — по
каждому варианту маршрута (`search::variants`), выдача — общим списком по цене (`search::Routes`);
у маршрута и набора — `skipped`, у набора — `key` (коды + метка варианта: `MOW-TBS~s1`).
Блок любых городов «от–до» (`stops[].count` у «любой» между городами, до 3): общее окно,
пребывание — к каждому, `cities[].flights` — ко всем перелётам блока; одно плечо сбора внутри
блока, варианты — по числу городов (метка `~n2`); вариантов ≤ 16 (`stops::plan_error`;
docs/PLANNER_V2.md).

Переезд в соседний город (`core/nearby.py`): у остановки `stops[].radiusKm` —
прилетели в a, улетаем из d, если d == a или ≤ радиуса (центры городов, `core/geo.json`
из справочников Travelpayouts, пересобрать `scripts/build_geo.py`), хотя бы один из
них — город остановки, запас на переезд `HOP_MIN_GAP_MIN` (4 ч). Соседи добавляются
в сбор (`planner.collect_view`) — оценка растёт; на карточке `stops[].departFrom`.
Ключ набора городов — города прилёта (первый — реальный город вылета).

## GraphQL Data API (`core/graphql_api.py`)

`prices_one_way` — все билеты на дату с сегментами, пересадками и багажом
(REST `prices_for_dates` отдаёт один самый дешёвый билет на направление).
Работают `город → ANY` и `ANY → город`, страна→город, город→страна; ANY→страна,
страна→страна и запрос без обоих концов — ошибка 400 (хотя бы один конец — город).
Лимит 400 на страницу, 60 запросов/мин, `offset + limit` ≤ 15 000. `grouping` по умолчанию
`DATES` (один самый дешёвый билет на дату!) — для всех билетов нужен `NONE`; любая
группировка = минимум на группу (docs/travelpayouts/FINDINGS.md).
Без ценового коридора первые страницы ANY-запроса — дешёвая ближняя Россия/СНГ,
поэтому `value_min/value_max` обязательны для разумного объёма. `trip_duration`
приходит 0 — длительность считаем по сегментам. На проде серии получает коллектор
(`COLLECTOR_URL`, свежесть сутки, озеро в S3); без него планировщик ходит в GraphQL
сам и кэширует серии в памяти (`planner/src/graphql.rs`, `hot.rs`). Проверить руками:

```sh
poetry run python scripts/fetch_tickets.py MOW SEL 2026-10-15
poetry run python scripts/fetch_tickets.py MOW - 2026-10-15 --min 20000 --max 40000   # MOW → ANY
```

Тесты: планировщик — `cd planner && cargo test` (юнит-тесты модулей + сквозной
`tests/e2e.rs` с моком коллектора); коллектор/краулер — `PYTHONPATH=. poetry run pytest -q`
(venv worktree может быть пустым — тогда python из venv основного checkout). План
перехода планировщика на GraphQL — `docs/PLANNER_V2.md`.

## Планировщик на Rust (`planner/`, 2026-09-30)

Сервис `flights-planner` (axum + tokio, arrow/parquet, reqwest) повторяет
контракт и семантику Python-планировщика один в один: те же `/api/*`; рейсы джоб — в
памяти, SQLite нет с 02.10.2026 — джобы в памяти + JSON-файл на джобу
`plan_jobs/<job>.json`, кэш серий прямого режима — в памяти (`hot.rs`)
(Python-планировщик `api/` + `storage/` + планировочные модули `core/` удалены 30.09.2026;
в `core/` остались только общие с коллектором `graphql_api`, `collector_client`,
`series_arrow`). Модули: `stops` (остановки, окна, оценка), `collect`
(сбор серий, hidden-city), `search` (ленивый A*, компактный результат, маршруты
наборов), `overview` (наборы городов, динамика по префиксам), `planquery` (фильтры,
хэши `collect_key`/`view_key` — те же sha1, что у Python), `collector` (клиент коллектора,
Arrow IPC), `graphql` (прямой режим), `worker` (джоба, этапы), `api` (HTTP, кэш видов).
Переменные: `FLIGHT_DB`, `COLLECTOR_URL`, `PORT`, `GEO_PATH`, `CITY_NAMES_PATH`,
`AIRPORT_NETWORK_PATH`, `TRAVELPAYOUTS_TOKEN` (без коллектора). Образ —
`deploy/Dockerfile.planner` (multi-stage, `rust:1-slim-bookworm` → `debian:bookworm-slim`).

## Что удалено 2026-09-27 (шаг 6 планировщика v2)

Классический поиск «туда-обратно» (`core/aggregate`, `core/trip_builder`,
`core/collector` REST, `/api/search`, `/api/routes`), граф пересадок и сбор
X→ANY (`core/transfer_graph`, `core/anyscan`, `scripts/scan_any.py`,
`/api/graph/*`), CLI-скрипты в корне, `web/`. Их заменяют GraphQL-сбор и
планировщик v2. Контейнер `flights-scan` на VM (если ещё крутится) работает
из смонтированной копии старого кода — его можно остановить:
`ssh ubuntu@93.77.186.45 'sudo docker rm -f flights-scan'`. Карта аэропорт→город —
из склада билетов в памяти (`lakestore::airport_city_map`); `quotes` и SQLite удалены 02.10.2026.
Разбор ссылки Aviasales (`t=`, `static_fare_key`) — `core/linkinfo.py`.
