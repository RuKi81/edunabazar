# Заметки для агентов

## Тесты и проверки (локально, Windows)

- Интерпретатор — системный `python` (3.14); в `.venv` и `.venv313` нет
  зависимостей проекта.
- Тесты: `python manage.py test agrocosmos my_fields legacy --keepdb --noinput`
  (нужен локальный PostgreSQL + PostGIS из `.env`). Один модуль:
  `python manage.py test agrocosmos.tests.test_report_country --keepdb --noinput`.
- Перед запуском выставить `PYTHONUTF8=1` и `PROJ_LIB` на PROJ от OSGeo4W
  (`%LOCALAPPDATA%\Programs\OSGeo4W\share\proj`). С системным `PROJ_LIB`
  (PostGIS) падают ~30 тестов с пересчётом площадей/проекций
  (`my_fields.tests.test_api`, `agrocosmos.tests.test_import_vector`) — это
  окружение, не код.
- `--parallel` локально не работает (нет `tblib`); в CI работает.
- Линтер: `python -m flake8 agrocosmos my_fields legacy` (конфиг `.flake8`).
  В CI блокируют два шага: `flake8 . --extend-ignore=E1,E2,E3,E501,C901` и сложность не выше 10 для
  сервисов и вьюх — `flake8 legacy my_fields agrocosmos/views agrocosmos/services enb_django
  --select=C901 --max-complexity=10 --extend-exclude=legacy/management/commands/import_legacy_dump.py`.
  Перед пушем запускать оба.
- Миграции: `python manage.py makemigrations --check --dry-run` — проверяется в CI.
- Локальная dev-БД отстала по миграциям: проверять на ней отчёты и карты нельзя.
  Страницы проверяются на тестовой БД (`StaticLiveServerTestCase` + Playwright).

## Код

- Окончания строк в рабочей копии смешанные (часть файлов CRLF) — при правке
  сохранять те, что есть в файле.
- Агрокосмос многострановой: `Region.country`, реестр
  `agrocosmos/services/countries.py`. Выборки регионов без явной страны
  должны фильтроваться по России (`DEFAULT_COUNTRY`).

- Слой «Земельные участки (НСПД)» на `/me/gis`: картинки проксирует и кэширует
  nginx (`location = /me/gis/nspd/36048/wms` в `deploy/nginx.conf`, гейт —
  `my_fields.api.nspd_tiles_auth` через `auth_request`); атрибуты по клику и
  поиск по кадастровому номеру идут через Django (`my_fields/services/nspd.py`).
  Локально без nginx слой пустой; в браузерных тестах подменять и
  `/me/gis/nspd/**`, и `/me/gis/api/nspd/**` (иначе пойдут запросы в НСПД).
- НСПД банит IP за частые запросы, а IP сервера общий для всех. Любое новое
  обращение к НСПД — только через `services/nspd.py` (лимит частоты +
  предохранитель на 403), не в обход и не пачками.

- Боевой прогноз урожайности считает `forecast_yield` (`services/yield_forecast.py`):
  тренд субъекта + поправка по погоде, с августа и по NDVI; модель строится в
  момент расчёта и применяется, только если на истории она точнее тренда.
  Старые `train_yield_model` / `predict_yield` в расписании не участвуют.
- Прогноз урожайности: изменения признаков и модели проверять командой
  `python manage.py backtest_yield` (только читает БД) — точность по датам
  прогноза против прогноза «по тренду». Ряды MODIS в `DistrictNdviSeries`
  датированы серединой 16-дневного композита, поэтому «данные на дату» — это
  `yield_features.truncate_as_of`, а не фильтр `acquired_date <= дата`.

- Погода для прогноза урожайности — `RegionWeatherDaily` (ERA5-Land, сутки ×
  субъект, среднее по пашне), команда `fetch_weather`: с `--date-from` грузит
  архив, без него догружает новые сутки (cron). Табличные запросы к Earth
  Engine (`getInfo`) — через `gee_client.get_info`: общий лимит частоты и метрики.
  Архив по странам KZ/BY/TR/IR/EG догружен до 1980 года (по RU — с 2000):
  страновой прогноз учится на истории с 1961 (FAOSTAT).

- Страновой прогноз урожайности (KZ, BY, TR, IR, EG): эталон — FAOSTAT в
  `CropYieldStat` со скоупом `country` (команда `import_fao_yield`), погода —
  среднее по субъектам страны с весом «пашня» (`services/yield_country.py`),
  признаки привязаны к уборочному месяцу страны. Бэктест:
  `backtest_yield --country-level`, расчёт: `forecast_yield --country-level`.
  Модель общая (pooled); поправка применяется, только если навык страны ≥
  `MIN_SKILL_PCT`, иначе — чистый тренд (Египет так и работает: орошение).

- Прогноз по субъектам других стран: `forecast_yield --country KZ` и
  `backtest_yield --country KZ` (эталон — нацстатистика, для Казахстана
  `import_kazakhstan_yield`). Там модель только погодная и применяется к
  субъекту, лишь если на его истории она точнее тренда; модели всех стран
  лежат в скоупе `national`, страна — в `diagnostics['country']`
  (`yield_forecast.production_models`). Выборки `YieldForecast` по субъектам
  фильтровать по `region__country`.

- Турция, Иран, Египет: эталон по субъектам — снимок FEWS NET в
  `agrocosmos/fixtures/fews/` (`import_fews_yield --snapshot`; с сервера API
  не отвечает, снимок обновляется `--save-snapshot` с рабочей машины).
  Признаки и даты прогноза там считаются от уборочного месяца страны
  (`yield_weather.RegionalSeason`), а не по российскому календарю. Погодная
  модель точнее тренда только в засушливых провинциях Турции; в Иране,
  Египте и Китае остаётся тренд субъекта. Китай не на мониторинге: погода
  загружена разово архивом (среднее по территории провинции, без маски
  пашни), странового прогноза нет. Стенд для подбора признаков —
  `sandbox/regional_lab.py` (нужна выгрузка погоды с прода).

## Деплой

- Push в `main` → CI (flake8, тесты) → автодеплой на VM1; см. `ARCHITECTURE.md` §10.
- Автодеплой пересоздаёт контейнер `web`: фоновые процессы внутри него
  (например, `fetch_weather` на много часов, запущенный через `exec -d`)
  умирают. Долгие загрузки не запускать вплотную к пушу; команда идемпотентна
  и продолжает с места остановки при повторе.
