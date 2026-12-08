"""Загрузка суточной погоды ERA5-Land по субъектам в ``RegionWeatherDaily``.

Без ``--date-from`` команда догружает новые сутки после последних
загруженных (так её запускает cron); субъекты, у которых архива нет или он
не догружен до последних недель, пропускаются. С ``--date-from`` грузится
архив; повторный запуск с той же датой продолжает с места остановки.

Примеры:
    # Проверка запроса: 10 суток по одному субъекту, в БД ничего не пишется
    python manage.py fetch_weather --region-id 45 --date-from 2024-07-01 --dry-run

    # Архив по всем странам на мониторинге (долго: тысячи запросов к Earth Engine)
    python manage.py fetch_weather --date-from 2000-01-01

    # Архив по одной стране
    python manage.py fetch_weather --country KZ --date-from 2000-01-01

    # Ежедневная догрузка (cron)
    python manage.py fetch_weather
"""
from __future__ import annotations

import time
from collections import defaultdict
from datetime import date, timedelta

from django.core.management.base import BaseCommand, CommandError
from django.db.models import Count, Max, Min

from agrocosmos.models import Region, RegionWeatherDaily
from agrocosmos.services.countries import MONITORED_COUNTRIES, normalize_country
from agrocosmos.services.satellite_gee import GEEError
from agrocosmos.services.weather_era5 import (
    ARCHIVE_START, MAX_CHUNK_DAYS, fetch_daily, plan_batches, region_plans,
    request_size_bytes, store_rows,
)

# Отрезок короче не сокращается: если не прошёл и он, дело не в объёме запроса.
MIN_CHUNK_DAYS = 8
DRY_RUN_DAYS = 10
# Догрузка без --date-from закрывает только недавний хвост: если архив
# обрывается раньше, его загрузка ещё идёт или прервана, и ежедневный cron
# не должен запускать вторую многочасовую загрузку рядом с первой.
MAX_TOP_UP_DAYS = 60
# Сбой связи с Earth Engine: столько раз подряд ждём и повторяем запрос.
NETWORK_RETRIES = 10
NETWORK_RETRY_WAIT_SEC = 60
_NETWORK_ERROR_MARKERS = (
    'httpsconnectionpool', 'httpconnectionpool', 'max retries exceeded',
    'network is unreachable', 'name resolution', 'connection aborted',
    'connection reset', 'connection refused', 'remotedisconnected',
    'read timed out', 'connecttimeout',
)


def _is_network_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return any(marker in message for marker in _NETWORK_ERROR_MARKERS)


def _iso_date(value: str) -> date:
    return date.fromisoformat(value)


class Command(BaseCommand):
    help = 'Загрузка суточной погоды ERA5-Land по субъектам (Google Earth Engine)'

    def add_arguments(self, parser):
        parser.add_argument(
            '--country', default='',
            help='Код страны (RU, KZ, …); по умолчанию все страны на мониторинге',
        )
        parser.add_argument('--region-id', type=int, default=None, help='Один субъект')
        parser.add_argument(
            '--date-from', type=_iso_date, default=None,
            help=f'Начало архива ГГГГ-ММ-ДД (обычно {ARCHIVE_START}); '
                 'без него — догрузка после последних загруженных суток',
        )
        parser.add_argument(
            '--date-to', type=_iso_date, default=None,
            help='Конец периода ГГГГ-ММ-ДД (по умолчанию сегодня)',
        )
        parser.add_argument(
            '--overwrite', action='store_true',
            help='С --date-from: перезагрузить период, даже если он уже загружен',
        )
        parser.add_argument(
            '--dry-run', action='store_true',
            help=f'Запросить первые {DRY_RUN_DAYS} суток первой пачки субъектов '
                 'и показать сводку; в БД ничего не писать',
        )

    def handle(self, *args, **opts):
        regions = self._select_regions(opts)
        date_from = opts['date_from']
        date_to = opts['date_to'] or date.today()

        starts = self._start_days(regions, date_from, date_to, overwrite=opts['overwrite'])
        no_archive = [r for r in regions if starts[r.pk] is None]
        by_start: dict[date, list[int]] = defaultdict(list)
        for region in regions:
            start = starts[region.pk]
            if start is not None and start <= date_to:
                by_start[start].append(region.pk)

        self.stdout.write(self.style.MIGRATE_HEADING('═══ Погода ERA5-Land ═══'))
        self.stdout.write(
            f'  Субъектов: {len(regions)}, к загрузке: {sum(map(len, by_start.values()))}, '
            f'период по {date_to}'
        )
        if no_archive:
            self.stdout.write(self.style.WARNING(
                f'  Архива нет или он не догружен (пропущены): {len(no_archive)} — '
                f'загрузите его запуском с --date-from {ARCHIVE_START}'
            ))
        if not by_start:
            self.stdout.write('  Новых суток нет.')
            return

        stats = {'rows': 0, 'requests': 0, 'by_area': {}, 'loaded': set(), 'failed': {}}
        for start in sorted(by_start):
            started = time.monotonic()
            plans = region_plans(Region.objects.filter(pk__in=by_start[start]))
            batches = plan_batches(plans)
            self.stdout.write(
                f'  Территории подготовлены за {time.monotonic() - started:.0f} с '
                '(площадь пашни по районам, границы)'
            )
            for number, batch in enumerate(batches, 1):
                self.stdout.write(
                    f'  Пачка {number}/{len(batches)} с {start}: субъектов {len(batch)}, '
                    f'территорий {sum(len(plan.zones) for plan in batch)}, '
                    f'границы {request_size_bytes(batch) / 1e6:.2f} МБ'
                )
                if opts['dry_run']:
                    self._dry_run(batch, start, date_to)
                    return
                self._load_batch(batch, start, date_to, stats)

        self._print_summary(stats, by_start)
        if stats['failed']:
            raise CommandError(
                f'Не загружено субъектов: {len(stats["failed"])}. '
                'Повторный запуск продолжит с места остановки.'
            )

    # ── Выбор субъектов и периода ────────────────────────────────────
    def _select_regions(self, opts) -> list[Region]:
        regions = Region.objects.defer('geom').order_by('name')
        if opts['region_id'] is not None:
            regions = regions.filter(pk=opts['region_id'])
        elif opts['country']:
            country = normalize_country(opts['country'])
            if country is None:
                raise CommandError(f'Неизвестная страна: {opts["country"]}')
            regions = regions.filter(country=country)
        else:
            regions = regions.filter(country__in=MONITORED_COUNTRIES)
        regions = list(regions)
        if not regions:
            raise CommandError('Субъекты не найдены.')
        return regions

    @staticmethod
    def _start_days(regions, date_from, date_to, *, overwrite) -> dict[int, date | None]:
        """С каких суток грузить каждый субъект; ``None`` — пропустить.

        Архив считается загруженным от ``date_from`` до последних суток,
        только если в нём нет пропусков: иначе он грузится заново.
        """
        loaded = RegionWeatherDaily.objects.filter(region__in=regions)
        if date_from is not None:
            loaded = loaded.filter(day__gte=date_from)
        spans = {
            row['region_id']: row
            for row in loaded.values('region_id').annotate(
                n=Count('id'), first=Min('day'), last=Max('day'),
            )
        }
        starts: dict[int, date | None] = {}
        for region in regions:
            span = spans.get(region.pk)
            next_day = span['last'] + timedelta(days=1) if span else None
            if date_from is None:
                recent = span is not None and (date_to - span['last']).days <= MAX_TOP_UP_DAYS
                starts[region.pk] = next_day if recent else None
                continue
            complete = (
                span is not None and not overwrite and span['first'] == date_from
                and span['n'] == (span['last'] - span['first']).days + 1
            )
            starts[region.pk] = next_day if complete else date_from
        return starts

    # ── Загрузка ─────────────────────────────────────────────────────
    def _load_batch(self, batch, start, date_to, stats) -> None:
        """Загрузить пачку субъектов отрезками, от ранних суток к поздним.

        Если Earth Engine вернул ошибку, отрезок сокращается вдвое и
        остаётся таким до конца пачки. При ошибке на минимальном отрезке
        пачка останавливается: более поздние отрезки оставили бы в архиве
        пропуск.
        """
        names = {plan.region_id: plan.name for plan in batch}
        days = MAX_CHUNK_DAYS
        cursor = start
        network_failures = 0
        while cursor <= date_to:
            chunk_to = min(cursor + timedelta(days=days - 1), date_to)
            started = time.monotonic()
            stats['requests'] += 1
            try:
                rows = fetch_daily(batch, cursor, chunk_to)
            except GEEError as exc:
                if _is_network_error(exc):
                    # Сбой связи — не повод сокращать отрезок: ждём и повторяем.
                    network_failures += 1
                    if network_failures > NETWORK_RETRIES:
                        raise CommandError(
                            f'Нет связи с Earth Engine ({exc}). '
                            'Повторный запуск продолжит с места остановки.'
                        ) from exc
                    self.stdout.write(self.style.WARNING(
                        f'    {cursor}..{chunk_to}: нет связи с Earth Engine, повтор через '
                        f'{NETWORK_RETRY_WAIT_SEC} с ({network_failures}/{NETWORK_RETRIES})'
                    ))
                    time.sleep(NETWORK_RETRY_WAIT_SEC)
                    continue
                if days <= MIN_CHUNK_DAYS:
                    self.stderr.write(self.style.ERROR(f'    {cursor}..{chunk_to}: {exc}'))
                    stats['failed'].update(names)
                    return
                days = max(MIN_CHUNK_DAYS, days // 2)
                self.stdout.write(self.style.WARNING(
                    f'    {cursor}..{chunk_to}: ошибка Earth Engine, '
                    f'сокращаю отрезок до {days} суток ({exc})'
                ))
                continue
            network_failures = 0
            if not rows:
                # Дальше данных в ERA5-Land пока нет.
                self.stdout.write(f'    {cursor}..{chunk_to}: данных ещё нет')
                return
            stats['rows'] += store_rows(rows)
            for row in rows:
                stats['loaded'].add(row['region_id'])
                if not row['by_cropland']:
                    stats['by_area'][row['region_id']] = names[row['region_id']]
            self.stdout.write(
                f'    {cursor}..{chunk_to}: {len(rows)} строк, по {max(r["day"] for r in rows)}, '
                f'{time.monotonic() - started:.0f} с'
            )
            cursor = chunk_to + timedelta(days=1)

    def _dry_run(self, batch, start, date_to) -> None:
        chunk_to = min(start + timedelta(days=DRY_RUN_DAYS - 1), date_to)
        started = time.monotonic()
        try:
            rows = fetch_daily(batch, start, chunk_to)
        except GEEError as exc:
            raise CommandError(str(exc)) from exc
        self.stdout.write(
            f'  Запрос {start}..{chunk_to}: {len(rows)} строк за {time.monotonic() - started:.0f} с'
        )
        by_region = defaultdict(list)
        for row in rows:
            by_region[row['region_id']].append(row)
        self.stdout.write(
            f'  {"Субъект":<32}{"суток":>6}{"t ср.":>8}{"t мин":>8}{"t макс":>8}'
            f'{"осадки":>9}{"почва":>8}{"снег":>8}  усреднение'
        )
        for plan in batch:
            days = by_region.get(plan.region_id)
            if not days:
                self.stdout.write(f'  {plan.name[:31]:<32}{"—":>6}  нет данных ERA5-Land')
                continue
            mean = {
                field: sum(day[field] for day in days) / len(days)
                for field in ('temp_mean_c', 'soil_water_2', 'snow_we_mm')
            }
            self.stdout.write(
                f'  {plan.name[:31]:<32}{len(days):>6}{mean["temp_mean_c"]:>8.1f}'
                f'{min(day["temp_min_c"] for day in days):>8.1f}'
                f'{max(day["temp_max_c"] for day in days):>8.1f}'
                f'{sum(day["precip_mm"] for day in days):>9.1f}{mean["soil_water_2"]:>8.3f}'
                f'{mean["snow_we_mm"]:>8.1f}  '
                f'{f"пашня, районов: {len(plan.zones)}" if plan.by_cropland else "вся территория"}'
            )
        self.stdout.write(
            '  t — °C, осадки — сумма за период в мм, почва — влажность слоя 7–28 см, '
            'снег — мм водного эквивалента.'
        )
        self.stdout.write(self.style.WARNING('  Dry-run: в БД ничего не записано.'))

    def _print_summary(self, stats, by_start) -> None:
        self.stdout.write('')
        self.stdout.write(self.style.MIGRATE_HEADING('═══ Сводка ═══'))
        self.stdout.write(f'  Запросов: {stats["requests"]}, строк записано: {stats["rows"]}')
        if stats['by_area']:
            names = sorted(stats['by_area'].values())
            more = f' и ещё {len(names) - 15}' if len(names) > 15 else ''
            self.stdout.write(
                f'  Усреднены по всей территории (пашни в районах нет): '
                f'{len(names)} — {", ".join(names[:15])}{more}'
            )
        planned = {pk for pks in by_start.values() for pk in pks}
        empty = len(planned - stats['loaded'] - set(stats['failed']))
        if empty:
            self.stdout.write(f'  Субъектов без новых данных: {empty}')
        if stats['failed']:
            self.stdout.write(self.style.ERROR(
                f'  Ошибка Earth Engine: {", ".join(sorted(stats["failed"].values())[:15])}'
            ))
