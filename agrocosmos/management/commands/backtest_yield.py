"""Бэктест прогноза урожайности по датам прогноза.

Для каждого прошлого года строит прогноз только по данным, доступным на
дату прогноза, и сравнивает его с прогнозом «по тренду» (тренд — по годам
до прогнозного). Только читает данные: ни признаки, ни модели, ни прогнозы
в БД не меняются.

Примеры:
    # Зерновые всего, прогноз на 1 июня / 1 июля / 1 августа и конец сезона
    python manage.py backtest_yield

    # Свои даты и разбивка по годам
    python manage.py backtest_yield --cutoffs 06-15 07-15 --per-year

    # Обучение только на годах до проверяемого (строже, но выборка меньше)
    python manage.py backtest_yield --scheme walk-forward
"""
from __future__ import annotations

import argparse
import datetime as _dt

from django.core.management.base import BaseCommand, CommandError

from agrocosmos.services.countries import COUNTRIES, DEFAULT_COUNTRY

from agrocosmos.management.commands.compute_yield_features import (
    CROP_TO_NDVI_FILTER,
)
from agrocosmos.models import Region, YieldCrop
from agrocosmos.services.yield_backtest import (
    DEFAULT_CUTOFFS, SCHEMES, SEASON_END, TREND_WINDOW, run_backtest,
)


def _cutoff(value: str) -> str:
    try:
        month, day = (int(part) for part in value.split('-'))
        _dt.date(2001, month, day)
    except ValueError:
        raise argparse.ArgumentTypeError(f'дата прогноза должна быть в формате ММ-ДД: {value}')
    return f'{month:02d}-{day:02d}'


def _label(cutoff: str) -> str:
    if cutoff == SEASON_END:
        return 'конец сезона'
    month, day = cutoff.split('-')
    return f'{day}.{month}'


def _signed_pct(value) -> str:
    return '—' if value is None else f'{value:+.1f} %'


def _thirds(shares) -> str:
    return ' / '.join(f'{share * 100:.0f} %' for share in shares)


def _span(years) -> str:
    return f'{years[0]}–{years[1]}' if years else 'нет'


LABEL_WIDTH = 28


class Command(BaseCommand):
    help = 'Бэктест прогноза урожайности по датам прогноза против прогноза «по тренду»'
    _intervals = False
    _region_names = None

    def add_arguments(self, parser):
        parser.add_argument(
            '--crop', default=YieldCrop.GRAINS_TOTAL,
            choices=[c.value for c in YieldCrop],
            help='Культура (по умолчанию grains_total)',
        )
        parser.add_argument(
            '--cutoffs', nargs='+', type=_cutoff, default=list(DEFAULT_CUTOFFS),
            help='Даты прогноза ММ-ДД (по умолчанию 06-01 07-01 08-01)',
        )
        parser.add_argument(
            '--scheme', default='loyo', choices=SCHEMES,
            help='loyo — обучение на всех остальных годах (по умолчанию); '
                 'walk-forward — только на годах до проверяемого',
        )
        parser.add_argument(
            '--trend-window', type=int, default=TREND_WINDOW,
            help=f'Сколько лет до прогнозного берётся в тренд (по умолчанию {TREND_WINDOW})',
        )
        parser.add_argument(
            '--fact-lag', type=int, default=1,
            help='На сколько лет последний известный факт старше прогнозного года: '
                 '1 — известен прошлый год (по умолчанию), 2–3 — как у стран, '
                 'чья статистика опаздывает',
        )
        parser.add_argument(
            '--alpha', type=float, default=None,
            help='Фиксированная α ridge; по умолчанию подбирается на обучающих годах',
        )
        parser.add_argument(
            '--per-year', action='store_true',
            help='Показать разбивку по годам',
        )
        parser.add_argument(
            '--per-region', action='store_true',
            help='Показать разбивку по субъектам (все годы с прогнозом)',
        )
        parser.add_argument(
            '--intervals', action='store_true',
            help='Показать, как часто факт попадает в интервал 80 %% при низкой, '
                 'средней и высокой урожайности',
        )
        parser.add_argument(
            '--country-level', action='store_true',
            help='Бэктест страновой модели (FAOSTAT × погода по странам); '
                 'даты задаются месяцами до уборки через --months-before',
        )
        parser.add_argument(
            '--months-before', nargs='+', type=int, default=None,
            help='Горизонты прогноза в месяцах до уборочного '
                 '(только с --country-level; по умолчанию 3 2 1 0)',
        )
        parser.add_argument(
            '--country', type=str.upper, choices=[c.code for c in COUNTRIES],
            default=None, help='Страна регионального бэктеста (по умолчанию RU)',
        )
        parser.add_argument(
            '--countries', nargs='+', default=None,
            help='Ограничить бэктест странами (KZ EG …; только с --country-level)',
        )

    def handle(self, *args, **opts):
        if opts['country_level'] and opts['country'] is not None:
            raise CommandError('--country предназначен для регионального режима; используйте --countries')
        if not opts['country_level'] and opts['countries']:
            raise CommandError('--countries требует --country-level; для регионов используйте --country')
        crop = opts['crop']
        if opts['country_level']:
            self._handle_country(crop, opts)
            return
        country = opts['country'] or DEFAULT_COUNTRY
        result = run_backtest(
            crop,
            country=country,
            crop_type=CROP_TO_NDVI_FILTER.get(crop, 'arable'),
            cutoffs=opts['cutoffs'],
            scheme=opts['scheme'],
            trend_window=opts['trend_window'],
            alpha=opts['alpha'],
            fact_lag=opts['fact_lag'],
        )

        self.stdout.write(self.style.MIGRATE_HEADING(
            f'═══ Бэктест прогноза урожайности: {crop}, {country} ═══'
        ))
        if not result['n_regions']:
            self.stdout.write(self.style.ERROR(
                f'Нет эталонов урожайности по субъектам для {crop} (CropYieldStat).'
            ))
            return

        self._print_inputs(result)
        self._print_trend(result['trend_all'])
        self._intervals = opts['intervals']
        self._region_names = None
        if opts['per_region']:
            self._region_names = dict(
                Region.objects.filter(country=country).values_list('pk', 'name'))
        self._print_cutoffs(result['cutoffs'], per_year=opts['per_year'])

    def _handle_country(self, crop, opts):
        """Бэктест страновой (pooled) модели по горизонтам до уборки."""
        from agrocosmos.services.yield_country import (
            DEFAULT_MONTHS_BEFORE, EVAL_FROM_YEAR, run_country_backtest,
        )
        result = run_country_backtest(
            crop, scheme=opts['scheme'],
            months_before=tuple(opts['months_before'] or DEFAULT_MONTHS_BEFORE),
            countries=opts['countries'],
        )
        self.stdout.write(self.style.MIGRATE_HEADING(
            f'═══ Бэктест странового прогноза урожайности: {crop} ═══'
        ))
        if result is None:
            self.stdout.write(self.style.ERROR(
                'Недостаточно эталонов урожайности по странам '
                '(CropYieldStat со скоупом country — см. import_fao_yield).'
            ))
            return
        first, last = result['weather_days']
        self.stdout.write(
            f'  Стран: {len(result["countries"])} ({", ".join(result["countries"])}); '
            f'погода {first}–{last}; схема {result["scheme"]}; '
            f'метрики на годах {EVAL_FROM_YEAR}+'
        )
        for horizon in result['horizons']:
            mb = horizon['months_before']
            label = 'конец сезона' if mb == 0 else f'за {mb} мес. до уборки'
            self.stdout.write(f'  ── {label} (n={horizon["n"]}) ──')
            for cc, m in sorted(horizon['per_country'].items()):
                skill = (1 - m['rmse_model'] / m['rmse_trend']) * 100 if m['rmse_trend'] > 0 else 0.0
                self.stdout.write(
                    f'    {cc}: тренд {m["rmse_trend"]:.3f} → модель '
                    f'{m["rmse_model"]:.3f} ({skill:+.1f} %, n={m["n"]})'
                )

    def _print_inputs(self, result):
        fact_years = result['fact_years']
        ndvi_years = result['ndvi_years']
        ndvi_all = result['ndvi_all_years']
        self.stdout.write(
            f'  Субъектов с фактом: {result["n_regions"]}, '
            f'годы факта {fact_years[0]}–{fact_years[1]}'
        )
        self.stdout.write(
            f'  NDVI MODIS: {_span(ndvi_all)}, из них с фактом урожайности: {_span(ndvi_years)}'
        )
        self.stdout.write(f'  Погода ERA5-Land: {_span(result["weather_days"])}')
        self.stdout.write(
            f'  Схема проверки: {result["scheme"]}; тренд — линейный '
            f'по {result["trend_window"]} годам до прогнозного'
        )

    def _print_trend(self, trend):
        self.stdout.write('')
        if not trend['n']:
            self.stdout.write(self.style.WARNING(
                '  Тренд не строится: ни у одного субъекта нет достаточной истории.'
            ))
            return
        self.stdout.write(
            f'  Прогноз по тренду, все пары субъект × год за '
            f'{trend["years"][0]}–{trend["years"][1]} (n={trend["n"]}):'
        )
        self.stdout.write(
            f'    RMSE {trend["rmse"]:.3f} т/га | MAE {trend["mae"]:.3f} | '
            f'MAPE {trend["mape"]:.1f} % | смещение {trend["bias"]:+.3f}'
        )

    @staticmethod
    def _no_model_reason(variant, n_pairs):
        if not variant['n_features']:
            return f'признаки не считаются ни для одной из {n_pairs} пар'
        return f'мало данных для обучения (признаки есть у {variant["n_features"]} из {n_pairs} пар)'

    def _print_coverage(self, variant, n_pairs):
        """По каким годам признаки посчитались — если не по всем парам."""
        if 0 < variant['n_features'] < n_pairs:
            by_year = ', '.join(f'{y}: {n}' for y, n in variant['features_by_year'].items())
            self.stdout.write(f'      признаки посчитаны для пар по годам — {by_year}')

    def _print_cutoffs(self, cutoffs, *, per_year):
        for c in cutoffs:
            self.stdout.write('')
            self.stdout.write(self.style.MIGRATE_LABEL(
                f'  Прогноз на {_label(c["cutoff"])} — пар субъект × год с NDVI и трендом: {c["n_pairs"]}'
            ))
            if not c['n_pairs']:
                continue
            self.stdout.write(
                f'    {"Признаки":<{LABEL_WIDTH}}{"n":>5}  {"модель":>7}  {"тренд":>7}  {"сдвиг":>8}  '
                f'{"MAPE модель":>11}  {"MAPE тренд":>10}  {"Выигрыш":>9}'
            )
            for variant in c['variants']:
                self._print_variant(variant, c['n_pairs'], per_year=per_year)
        self.stdout.write('')
        self.stdout.write(
            '  «модель», «тренд», «сдвиг» — RMSE в т/га на одних и тех же парах субъект × год. '
            '«сдвиг» — тренд плюс средняя аномалия обучающих лет; так же сдвигает тренд '
            'только «NDVI v1, как на проде». Выигрыш — на сколько процентов RMSE модели ниже '
            'RMSE тренда; минус значит, что тренд точнее. Погодные модели учатся на всех '
            'годах с фактом, а сравниваются на годах с NDVI.'
        )

    def _print_variant(self, variant, n_pairs, *, per_year):
        label = variant['label']
        model, trend, shifted = variant['model'], variant['trend'], variant['shifted']
        if model is None:
            self.stdout.write(
                f'    {label:<{LABEL_WIDTH}}{"—":>5}  {self._no_model_reason(variant, n_pairs)}'
            )
            self._print_coverage(variant, n_pairs)
            return
        self.stdout.write(
            f'    {label:<{LABEL_WIDTH}}{model["n"]:>5}  {model["rmse"]:>7.3f}  {trend["rmse"]:>7.3f}  '
            f'{shifted["rmse"]:>8.3f}  {model["mape"]:>9.1f} %  {trend["mape"]:>8.1f} %  '
            f'{_signed_pct(variant["skill_pct"]):>9}'
        )
        self._print_coverage(variant, n_pairs)
        every = variant['all_years']
        if every:
            self.stdout.write(
                f'      все годы {every["years"][0]}–{every["years"][1]} (n={every["n"]}): '
                f'модель {every["rmse_model"]:.3f}, тренд {every["rmse_trend"]:.3f}, '
                f'выигрыш {_signed_pct(every["skill_pct"])}'
            )
        if self._intervals and variant['coverage']:
            coverage = variant['coverage']
            self.stdout.write(
                f'      факт внутри интервала 80 % (низкая / средняя / высокая урожайность): '
                f'одной ширины — {_thirds(coverage["absolute"])}; '
                f'в долях тренда — {_thirds(coverage["relative"])}'
            )
        for region_id, m in (variant['per_region'].items() if self._region_names else ()):
            name = f'{self._region_names.get(region_id, region_id)}: n={m["n"]}'
            self.stdout.write(
                f'      {name:<{LABEL_WIDTH + 1}}  {m["rmse_model"]:>7.3f}  '
                f'{m["rmse_trend"]:>7.3f}  {"":>8}  {"":>11}  {"":>10}  '
                f'{_signed_pct(m["skill_pct"]):>9}'
            )
        if per_year:
            for year, m in variant['per_year'].items():
                self.stdout.write(
                    f'      {year}: n={m["n"]:<{LABEL_WIDTH - 8}}  {m["rmse_model"]:>7.3f}  '
                    f'{m["rmse_trend"]:>7.3f}  {m["rmse_shifted"]:>8.3f}  '
                    f'{"":>11}  {"":>10}  {_signed_pct(m["skill_pct"]):>9}'
                )
