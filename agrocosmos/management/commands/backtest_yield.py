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

from django.core.management.base import BaseCommand

from agrocosmos.management.commands.compute_yield_features import (
    CROP_TO_NDVI_FILTER,
)
from agrocosmos.models import YieldCrop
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


class Command(BaseCommand):
    help = 'Бэктест прогноза урожайности по датам прогноза против прогноза «по тренду»'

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
            '--alpha', type=float, default=None,
            help='Фиксированная α ridge; по умолчанию подбирается на обучающих годах',
        )
        parser.add_argument(
            '--per-year', action='store_true',
            help='Показать разбивку по годам',
        )

    def handle(self, *args, **opts):
        crop = opts['crop']
        result = run_backtest(
            crop,
            crop_type=CROP_TO_NDVI_FILTER.get(crop, 'arable'),
            cutoffs=opts['cutoffs'],
            scheme=opts['scheme'],
            trend_window=opts['trend_window'],
            alpha=opts['alpha'],
        )

        self.stdout.write(self.style.MIGRATE_HEADING(
            f'═══ Бэктест прогноза урожайности: {crop} ═══'
        ))
        if not result['n_regions']:
            self.stdout.write(self.style.ERROR(
                f'Нет эталонов урожайности по субъектам для {crop} (CropYieldStat).'
            ))
            return

        self._print_inputs(result)
        self._print_trend(result['trend_all'])
        self._print_cutoffs(result['cutoffs'], per_year=opts['per_year'])

    def _print_inputs(self, result):
        fact_years = result['fact_years']
        ndvi_years = result['ndvi_years']
        ndvi = f'{ndvi_years[0]}–{ndvi_years[1]}' if ndvi_years else 'нет'
        self.stdout.write(
            f'  Субъектов с фактом: {result["n_regions"]}, '
            f'годы факта {fact_years[0]}–{fact_years[1]}, годы NDVI MODIS: {ndvi}'
        )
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
    def _no_model_reason(c):
        if not c['n_pairs']:
            return 'нет пар субъект × год, где есть и ряд NDVI, и тренд'
        if not c['n_features']:
            return f'признаки не считаются ни для одной из {c["n_pairs"]} пар субъект × год'
        return (
            f'мало данных для обучения (признаки есть у {c["n_features"]} '
            f'из {c["n_pairs"]} пар субъект × год)'
        )

    def _print_cutoffs(self, cutoffs, *, per_year):
        self.stdout.write('')
        self.stdout.write(
            f'  {"Дата прогноза":<14}{"n":>5}  {"RMSE модель":>11}  {"RMSE тренд":>10}  '
            f'{"MAPE модель":>11}  {"MAPE тренд":>10}  {"Выигрыш":>9}'
        )
        for c in cutoffs:
            label = _label(c['cutoff'])
            if c['model'] is None:
                self.stdout.write(f'  {label:<14}{"—":>5}  {self._no_model_reason(c)}')
                continue
            model, trend = c['model'], c['trend']
            self.stdout.write(
                f'  {label:<14}{model["n"]:>5}  {model["rmse"]:>11.3f}  {trend["rmse"]:>10.3f}  '
                f'{model["mape"]:>9.1f} %  {trend["mape"]:>8.1f} %  {_signed_pct(c["skill_pct"]):>9}'
            )
            if per_year:
                for year, m in c['per_year'].items():
                    self.stdout.write(
                        f'      {year}: n={m["n"]:<4} модель {m["rmse_model"]:.3f}  '
                        f'тренд {m["rmse_trend"]:.3f}  {_signed_pct(m["skill_pct"])}'
                    )
        self.stdout.write('')
        self.stdout.write(
            '  RMSE в т/га. Выигрыш — на сколько процентов RMSE модели ниже RMSE тренда '
            'на тех же парах субъект × год; минус значит, что тренд точнее.'
        )
