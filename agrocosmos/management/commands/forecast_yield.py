"""Прогноз урожайности субъектов на дату — для слоя на карте.

До 1 июня прогноз равен тренду урожайности, дальше добавляется поправка по
погоде, с 1 августа — по погоде и NDVI; с 1 октября считается итог сезона.
Модель применяется, только если на прошлых годах на эту дату она точнее
тренда (см. ``services/yield_forecast.py``).

Каждый запуск сохраняет новые прогнозы и помечает их последними; прежние
остаются как история уточнения. Итог сезона повторно не пересчитывается.

Примеры:
    # Текущий год, три культуры (так запускает cron)
    python manage.py forecast_yield

    # Итог прошлого сезона, по которому Росстат ещё не дал факт
    python manage.py forecast_yield --year 2025

    # Посмотреть, ничего не сохраняя
    python manage.py forecast_yield --crop wheat_winter --date 2026-07-01 --dry-run
"""
from __future__ import annotations

import datetime as _dt

from django.core.management.base import BaseCommand
from django.db import transaction

from agrocosmos.management.commands.compute_yield_features import (
    CROP_TO_NDVI_FILTER,
)
from agrocosmos.models import YieldCrop, YieldForecast, YieldForecastModel
from agrocosmos.services.yield_backtest import SEASON_END
from agrocosmos.services.yield_features import SEASON_DOY_END, SEASON_DOY_START
from agrocosmos.services.yield_forecast import (
    MODEL_VERSIONS, TREND, WEATHER, WEATHER_NDVI, run_forecast,
)

DEFAULT_CROPS = (YieldCrop.GRAINS_TOTAL, YieldCrop.WHEAT_WINTER, YieldCrop.WHEAT_SPRING)
METHOD_LABELS = {TREND: 'тренд', WEATHER: 'погода', WEATHER_NDVI: 'погода + NDVI'}


def _season_progress(year: int, forecast_date: _dt.date) -> float:
    """0.0 до начала сезона, 1.0 после его конца; линейно по дню года."""
    if forecast_date.year != year:
        return 1.0 if forecast_date.year > year else 0.0
    doy = forecast_date.timetuple().tm_yday
    share = (doy - SEASON_DOY_START) / (SEASON_DOY_END - SEASON_DOY_START)
    return round(min(max(share, 0.0), 1.0), 2)


class Command(BaseCommand):
    help = 'Прогноз урожайности субъектов на дату (тренд, погода, погода + NDVI)'

    def add_arguments(self, parser):
        parser.add_argument(
            '--crop', nargs='+', default=list(DEFAULT_CROPS),
            choices=[c.value for c in YieldCrop],
            help='Культуры (по умолчанию зерновые, озимая и яровая пшеница)',
        )
        parser.add_argument('--year', type=int, default=None, help='Год урожая (по умолчанию текущий)')
        parser.add_argument(
            '--date', type=_dt.date.fromisoformat, default=None,
            help='Дата прогноза ГГГГ-ММ-ДД (по умолчанию сегодня)',
        )
        parser.add_argument(
            '--force', action='store_true',
            help='Пересчитать итог сезона, даже если он уже сохранён',
        )
        parser.add_argument('--dry-run', action='store_true', help='Ничего не сохранять')

    def handle(self, *args, **opts):
        forecast_date = opts['date'] or _dt.date.today()
        year = opts['year'] or forecast_date.year
        for crop in opts['crop']:
            self.stdout.write(self.style.MIGRATE_HEADING(
                f'═══ Прогноз урожайности: {crop}, {year} год, на {forecast_date} ═══'
            ))
            run = run_forecast(
                crop, year, forecast_date, crop_type=CROP_TO_NDVI_FILTER.get(crop, 'arable'),
            )
            self._print_run(run)
            if not run.forecasts:
                self.stdout.write(self.style.WARNING('  Прогнозов нет: недостаточно фактов урожайности.'))
            elif opts['dry_run']:
                self.stdout.write(self.style.WARNING('  Dry-run: ничего не сохранено.'))
            elif self._season_end_saved(run, crop) and not opts['force']:
                self.stdout.write('  Итог сезона уже сохранён — не пересчитываю (--force, чтобы пересчитать).')
            else:
                self._save(run, crop)
                self.stdout.write(self.style.SUCCESS(f'  Сохранено прогнозов: {len(run.forecasts)}'))

    def _print_run(self, run) -> None:
        if run.cutoff is None:
            basis = 'до 1 июня — только тренд'
        elif run.cutoff == SEASON_END:
            basis = 'итог сезона'
        else:
            basis = f'признаки на {run.cutoff[3:]}.{run.cutoff[:2]}'
        self.stdout.write(f'  Основа: {basis}; лет в обучении: {len(run.metrics["train_years"])}')
        for name, c in run.candidates.items():
            self.stdout.write(
                f'  На истории «{METHOD_LABELS[name]}»: RMSE {c["rmse_model"]:.3f} против '
                f'{c["rmse_trend"]:.3f} у тренда ({c["skill_pct"]:+.1f} %, n={c["n"]})'
            )
        self.stdout.write(f'  Выбрано: {METHOD_LABELS[run.method]}')
        if run.forecasts:
            values = [f.forecast for f in run.forecasts]
            trends = [f.trend for f in run.forecasts]
            widths = [f.ci_upper - f.ci_lower for f in run.forecasts]
            self.stdout.write(
                f'  Субъектов: {len(values)}; прогноз в среднем {sum(values) / len(values):.2f} т/га '
                f'(тренд {sum(trends) / len(trends):.2f}); ширина интервала 80 % — '
                f'от {min(widths):.2f} до {max(widths):.2f} т/га по группам урожайности'
            )

    @staticmethod
    def _season_end_saved(run, crop) -> bool:
        if run.cutoff != SEASON_END:
            return False
        latest = (
            YieldForecast.objects
            .filter(crop=crop, year=run.year, is_latest=True, region__isnull=False)
            .select_related('model').first()
        )
        return bool(latest and (latest.model.diagnostics or {}).get('cutoff') == SEASON_END)

    @staticmethod
    def _save(run, crop) -> None:
        """Сохранить модель расчёта и прогнозы; прежние перестают быть последними."""
        coefficients, means, stds = {}, {}, {}
        for stage in run.stages:
            for k, name in enumerate(stage['features']):
                coefficients[name] = stage['coef'][k]
                means[name] = stage['means'][k]
                stds[name] = stage['stds'][k]
        with transaction.atomic():
            YieldForecastModel.objects.filter(
                scope=YieldForecastModel.Scope.NATIONAL, region__isnull=True,
                crop=crop, is_production=True,
            ).update(is_production=False)
            model = YieldForecastModel.objects.create(
                scope=YieldForecastModel.Scope.NATIONAL, region=None, crop=crop,
                model_version=MODEL_VERSIONS[run.method],
                coefficients=coefficients, intercept=0.0,
                feature_names=run.feature_names,
                feature_scaler={'means': means, 'stds': stds},
                r2_train=run.metrics['r2_train'], r2_cv=run.metrics['r2_cv'],
                rmse_cv=run.metrics['rmse_cv'], rmse_pct=run.metrics['rmse_pct'],
                n_samples=run.metrics['n_samples'], train_years=run.metrics['train_years'],
                residuals_cv=run.residuals, is_production=True,
                diagnostics={
                    'method': run.method,
                    'cutoff': run.cutoff,
                    'year': run.year,
                    'forecast_date': run.forecast_date.isoformat(),
                    'candidates': run.candidates,
                    'alphas': [stage['alpha'] for stage in run.stages],
                    # Тренд субъекта на год прогноза — «базовая линия» в API.
                    'regional_baselines': {
                        str(f.region_id): {'intercept': f.trend, 'slope': 0.0}
                        for f in run.forecasts
                    },
                },
            )
            YieldForecast.objects.filter(
                crop=crop, year=run.year, is_latest=True,
                region_id__in=[f.region_id for f in run.forecasts],
            ).update(is_latest=False)
            YieldForecast.objects.bulk_create([
                YieldForecast(
                    region_id=f.region_id, district=None, year=run.year, crop=crop,
                    forecasted_at=run.forecast_date,
                    season_progress=_season_progress(run.year, run.forecast_date),
                    forecast_t_per_ha=f.forecast, ci_lower=f.ci_lower, ci_upper=f.ci_upper,
                    features_used=f.features, features_completeness=f.completeness,
                    model=model, is_latest=True,
                )
                for f in run.forecasts
            ])
