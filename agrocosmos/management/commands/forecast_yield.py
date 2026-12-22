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

    # Субъекты другой страны (эталон — нацстатистика, см. import_kazakhstan_yield)
    python manage.py forecast_yield --country KZ --crop grains_total
"""
from __future__ import annotations

import datetime as _dt

from django.core.management.base import BaseCommand, CommandError
from django.db import transaction

from agrocosmos.management.commands.compute_yield_features import (
    CROP_TO_NDVI_FILTER,
)
from agrocosmos.models import (
    Region, YieldCrop, YieldForecast, YieldForecastModel,
)
from agrocosmos.services.yield_backtest import SEASON_END
from agrocosmos.services.yield_features import SEASON_DOY_END, SEASON_DOY_START
from agrocosmos.services.countries import COUNTRIES, DEFAULT_COUNTRY
from agrocosmos.services.yield_forecast import (
    MODEL_VERSIONS, TREND, WEATHER, WEATHER_NDVI, production_models,
    run_forecast,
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
        parser.add_argument(
            '--country-level', action='store_true',
            help='Прогноз на уровне стран (FAOSTAT × погода по странам)',
        )
        parser.add_argument(
            '--countries', nargs='+', default=None,
            help='Страны для расчёта (только с --country-level; по умолчанию все на мониторинге)',
        )

        parser.add_argument(
            '--in-season', action='store_true',
            help='Только страны, у которых сейчас сезон прогноза: три месяца до '
                 'уборочного и начало уборочного (с --country-level; для расписания)',
        )
        parser.add_argument(
            '--country', type=str.upper, choices=[c.code for c in COUNTRIES],
            default=None, help='Страна, по субъектам которой считать прогноз (по умолчанию RU)',
        )

    def handle(self, *args, **opts):
        if opts['country_level'] and opts['country'] is not None:
            raise CommandError('--country — для прогноза по субъектам; используйте --countries')
        if not opts['country_level'] and (opts['countries'] or opts['in_season']):
            raise CommandError(
                '--countries и --in-season требуют --country-level; для субъектов используйте --country')
        if opts['country_level']:
            self._handle_country(opts)
            return
        country = opts['country'] or DEFAULT_COUNTRY
        forecast_date = opts['date'] or _dt.date.today()
        year = opts['year'] or forecast_date.year
        for crop in opts['crop']:
            self.stdout.write(self.style.MIGRATE_HEADING(
                f'═══ Прогноз урожайности: {crop}, {country}, {year} год, на {forecast_date} ═══'
            ))
            run = run_forecast(
                crop, year, forecast_date, crop_type=CROP_TO_NDVI_FILTER.get(crop, 'arable'),
                country=country,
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
            basis = 'сезон ещё не начался — только тренд'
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
            by_trend = sum(not f.model_used for f in run.forecasts)
            if run.method != TREND and by_trend:
                self.stdout.write(
                    f'  С поправкой модели: {len(values) - by_trend}; по тренду субъекта '
                    f'(модель на его истории не точнее или истории мало): {by_trend}'
                )
            if run.country != DEFAULT_COUNTRY:
                self._print_regions(run)

    def _print_regions(self, run) -> None:
        """Прогнозы по субъектам — у других стран их немного."""
        names = dict(Region.objects.filter(
            pk__in=[f.region_id for f in run.forecasts]).values_list('pk', 'name'))
        for f in sorted(run.forecasts, key=lambda f: names.get(f.region_id, '')):
            skill = run.region_skills.get(f.region_id)
            self.stdout.write(
                f'    {names.get(f.region_id, f.region_id)}: {f.forecast:.2f} т/га '
                f'[{f.ci_lower:.2f}; {f.ci_upper:.2f}], тренд {f.trend:.2f}; '
                f'{"погода" if f.model_used else "тренд субъекта"}, навык на прошлых годах '
                f'{"нет" if skill is None else f"{skill:+.1f} %"}'
            )

    @staticmethod
    def _season_end_saved(run, crop) -> bool:
        if run.cutoff != SEASON_END:
            return False
        latest = (
            YieldForecast.objects
            .filter(crop=crop, year=run.year, is_latest=True, region__country=run.country)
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
            # Модели других стран остаются действующими.
            YieldForecastModel.objects.filter(
                pk__in=[m.pk for m in production_models(crop, run.country)],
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
                    'country': run.country,
                    # Субъекты, которым поправка модели не применена.
                    'trend_only_regions': [
                        f.region_id for f in run.forecasts if not f.model_used
                    ],
                    'region_skills': {
                        str(r): round(s, 1) for r, s in run.region_skills.items()
                    },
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

    # ── Страновой уровень ────────────────────────────────────────────
    def _handle_country(self, opts) -> None:
        """Прогноз на уровне стран: pooled-модель + правило навыка."""
        from agrocosmos.services.yield_country import (
            countries_in_season, forecast_country,
        )
        forecast_date = opts['date'] or _dt.date.today()
        year = opts['year'] or forecast_date.year
        only = None
        if opts['in_season']:
            only = countries_in_season(forecast_date, opts['countries'])
            if not only:
                self.stdout.write(f'На {forecast_date} нет стран в сезоне прогноза — расчёт не нужен.')
                return
        for crop in opts['crop']:
            self.stdout.write(self.style.MIGRATE_HEADING(
                f'═══ Прогноз урожайности по странам: {crop}, '
                f'{year} год, на {forecast_date} ═══'
            ))
            result = forecast_country(
                crop, year, forecast_date, countries=opts['countries'], only=only,
            )
            if result is None:
                self.stdout.write(self.style.ERROR(
                    '  Недостаточно данных: проверьте эталон FAOSTAT '
                    '(import_fao_yield) и погоду по странам.'
                ))
                continue
            self.stdout.write(
                f'  Обучение: {result["n_train"]} строк, годы '
                f'{result["train_years"][0]}–{result["train_years"][-1]}'
            )
            for f in result['forecasts']:
                skill = f['skill_pct']
                skill_s = f'{skill:+.1f} %' if skill is not None else 'нет'
                method = 'погода' if f['model_used'] else 'только тренд'
                self.stdout.write(
                    f'  {f["country"]}: {f["forecast"]:.2f} т/га '
                    f'(тренд {f["trend"]:.2f}, поправка {f["deviation"]:+.2f}; '
                    f'{method}, навык {skill_s}); '
                    f'интервал 80 % [{f["ci_lower"]:.2f}; {f["ci_upper"]:.2f}]'
                )
            if opts['dry_run']:
                self.stdout.write(self.style.WARNING('  Dry-run: ничего не сохранено.'))
                continue
            self._save_country(result, crop, year, forecast_date)
            self.stdout.write(self.style.SUCCESS(
                f'  Сохранено прогнозов: {len(result["forecasts"])}'
            ))

    @staticmethod
    def _save_country(result, crop, year, forecast_date) -> None:
        """Сохранить страновую модель и прогнозы по странам."""
        params = result['params']
        with transaction.atomic():
            YieldForecastModel.objects.filter(
                scope=YieldForecastModel.Scope.COUNTRIES, region__isnull=True,
                crop=crop, is_production=True,
            ).update(is_production=False)
            model = YieldForecastModel.objects.create(
                scope=YieldForecastModel.Scope.COUNTRIES, region=None, crop=crop,
                model_version='country_pooled_v1',
                coefficients=dict(zip(result['feature_names'], params['coef'])),
                intercept=params['intercept'],
                feature_names=result['feature_names'],
                feature_scaler={'means': params['means'], 'stds': params['stds']},
                r2_train=result['metrics']['r2_train'],
                r2_cv=result['metrics']['r2_cv'],
                rmse_cv=result['metrics']['rmse_cv'],
                rmse_pct=result['metrics']['rmse_pct'],
                n_samples=params['n_train'], train_years=result['train_years'],
                residuals_cv=result['metrics']['residuals_cv'],
                is_production=True,
                diagnostics={
                    'method': 'country_pooled',
                    'year': year,
                    'forecast_date': forecast_date.isoformat(),
                    'alpha': params['alpha'],
                    'skills': {
                        cc: v for cc, v in result['skills'].items()
                    },
                    'country_baselines': {
                        f['country']: {'intercept': f['trend'], 'slope': 0.0}
                        for f in result['forecasts']
                    },
                },
            )
            YieldForecast.objects.filter(
                crop=crop, year=year, is_latest=True,
                country__in=[f['country'] for f in result['forecasts']],
            ).update(is_latest=False)
            YieldForecast.objects.bulk_create([
                YieldForecast(
                    country=f['country'], region=None, district=None,
                    year=year, crop=crop, forecasted_at=forecast_date,
                    season_progress=_season_progress(year, forecast_date),
                    forecast_t_per_ha=f['forecast'],
                    ci_lower=f['ci_lower'], ci_upper=f['ci_upper'],
                    features_used=f['features'],
                    model=model, is_latest=True,
                )
                for f in result['forecasts']
            ])
