"""Тесты боевого прогноза урожайности на дату: ``services/yield_forecast.py``
и команда ``forecast_yield``.

Данные синтетические, те же, что в тестах бэктеста: факт = тренд +
вклад весенних осадков + вклад NDVI. Проверяется выбор модели по дате и по
точности на истории, отсутствие заглядывания в будущее и сохранение
прогнозов для слоя на карте.
"""
import io
from datetime import date
from unittest.mock import patch

import numpy as np
from django.contrib.gis.geos import MultiPolygon, Polygon
from django.core.management import call_command
from django.test import SimpleTestCase, TestCase

from agrocosmos.models import (
    Region, YieldCrop, YieldForecast, YieldForecastModel,
)
from agrocosmos.services.yield_backtest import SEASON_END
from agrocosmos.services.yield_forecast import (
    TREND, WEATHER, WEATHER_NDVI, build_forecast, forecast_cutoff,
    interval_bounds,
)
from agrocosmos.tests.test_yield_backtest import (
    FLAT, WEATHER_END, WEATHER_START, _flat_weather, _set, _synthetic_weather,
)

CMD_MODULE = 'agrocosmos.management.commands.forecast_yield'
YEAR = 2024


def _rmse(values, truth):
    return float(np.sqrt(np.mean((np.array(values) - np.array(truth)) ** 2)))


class ForecastCutoffTests(SimpleTestCase):

    def test_by_date(self):
        self.assertIsNone(forecast_cutoff(2026, date(2026, 5, 31)))
        self.assertEqual(forecast_cutoff(2026, date(2026, 6, 1)), '06-01')
        self.assertEqual(forecast_cutoff(2026, date(2026, 9, 30)), '09-30')
        self.assertEqual(forecast_cutoff(2026, date(2026, 10, 1)), SEASON_END)
        # Прошлый сезон, по которому ещё нет факта, — итог сезона.
        self.assertEqual(forecast_cutoff(2025, date(2026, 12, 8)), SEASON_END)
        self.assertIsNone(forecast_cutoff(2027, date(2026, 12, 8)))


class BuildForecastTests(SimpleTestCase):

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        full, cls.series, cls.weather = _synthetic_weather()
        cls.truth = {rid: by_year[YEAR] for rid, by_year in full.items()}
        cls.facts = {rid: {y: v for y, v in by_year.items() if y < YEAR}
                     for rid, by_year in full.items()}
        cls.full = full

    def _run(self, forecast_date, **overrides):
        data = dict(facts=self.facts, series=self.series, weather=self.weather)
        data.update(overrides)
        return build_forecast(data['facts'], data['series'], data['weather'], YEAR, forecast_date)

    def _errors(self, run):
        truth = [self.truth[f.region_id] for f in run.forecasts]
        return (_rmse([f.forecast for f in run.forecasts], truth),
                _rmse([f.trend for f in run.forecasts], truth))

    def test_before_june_forecast_is_trend(self):
        run = self._run(date(YEAR, 5, 20))
        self.assertEqual((run.method, run.cutoff, run.candidates), (TREND, None, {}))
        self.assertEqual(len(run.forecasts), 12)
        for f in run.forecasts:
            self.assertEqual(f.forecast, f.trend)
            self.assertEqual(f.features, {})
            self.assertLess(f.ci_lower, f.forecast)
            self.assertGreater(f.ci_upper, f.forecast)

    def test_july_forecast_uses_weather(self):
        run = self._run(date(YEAR, 7, 1))
        self.assertEqual((run.method, run.cutoff), (WEATHER, '07-01'))
        self.assertEqual(list(run.candidates), [WEATHER])
        self.assertGreater(run.candidates[WEATHER]['skill_pct'], 30.0)
        # Один год и 12 субъектов: часть ошибки — общая ошибка тренда,
        # которую погода не исправляет.
        model_error, trend_error = self._errors(run)
        self.assertLess(model_error, 0.9 * trend_error)
        self.assertIn('w_precip_spring', run.feature_names)
        self.assertIn('w_precip_spring', run.forecasts[0].features)
        self.assertEqual(run.metrics['train_years'], list(range(2005, YEAR)))
        self.assertGreater(run.metrics['r2_cv'], 0.3)

    def test_interval_is_narrower_with_model_than_with_trend(self):
        early, july = self._run(date(YEAR, 5, 20)), self._run(date(YEAR, 7, 1))
        width = [run.forecasts[0].ci_upper - run.forecasts[0].ci_lower for run in (early, july)]
        self.assertLess(width[1], 0.8 * width[0])

    def test_interval_by_yield_group(self):
        # Ошибка пропорциональна урожайности: у урожайных субъектов
        # интервал шире, и в каждой группе в него попадает около 80 % ошибок.
        rng = np.random.default_rng(12)
        levels = rng.uniform(1.0, 6.0, size=3000)
        residuals = rng.normal(size=3000) * 0.15 * levels
        low, high = interval_bounds(residuals, levels, np.array([1.2, 3.5, 5.8]))
        widths = high - low
        self.assertLess(widths[0], widths[1])
        self.assertLess(widths[1], widths[2])
        for k, (lo, hi) in enumerate(zip(low, high)):
            group = np.digitize(levels, np.quantile(levels, [1 / 3, 2 / 3])) == k
            inside = (residuals[group] >= lo) & (residuals[group] <= hi)
            self.assertAlmostEqual(inside.mean(), 0.8, delta=0.01)

    def test_interval_with_few_errors_is_common_for_all(self):
        low, high = interval_bounds(np.linspace(-1, 1, 40), np.linspace(1, 5, 40), np.array([1.0, 5.0]))
        self.assertEqual(low[0], low[1])
        self.assertEqual(high[0], high[1])
        low, high = interval_bounds(np.array([0.5]), np.array([2.0]), np.array([2.0]))
        self.assertEqual((low[0], high[0]), (0.0, 0.0))

    def test_august_forecast_adds_ndvi(self):
        run = self._run(date(YEAR, 8, 15))
        self.assertEqual(run.method, WEATHER_NDVI)
        self.assertEqual(set(run.candidates), {WEATHER, WEATHER_NDVI})
        self.assertTrue({'w_precip_spring', 'ndvi_max'} <= set(run.feature_names))
        self.assertEqual(len(run.stages), 2)
        model_error, trend_error = self._errors(run)
        self.assertLess(model_error, 0.7 * trend_error)

    def test_region_without_ndvi_gets_weather_only_forecast(self):
        series = {key: value for key, value in self.series.items() if key != (1, YEAR)}
        run = self._run(date(YEAR, 8, 15), series=series)
        by_region = {f.region_id: f for f in run.forecasts}
        self.assertLess(by_region[1].completeness, 1.0)
        self.assertNotIn('ndvi_max', by_region[1].features)
        self.assertEqual(by_region[2].completeness, 1.0)
        self.assertNotEqual(by_region[1].forecast, by_region[1].trend)

    def test_season_end_for_past_year(self):
        run = self._run(date(YEAR + 1, 2, 1))
        self.assertEqual(run.cutoff, SEASON_END)
        self.assertEqual(run.method, WEATHER_NDVI)

    def test_falls_back_to_trend_when_model_does_not_beat_it(self):
        # Урожайность от погоды не зависит: модель на истории не лучше тренда.
        rng = np.random.default_rng(11)
        facts = {
            rid: {y: 2.0 + 0.05 * (y - 2000) + rng.normal(scale=0.3) for y in range(2000, YEAR)}
            for rid in self.facts
        }
        run = self._run(date(YEAR, 7, 1), facts=facts)
        self.assertEqual(run.method, TREND)
        self.assertLess(run.candidates[WEATHER]['skill_pct'], 2.0)
        for f in run.forecasts:
            self.assertEqual(f.forecast, f.trend)

    def test_ignores_facts_of_forecast_year_and_weather_after_date(self):
        base = self._run(date(YEAR, 7, 1))
        weather = {rid: _flat_weather() for rid in self.weather}
        for rid, w in weather.items():
            for name, values in self.weather[rid].values.items():
                w.values[name][:] = values
            _set(w, 'precip_mm', date(YEAR, 6, 24), WEATHER_END, 50.0)
        again = self._run(date(YEAR, 7, 1), facts=self.full, weather=weather)
        self.assertEqual([f.forecast for f in again.forecasts], [f.forecast for f in base.forecasts])

    def test_forecast_is_never_negative(self):
        facts = {rid: {y: 0.05 for y in by_year} for rid, by_year in self.facts.items()}
        facts[1] = {y: max(0.4 - 0.05 * (y - 2014), 0.01) for y in self.facts[1]}
        run = self._run(date(YEAR, 5, 20), facts=facts)
        for f in run.forecasts:
            self.assertGreaterEqual(f.forecast, 0.0)
            self.assertGreaterEqual(f.ci_lower, 0.0)

    def test_no_facts(self):
        run = build_forecast({}, {}, {}, YEAR, date(YEAR, 7, 1))
        self.assertEqual((run.method, run.forecasts), (TREND, []))


def _mpoly():
    return MultiPolygon(Polygon((
        (36.9, 54.9), (37.2, 54.9), (37.2, 55.2), (36.9, 55.2), (36.9, 54.9),
    )))


class ForecastYieldCommandTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        full, series, weather = _synthetic_weather(n_regions=10)
        regions = [
            Region.objects.create(name=f'Регион {i}', code=f'fy{i}', geom=_mpoly())
            for i in sorted(full)
        ]
        ids = {old: region.pk for old, region in zip(sorted(full), regions)}
        cls.regions = regions
        cls.facts = {ids[rid]: {y: v for y, v in by_year.items() if y < YEAR}
                     for rid, by_year in full.items()}
        cls.series = {(ids[rid], y): value for (rid, y), value in series.items()}
        cls.weather = {ids[rid]: w for rid, w in weather.items()}

    def _run(self, *args, facts=None):
        out = io.StringIO()
        facts = self.facts if facts is None else facts
        with patch('agrocosmos.services.yield_forecast.load_facts', return_value=facts), \
                patch('agrocosmos.services.yield_forecast.load_ndvi_series', return_value=self.series), \
                patch('agrocosmos.services.yield_forecast.load_weather', return_value=self.weather):
            call_command('forecast_yield', '--crop', 'grains_total', '--year', str(YEAR),
                         *args, stdout=out)
        return out.getvalue()

    def test_saves_forecasts_and_production_model(self):
        old = YieldForecastModel.objects.create(
            scope='national', crop=YieldCrop.GRAINS_TOTAL, model_version='trivial_v1',
            coefficients={}, intercept=0.0, feature_names=[], feature_scaler={},
            r2_train=0, r2_cv=0, rmse_cv=0.5, rmse_pct=15, n_samples=1, train_years=[],
            residuals_cv=[], is_production=True,
        )
        out = self._run('--date', f'{YEAR}-07-01')
        self.assertIn('Выбрано: погода', out)
        self.assertIn('Сохранено прогнозов: 10', out)

        model = YieldForecastModel.objects.get(is_production=True)
        old.refresh_from_db()
        self.assertFalse(old.is_production)
        self.assertEqual(model.model_version, 'weather_v1')
        self.assertEqual(model.diagnostics['cutoff'], '07-01')
        self.assertIn('w_precip_spring', model.coefficients)
        self.assertEqual(set(model.feature_scaler), {'means', 'stds'})
        self.assertGreater(len(model.residuals_cv), 100)

        forecasts = YieldForecast.objects.filter(is_latest=True)
        self.assertEqual(forecasts.count(), 10)
        fc = forecasts.get(region=self.regions[0])
        self.assertEqual((fc.year, fc.crop, fc.model_id), (YEAR, 'grains_total', model.pk))
        self.assertEqual(fc.forecasted_at, date(YEAR, 7, 1))
        self.assertLess(fc.ci_lower, fc.forecast_t_per_ha)
        self.assertGreater(fc.ci_upper, fc.forecast_t_per_ha)
        self.assertTrue(0.0 < fc.season_progress < 1.0)
        self.assertIn('w_precip_spring', fc.features_used)
        # «Базовая линия» в API — тренд субъекта.
        baseline = model.diagnostics['regional_baselines'][str(self.regions[0].pk)]
        self.assertEqual(baseline['slope'], 0.0)
        self.assertNotEqual(baseline['intercept'], fc.forecast_t_per_ha)

    def test_rerun_keeps_history_of_refinement(self):
        self._run('--date', f'{YEAR}-05-20')
        self._run('--date', f'{YEAR}-07-01')
        self.assertEqual(YieldForecast.objects.count(), 20)
        self.assertEqual(YieldForecast.objects.filter(is_latest=True).count(), 10)
        latest = YieldForecast.objects.filter(is_latest=True).first()
        self.assertEqual(latest.model.model_version, 'weather_v1')
        first = YieldForecast.objects.filter(is_latest=False).first()
        self.assertEqual(first.model.model_version, 'trend_v1')
        self.assertEqual(YieldForecastModel.objects.filter(is_production=True).count(), 1)

    def test_season_end_is_not_recomputed(self):
        self._run('--date', f'{YEAR}-10-05')
        out = self._run('--date', f'{YEAR}-10-12')
        self.assertIn('Итог сезона уже сохранён', out)
        self.assertEqual(YieldForecast.objects.count(), 10)
        self._run('--date', f'{YEAR}-10-12', '--force')
        self.assertEqual(YieldForecast.objects.count(), 20)

    def test_region_missing_from_new_run_keeps_its_latest_forecast(self):
        self._run('--date', f'{YEAR}-05-20')
        lost = self.regions[0].pk
        facts = {rid: by_year for rid, by_year in self.facts.items() if rid != lost}
        self._run('--date', f'{YEAR}-07-01', facts=facts)
        self.assertTrue(YieldForecast.objects.filter(region_id=lost, is_latest=True).exists())
        self.assertEqual(YieldForecast.objects.filter(is_latest=True).count(), 10)

    def test_dry_run_saves_nothing(self):
        out = self._run('--date', f'{YEAR}-07-01', '--dry-run')
        self.assertIn('Dry-run', out)
        self.assertFalse(YieldForecast.objects.exists())
        self.assertFalse(YieldForecastModel.objects.exists())

    def test_no_facts(self):
        out = self._run('--date', f'{YEAR}-07-01', facts={})
        self.assertIn('Прогнозов нет', out)
        self.assertFalse(YieldForecast.objects.exists())


class SharedHelpersTests(SimpleTestCase):

    def test_synthetic_weather_covers_forecast_season(self):
        # Страховка для тестов выше: ряд погоды покрывает сезон YEAR.
        self.assertLessEqual(WEATHER_START, date(YEAR - 1, 9, 1))
        self.assertGreaterEqual(WEATHER_END, date(YEAR, 9, 30))
        self.assertEqual(FLAT['precip_mm'], 1.0)


class RegionGateTests(SimpleTestCase):
    """Правило точности по субъектам (прогноз по субъектам других стран)."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        full, cls.series, cls.weather = _synthetic_weather()
        # Субъект 1 — «орошаемый»: урожайность от погоды не зависит.
        rng = np.random.default_rng(5)
        full[1] = {y: 4.0 + 0.02 * (y - 2000) + rng.normal(scale=0.4) for y in full[1]}
        # Субъект 2 — молодой: истории мало, судить о модели нельзя.
        full[2] = {y: v for y, v in full[2].items() if y >= 2012}
        cls.facts = {rid: {y: v for y, v in by_year.items() if y < YEAR}
                     for rid, by_year in full.items()}

    def _run(self, **options):
        return build_forecast(
            self.facts, self.series, self.weather, YEAR, date(YEAR, 9, 1), **options)

    def test_gate_leaves_trend_where_model_is_not_better(self):
        run = self._run(use_ndvi=False, gate_by_region=True)
        self.assertEqual(run.method, WEATHER)   # NDVI не используется и в сентябре
        by_region = {f.region_id: f for f in run.forecasts}
        for rid in (1, 2):
            self.assertFalse(by_region[rid].model_used)
            self.assertEqual(by_region[rid].forecast, by_region[rid].trend)
            self.assertEqual(by_region[rid].features, {})
        self.assertLess(run.region_skills[1], 2.0)
        self.assertNotIn(2, run.region_skills)
        for rid in range(3, 13):
            self.assertTrue(by_region[rid].model_used)
            self.assertGreater(run.region_skills[rid], 2.0)
            self.assertIn('w_precip_spring', by_region[rid].features)
        # Интервал «орошаемого» субъекта — по ошибкам тренда: шире модельного.
        width = {rid: f.ci_upper - f.ci_lower for rid, f in by_region.items()}
        self.assertGreater(width[1], width[3])

    def test_without_gate_model_is_applied_to_all(self):
        run = self._run()
        self.assertEqual(run.method, WEATHER_NDVI)
        self.assertTrue(all(f.model_used for f in run.forecasts))
        self.assertEqual(run.region_skills, {})


class ForeignRegionsTests(TestCase):
    """Прогноз по субъектам другой страны: команда и API."""

    @classmethod
    def setUpTestData(cls):
        full, series, weather = _synthetic_weather(n_regions=10)
        rng = np.random.default_rng(5)
        full[1] = {y: 4.0 + 0.02 * (y - 2000) + rng.normal(scale=0.4) for y in full[1]}
        cls.ru = Region.objects.create(name='Регион РФ', code='ru1', geom=_mpoly())
        regions = [
            Region.objects.create(name=f'Область {i}', code=f'kz{i}', country='KZ', geom=_mpoly())
            for i in sorted(full)
        ]
        # Субъект без статистики урожайности — остаётся на страновом прогнозе.
        cls.no_stat = Region.objects.create(name='Алматы', code='kz-a', country='KZ', geom=_mpoly())
        ids = {old: region.pk for old, region in zip(sorted(full), regions)}
        cls.regions = regions
        cls.facts = {ids[rid]: {y: v for y, v in by_year.items() if y < YEAR}
                     for rid, by_year in full.items()}
        cls.weather = {ids[rid]: w for rid, w in weather.items()}

    def _run(self, *args, facts=None):
        out = io.StringIO()
        with patch('agrocosmos.services.yield_forecast.load_facts',
                   return_value=self.facts if facts is None else facts), \
                patch('agrocosmos.services.yield_forecast.load_ndvi_series', return_value={}), \
                patch('agrocosmos.services.yield_forecast.load_weather', return_value=self.weather):
            call_command('forecast_yield', '--crop', 'grains_total', '--year', str(YEAR),
                         '--date', f'{YEAR}-09-01', *args, stdout=out)
        return out.getvalue()

    def _model(self, **kwargs):
        return YieldForecastModel.objects.create(
            crop=YieldCrop.GRAINS_TOTAL, coefficients={}, intercept=0.0, feature_names=[],
            feature_scaler={}, r2_train=0, r2_cv=0, rmse_cv=0.5, rmse_pct=15, n_samples=1,
            train_years=[], residuals_cv=[], is_production=True, **kwargs,
        )

    def _api(self, **params):
        return self.client.get(
            '/agrocosmos/api/yield/forecast/', {'year': YEAR, 'crop': 'grains_total', **params},
        ).json()

    def test_country_run_keeps_models_of_other_countries(self):
        ru_model = self._model(scope='national', model_version='weather_v1')
        out = self._run('--country', 'kz')
        self.assertIn('grains_total, KZ', out)
        self.assertIn('С поправкой модели: 9; по тренду субъекта', out)
        self.assertIn('Область 1: ', out)
        self.assertIn('тренд субъекта, навык на прошлых годах', out)
        ru_model.refresh_from_db()
        self.assertTrue(ru_model.is_production)
        kz_model = YieldForecastModel.objects.exclude(pk=ru_model.pk).get()
        self.assertEqual(kz_model.diagnostics['country'], 'KZ')
        self.assertEqual(kz_model.diagnostics['trend_only_regions'], [self.regions[0].pk])
        self.assertEqual(kz_model.model_version, 'weather_v1')
        # Повторный расчёт страны заменяет только её модель.
        self._run('--country', 'KZ')
        ru_model.refresh_from_db()
        self.assertTrue(ru_model.is_production)
        self.assertEqual(YieldForecastModel.objects.filter(is_production=True).count(), 2)

    def test_mixed_scopes_rejected(self):
        from django.core.management.base import CommandError
        for args in (('--country', 'KZ', '--country-level'), ('--countries', 'KZ')):
            with self.assertRaises(CommandError):
                self._run(*args)

    def test_api_regions_with_country_fallback(self):
        self._run('--country', 'KZ')
        countries_model = self._model(
            scope=YieldForecastModel.Scope.COUNTRIES, model_version='country_pooled_v1',
            diagnostics={'skills': {'KZ': 20.0},
                         'country_baselines': {'KZ': {'intercept': 1.2, 'slope': 0.0}}},
        )
        YieldForecast.objects.create(
            country='KZ', year=YEAR, crop=YieldCrop.GRAINS_TOTAL, forecasted_at=date(YEAR, 9, 1),
            season_progress=1.0, forecast_t_per_ha=1.1, ci_lower=0.9, ci_upper=1.3,
            features_used={}, model=countries_model, is_latest=True,
        )
        data = self._api(country='KZ')
        self.assertEqual(data['scope'], 'region')
        self.assertEqual(len(data['forecasts']), 10)
        self.assertEqual(data['model']['version'], 'weather_v1')
        by_region = {fc['region_id']: fc for fc in data['forecasts']}
        self.assertNotIn(self.no_stat.pk, by_region)
        trend_only = by_region[self.regions[0].pk]
        self.assertFalse(trend_only['model_used'])
        self.assertEqual(trend_only['forecast_t_per_ha'], trend_only['baseline_t_per_ha'])
        self.assertTrue(by_region[self.regions[1].pk]['model_used'])
        fallback = data['country_forecast']
        self.assertEqual((fallback['country'], fallback['forecast_t_per_ha']), ('KZ', 1.1))
        self.assertTrue(fallback['model_used'])
        # Культура без регионального прогноза — прежний страновой ответ.
        self.assertEqual(self._api(country='KZ', crop='wheat')['scope'], 'country')

    def test_api_default_scope_has_only_russian_regions(self):
        self._run('--country', 'KZ')
        data = self._api()
        self.assertEqual((data['scope'], data['forecasts'], data['model']), ('region', [], None))
        self.assertIsNone(data['country_forecast'])


class RegionLimitsTests(SimpleTestCase):
    """Прогноз с поправкой не выходит за пределы истории субъекта."""

    def test_forecast_is_kept_within_region_history(self):
        full, series, weather = _synthetic_weather()
        facts = {rid: {y: v for y, v in by_year.items() if y < YEAR}
                 for rid, by_year in full.items()}
        # Небывало сухая весна в субъекте 3: модель уводит прогноз ниже минимума.
        _set(weather[3], 'precip_mm', date(YEAR, 4, 1), date(YEAR, 5, 31), 0.0)
        free = build_forecast(facts, series, weather, YEAR, date(YEAR, 7, 1))
        limited = build_forecast(
            facts, series, weather, YEAR, date(YEAR, 7, 1), gate_by_region=True)
        lowest = min(facts[3].values())
        value_free, value_limited = (
            next(f.forecast for f in run.forecasts if f.region_id == 3)
            for run in (free, limited)
        )
        self.assertLess(value_free, lowest)
        self.assertEqual(value_limited, lowest)
        # Остальные субъекты пределы не задевают.
        others = [(a.forecast, b.forecast) for a, b in zip(free.forecasts, limited.forecasts)
                  if a.region_id != 3]
        self.assertTrue(all(abs(a - b) < 1e-9 for a, b in others))


class RegionalSeasonTests(SimpleTestCase):
    """Признаки и даты прогноза от уборочного месяца страны (TR, IR, EG)."""

    def test_seasons_follow_country_harvest_months(self):
        from agrocosmos.services.yield_country import HARVEST_MONTH
        from agrocosmos.services.yield_weather import REGIONAL_SEASONS, regional_season
        for country, season in REGIONAL_SEASONS.items():
            self.assertEqual(season.harvest_month, HARVEST_MONTH[country], country)
        self.assertIsNone(regional_season('RU'))
        self.assertIsNone(regional_season('KZ'))

    def test_dates(self):
        from agrocosmos.services.yield_weather import RegionalSeason
        turkey, egypt = RegionalSeason(7), RegionalSeason(4)
        self.assertEqual(turkey.model_from(2027), date(2027, 4, 1))
        self.assertEqual(turkey.season_end_from(2027), date(2027, 7, 15))
        self.assertEqual(egypt.model_from(2027), date(2027, 1, 1))
        self.assertIsNone(forecast_cutoff(2027, date(2027, 3, 31), turkey))
        self.assertEqual(forecast_cutoff(2027, date(2027, 4, 1), turkey), '04-01')
        self.assertEqual(forecast_cutoff(2027, date(2027, 7, 14), turkey), '07-14')
        self.assertEqual(forecast_cutoff(2027, date(2027, 7, 15), turkey), SEASON_END)
        # Тот же день по российскому календарю — ещё середина сезона.
        self.assertEqual(forecast_cutoff(2027, date(2027, 7, 15)), '07-15')

    def test_features_use_windows_before_harvest_month(self):
        from agrocosmos.services.yield_weather import ROOT_ZONE, RegionalSeason
        weather = _flat_weather()
        # Уборка в июле: середина сезона — февраль–апрель, налив — май–июнь.
        _set(weather, ROOT_ZONE, date(YEAR, 2, 1), date(YEAR, 4, 30), 0.40)
        _set(weather, ROOT_ZONE, date(YEAR, 5, 1), date(YEAR, 6, 30), 0.10)
        season = RegionalSeason(7)
        full = season.features(weather, YEAR, date(YEAR, 9, 30))
        self.assertAlmostEqual(full['s_soil_mid'], 0.40)
        self.assertAlmostEqual(full['s_soil_late'], 0.10)
        # На 10 мая налив только начался: признака ещё нет, будущее не видно.
        early = season.features(weather, YEAR, date(YEAR, 5, 10))
        self.assertEqual(list(early), ['s_soil_mid'])
        self.assertIsNone(season.features(weather, YEAR, date(YEAR, 1, 20)))

    def test_forecast_and_backtest_use_season_features(self):
        from agrocosmos.services.yield_backtest import backtest
        from agrocosmos.services.yield_weather import ROOT_ZONE, RegionalSeason
        rng = np.random.default_rng(7)
        season = RegionalSeason(7)
        facts, weather = {}, {}
        for rid in range(1, 11):
            weather[rid] = _flat_weather()
            facts[rid] = {}
            for year in range(2000, YEAR + 1):
                wet = rng.uniform(-0.1, 0.1)
                _set(weather[rid], ROOT_ZONE, date(year, 5, 1), date(year, 6, 30), 0.3 + wet)
                facts[rid][year] = 2.0 + 0.03 * (year - 2000) + 8.0 * wet
        truth = {rid: by_year.pop(YEAR) for rid, by_year in facts.items()}

        # В апреле сезон идёт, но налива ещё не было — модели нечем отличиться.
        april = build_forecast(facts, {}, weather, YEAR, date(YEAR, 4, 20),
                               use_ndvi=False, gate_by_region=True, season=season)
        self.assertEqual((april.cutoff, april.method), ('04-20', TREND))
        july = build_forecast(facts, {}, weather, YEAR, date(YEAR, 7, 20),
                              use_ndvi=False, gate_by_region=True, season=season)
        self.assertEqual((july.cutoff, july.method), (SEASON_END, WEATHER))
        self.assertEqual(july.feature_names, ['s_soil_mid', 's_soil_late'])
        self.assertLess(
            _rmse([f.forecast for f in july.forecasts], [truth[f.region_id] for f in july.forecasts]),
            # Остаток — ошибка самого тренда, которую погода не исправляет.
            0.7 * _rmse([f.trend for f in july.forecasts], [truth[f.region_id] for f in july.forecasts]),
        )
        # Без сезона страны тот же расчёт идёт по российским окнам.
        calendar = build_forecast(facts, {}, weather, YEAR, date(YEAR, 7, 20), use_ndvi=False)
        self.assertNotIn('s_soil_late', calendar.feature_names)

        result = backtest(facts, {}, weather, cutoffs=['07-01'], weather_features=season.features)
        variant = next(v for v in result['cutoffs'][0]['variants'] if v['name'] == 'weather')
        self.assertEqual(variant['feature_names'], ['s_soil_mid', 's_soil_late'])
        self.assertGreater(variant['skill_pct'], 30.0)


class BoundedTrendTests(SimpleTestCase):
    """Тренд, продлённый на годы без факта, не уходит за пределы наблюдений."""

    def _trend(self, history, year, **options):
        run = build_forecast({1: history}, {}, {}, year, date(year, 12, 1), **options)
        return run.forecasts[0].trend

    def test_extrapolated_trend_is_kept_within_its_window(self):
        # Подъём и спад (Бушир): через два года линейный тренд уходит к нулю.
        history = dict(zip(range(2015, 2025), (2.1, 1.4, 4.0, 1.7, 1.65, 1.5, 0.6, 0.5, 0.9, 0.9)))
        free = self._trend(history, 2026)
        self.assertLess(free, 0.2)
        self.assertEqual(self._trend(history, 2026, gate_by_region=True), 0.5)
        # Рост: тренд не выше лучшего года окна.
        rising = {y: 2.0 + 0.2 * (y - 2015) for y in range(2015, 2025)}
        self.assertAlmostEqual(self._trend(rising, 2026, gate_by_region=True), rising[2024])
        self.assertGreater(self._trend(rising, 2026), rising[2024])

    def test_trend_one_year_ahead_is_not_bounded(self):
        rising = {y: 2.0 + 0.2 * (y - 2015) for y in range(2015, 2025)}
        self.assertAlmostEqual(self._trend(rising, 2025, gate_by_region=True), 4.0)


class FactLagTests(SimpleTestCase):
    """Точность на истории считается в условиях прогноза: факт опаздывает."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        rng = np.random.default_rng(3)
        # Урожайность «гуляет» вокруг уровня: чем старше факт, тем хуже тренд.
        cls.full = {}
        for rid in range(1, 13):
            level, series = 3.0, {}
            for year in range(1995, YEAR + 1):
                level += rng.normal(scale=0.25)
                series[year] = level + rng.normal(scale=0.1)
            cls.full[rid] = series

    def _run(self, last_fact, **options):
        facts = {rid: {y: v for y, v in h.items() if y <= last_fact} for rid, h in self.full.items()}
        return build_forecast(facts, {}, {}, YEAR, date(YEAR, 12, 1), **options)

    @staticmethod
    def _width(run):
        return float(np.mean([f.ci_upper - f.ci_lower for f in run.forecasts]))

    def test_interval_widens_when_facts_are_late(self):
        fresh = self._run(YEAR - 1, gate_by_region=True)
        late = self._run(YEAR - 3, gate_by_region=True)
        self.assertGreater(self._width(late), 1.25 * self._width(fresh))
        # Без учёта опоздания интервал от давности факта почти не зависит.
        naive = self._run(YEAR - 3)
        self.assertLess(self._width(naive), 1.1 * self._width(self._run(YEAR - 1)))
        self.assertGreater(late.metrics['rmse_cv'], 1.2 * fresh.metrics['rmse_cv'])

    def test_lagged_trend_uses_facts_of_the_same_age(self):
        from agrocosmos.services.yield_forecast import _lagged_trend, _samples
        facts = {1: {y: v for y, v in self.full[1].items() if y <= YEAR - 2}}
        history, _ = _samples(facts, YEAR, 10)
        lagged = _lagged_trend(facts, history, YEAR, 10)
        sample_year = history[-1][1]
        expected = build_forecast(
            {1: {y: v for y, v in facts[1].items() if y <= sample_year - 2}}, {}, {},
            sample_year, date(sample_year, 12, 1), gate_by_region=True,
        ).forecasts[0].trend
        self.assertAlmostEqual(lagged[-1], expected)
        self.assertNotAlmostEqual(lagged[-1], history[-1][3])
        # Факт прошлого года известен — тренд истории обычный.
        fresh = {1: {y: v for y, v in self.full[1].items() if y <= YEAR - 1}}
        history, _ = _samples(fresh, YEAR, 10)
        np.testing.assert_allclose(_lagged_trend(fresh, history, YEAR, 10), [h[3] for h in history])

    def test_symmetric_interval(self):
        errors = np.concatenate([np.full(80, -0.1), np.full(20, 1.0)])
        levels, targets = np.ones(100), np.ones(2)
        low, high = interval_bounds(errors, levels, targets, symmetric=True)
        self.assertEqual((low[0], high[0]), (-high[0], high[0]))
        self.assertGreater(high[0], 0.1)
        low, high = interval_bounds(errors, levels, targets)
        self.assertAlmostEqual(low[0], -0.1)

    def test_backtest_with_fact_lag(self):
        from agrocosmos.services.yield_backtest import backtest
        fresh = backtest(self.full, {}, None)['trend_all']
        late = backtest(self.full, {}, None, fact_lag=3)['trend_all']
        self.assertGreater(late['rmse'], 1.2 * fresh['rmse'])
        self.assertLess(late['n'], fresh['n'])
