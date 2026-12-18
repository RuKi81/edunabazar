"""Тесты странового прогноза урожайности: ``services/yield_country.py``
и ветки ``--country-level`` команд ``backtest_yield``/``forecast_yield``.

Синтетика: урожай страны = тренд + 3·(отклонение осадков в наливе от нормы
страны). Египет сделан без сигнала (плоское окно осадков): pooled-модель
должна давать ему «только тренд» по правилу навыка.
"""
import io
from datetime import date
from unittest.mock import patch

import numpy as np
from django.core.management import call_command
from django.test import SimpleTestCase, TestCase

from agrocosmos.models import YieldForecast, YieldForecastModel
from agrocosmos.services.yield_country import (
    HARVEST_MONTH, compute_season_features, forecast_country, month_window,
)
from agrocosmos.tests.test_yield_backtest import (
    WEATHER_END, WEATHER_START, _flat_weather, _set,
)

COUNTRIES = ('KZ', 'BY', 'TR', 'IR', 'EG')
YEAR = 2024
SERVICE = 'agrocosmos.services.yield_country'


def _wet_window(cc, year):
    """Окно «осадки в наливе» (H-2..H-1) для страны и года."""
    h = HARVEST_MONTH[cc]
    first = month_window(year, h, -2)
    last = month_window(year, h, 0) - date.resolution
    return first, last


def _synthetic_countries(seed=7):
    """Факты и погода по странам; везде сигнал, кроме EG."""
    rng = np.random.default_rng(seed)
    facts, weather = {}, {}
    for k, cc in enumerate(COUNTRIES):
        base = 2.0 + 0.5 * k
        weather[cc] = _flat_weather()
        facts[cc] = {}
        for year in range(2000, YEAR + 1):
            if cc == 'EG':
                wet = 0.0
            else:
                # В прогнозном году — выраженная аномалия, чтобы прогноз
                # отличался от тренда направленно.
                wet = 0.4 if year == YEAR else rng.uniform(-0.5, 0.5)
                first, last = _wet_window(cc, year)
                _set(weather[cc], 'precip_mm', first, last, 2.0 + 2.0 * wet)
            facts[cc][year] = base + 0.05 * (year - 2000) + 3.0 * wet
    return facts, weather


def _loaders(facts, weather):
    bounds = (WEATHER_START, WEATHER_END)
    return (
        patch(f'{SERVICE}.load_country_facts', return_value=facts),
        patch(f'{SERVICE}._weather_bounds', return_value=bounds),
        patch(
            f'{SERVICE}.load_country_weather',
            side_effect=lambda cc, df, dt: weather.get(cc),
        ),
    )


class MonthWindowTests(SimpleTestCase):

    def test_offsets(self):
        self.assertEqual(month_window(2024, 9, 0), date(2024, 9, 1))
        self.assertEqual(month_window(2024, 9, -2), date(2024, 7, 1))
        self.assertEqual(month_window(2024, 4, -8), date(2023, 8, 1))
        self.assertEqual(month_window(2024, 1, -1), date(2023, 12, 1))
        self.assertEqual(month_window(2024, 8, 1), date(2024, 9, 1))


class SeasonFeatureTests(SimpleTestCase):

    def test_flat_weather_values(self):
        feats = compute_season_features(_flat_weather(), 2020, HARVEST_MONTH['KZ'])
        self.assertIsNotNone(feats)
        # Осадки 1 мм/сутки: январь–март 2020 (H-8..H-6 для H=9).
        self.assertAlmostEqual(feats['s_precip_early'], 91.0)
        # Налив H-2..H-1: июль–август 2020.
        self.assertAlmostEqual(feats['s_precip_late'], 62.0)
        # Мороз в середине сезона H-5..H-3: апрель–июнь.
        self.assertEqual(feats['s_tmin'], 5.0)

    def test_harvest_month_shifts_windows(self):
        weather = _flat_weather()
        _set(weather, 'precip_mm', date(2020, 3, 1), date(2020, 3, 31), 5.0)
        ir = compute_season_features(weather, 2020, HARVEST_MONTH['IR'])
        eg = compute_season_features(weather, 2020, HARVEST_MONTH['EG'])
        # H-5..H-3: IR (H=6) → январь–март (91 сутки, високосный год);
        # EG (H=4) → ноябрь–январь (92 сутки), март не входит.
        self.assertAlmostEqual(ir['s_precip_mid'], 91.0 + 4.0 * 31)
        self.assertAlmostEqual(eg['s_precip_mid'], 92.0)

    def test_horizon_drops_uncovered_windows(self):
        # За 3 месяца до уборки окно налива и влаги почвы ещё не начались.
        horizon = month_window(2020, HARVEST_MONTH['KZ'], -3)
        feats = compute_season_features(_flat_weather(), 2020, HARVEST_MONTH['KZ'], horizon)
        self.assertNotIn('s_precip_late', feats)
        self.assertNotIn('s_soil', feats)
        self.assertIn('s_precip_early', feats)


class CountryForecastTests(TestCase):

    @classmethod
    def setUpTestData(cls):
        cls.facts, cls.weather = _synthetic_countries()
        # Регионы не нужны сервису, но FK модели требует существования справочника.
        cls.facts_past = {cc: {y: v for y, v in hist.items() if y < YEAR}
                         for cc, hist in cls.facts.items()}

    def _forecast(self, forecast_date=date(YEAR, 9, 15), **options):
        p_facts, p_bounds, p_weather = _loaders(self.facts_past, self.weather)
        with p_facts, p_bounds, p_weather:
            return forecast_country('grains_total', YEAR, forecast_date, **options)

    def test_only_limits_forecasts_but_not_training(self):
        full = {f['country']: f for f in self._forecast()['forecasts']}
        limited = self._forecast(only=['KZ'])
        self.assertEqual([f['country'] for f in limited['forecasts']], ['KZ'])
        kz = limited['forecasts'][0]
        self.assertEqual(kz['forecast'], full['KZ']['forecast'])
        self.assertEqual(kz['skill_pct'], full['KZ']['skill_pct'])
        self.assertIsNone(self._forecast(only=[]))

    def test_forecast_applies_model_only_where_skillful(self):
        result = self._forecast()
        self.assertIsNotNone(result)
        by_cc = {f['country']: f for f in result['forecasts']}
        self.assertEqual(set(by_cc), set(COUNTRIES))
        for cc in ('KZ', 'BY', 'TR', 'IR'):
            f = by_cc[cc]
            self.assertTrue(f['model_used'], cc)
            self.assertGreater(f['skill_pct'], 15.0, cc)
            # Поправка в сторону факта: синтетика даёт модели сильный навык.
            self.assertLess(
                abs(f['forecast'] - self.facts[cc][YEAR]),
                abs(f['trend'] - self.facts[cc][YEAR]),
                cc,
            )
        eg = by_cc['EG']
        self.assertFalse(eg['model_used'])
        self.assertEqual(eg['deviation'], 0.0)
        self.assertEqual(eg['forecast'], eg['trend'])
        for f in by_cc.values():
            self.assertLess(f['ci_lower'], f['forecast'])
            self.assertGreater(f['ci_upper'], f['forecast'])

    def test_no_future_facts(self):
        # Удаление факта прогнозного года не должно менять прогноз.
        first = self._forecast()
        changed = {cc: dict(hist) for cc, hist in self.facts_past.items()}
        for hist in changed.values():
            hist[YEAR] = 99.0
        p_facts, p_bounds, p_weather = _loaders(changed, self.weather)
        with p_facts, p_bounds, p_weather:
            second = forecast_country('grains_total', YEAR, date(YEAR, 9, 15))
        for a, b in zip(first['forecasts'], second['forecasts']):
            self.assertEqual((a['country'], a['forecast']), (b['country'], b['forecast']))

    def test_command_saves_country_forecasts(self):
        p_facts, p_bounds, p_weather = _loaders(self.facts_past, self.weather)
        out = io.StringIO()
        with p_facts, p_bounds, p_weather:
            call_command(
                'forecast_yield', '--country-level', '--crop', 'grains_total',
                '--year', str(YEAR), '--date', f'{YEAR}-09-15', stdout=out,
            )
        text = out.getvalue()
        self.assertIn('Сохранено прогнозов: 5', text)
        model = YieldForecastModel.objects.get(is_production=True)
        self.assertEqual(model.scope, YieldForecastModel.Scope.COUNTRIES)
        self.assertEqual(model.model_version, 'country_pooled_v1')
        self.assertIn('s_precip_late', model.coefficients)
        forecasts = YieldForecast.objects.filter(is_latest=True)
        self.assertEqual(forecasts.count(), 5)
        fc = forecasts.get(country='KZ')
        self.assertIsNone(fc.region_id)
        self.assertIsNone(fc.district_id)
        self.assertEqual((fc.year, fc.crop), (YEAR, 'grains_total'))
        self.assertLess(fc.ci_lower, fc.forecast_t_per_ha)
        self.assertIn('s_precip_late', fc.features_used)

    def test_backtest_command(self):
        p_facts, p_bounds, p_weather = _loaders(self.facts_past, self.weather)
        out = io.StringIO()
        with p_facts, p_bounds, p_weather:
            call_command(
                'backtest_yield', '--country-level', '--crop', 'grains_total',
                '--months-before', '0', stdout=out,
            )
        text = out.getvalue()
        self.assertIn('Бэктест странового прогноза', text)
        self.assertIn('KZ:', text)


class CountryForecastApiTests(TestCase):
    """API ``api/yield/forecast/?country=<cc>`` — страновой scope."""

    @classmethod
    def setUpTestData(cls):
        facts, weather = _synthetic_countries()
        facts = {cc: {y: v for y, v in hist.items() if y < YEAR}
                 for cc, hist in facts.items()}
        p_facts, p_bounds, p_weather = _loaders(facts, weather)
        with p_facts, p_bounds, p_weather:
            call_command(
                'forecast_yield', '--country-level', '--crop', 'grains_total',
                '--year', str(YEAR), '--date', f'{YEAR}-09-15',
                stdout=io.StringIO(),
            )

    def test_country_scope(self):
        r = self.client.get(
            '/agrocosmos/api/yield/forecast/',
            {'year': YEAR, 'crop': 'grains_total', 'country': 'KZ'},
        )
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertTrue(data['ok'])
        self.assertEqual(data['scope'], 'country')
        self.assertEqual(len(data['forecasts']), 1)
        fc = data['forecasts'][0]
        self.assertEqual(fc['country'], 'KZ')
        self.assertEqual(fc['country_name'], 'Казахстан')
        self.assertIsNone(fc['region_id'])
        self.assertTrue(fc['model_used'])
        self.assertGreater(fc['skill_pct'], 15.0)
        self.assertGreater(fc['forecast_t_per_ha'], 0)
        self.assertLess(fc['ci_lower'], fc['ci_upper'])
        self.assertEqual(
            data['model']['scope'], YieldForecastModel.Scope.COUNTRIES,
        )

    def test_trend_only_country(self):
        r = self.client.get(
            '/agrocosmos/api/yield/forecast/',
            {'year': YEAR, 'crop': 'grains_total', 'country': 'EG'},
        )
        data = r.json()
        self.assertEqual(data['scope'], 'country')
        fc = data['forecasts'][0]
        self.assertFalse(fc['model_used'])
        self.assertAlmostEqual(
            fc['forecast_t_per_ha'], fc['baseline_t_per_ha'], places=2,
        )

    def test_ru_default_scope_unchanged(self):
        r = self.client.get(
            '/agrocosmos/api/yield/forecast/',
            {'year': YEAR, 'crop': 'grains_total'},
        )
        data = r.json()
        self.assertTrue(data['ok'])
        self.assertEqual(data['scope'], 'region')
        # Страновые прогнозы не должны пролезать в региональный ответ.
        self.assertTrue(all(
            fc['country'] is None for fc in data['forecasts']
        ))


class SeasonScheduleTests(TestCase):
    """Расписание странового прогноза: только страны в сезоне."""

    def test_countries_in_season(self):
        from datetime import date
        from agrocosmos.services.yield_country import countries_in_season
        self.assertEqual(countries_in_season(date(2027, 1, 4)), ['EG'])
        self.assertEqual(countries_in_season(date(2027, 4, 14)), ['TR', 'IR', 'EG'])
        self.assertEqual(countries_in_season(date(2027, 4, 15)), ['TR', 'IR'])
        self.assertEqual(countries_in_season(date(2027, 6, 7)), ['RU', 'KZ', 'BY', 'TR', 'IR'])
        self.assertEqual(countries_in_season(date(2027, 9, 14)), ['KZ'])
        self.assertEqual(countries_in_season(date(2027, 9, 15)), [])
        self.assertEqual(countries_in_season(date(2027, 12, 20)), [])
        self.assertEqual(countries_in_season(date(2027, 6, 7), ['KZ', 'EG']), ['KZ'])

    def test_command_skips_run_out_of_season(self):
        out = io.StringIO()
        call_command('forecast_yield', '--country-level', '--in-season',
                     '--date', '2027-11-01', stdout=out)
        self.assertIn('нет стран в сезоне', out.getvalue())
        self.assertFalse(YieldForecast.objects.exists())

    def test_command_passes_only_countries_in_season(self):
        from unittest.mock import patch
        with patch('agrocosmos.services.yield_country.forecast_country',
                   return_value=None) as forecast:
            call_command('forecast_yield', '--country-level', '--in-season',
                         '--crop', 'wheat', '--date', '2027-02-01', stdout=io.StringIO())
        # Модель учится на всех странах, прогноз — только странам в сезоне.
        self.assertEqual(forecast.call_args.kwargs['only'], ['EG'])
        self.assertIsNone(forecast.call_args.kwargs['countries'])

    def test_in_season_needs_country_level(self):
        from django.core.management.base import CommandError
        with self.assertRaises(CommandError):
            call_command('forecast_yield', '--in-season', stdout=io.StringIO())
