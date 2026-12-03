"""Тесты обращений к НСПД: атрибуты по клику, поиск, лимит частоты, предохранитель.

НСПД в тестах не вызывается — ``requests.get`` подменён. Проверяем то, от
чего зависит риск бана IP сервера: что запросы не идут чаще лимита, что
после ``403`` они прекращаются вовсе (включая тайлы — через гейт
``auth_request``) и что наружу принимается только кадастровый номер.
"""
from unittest import mock

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.test import TestCase

from access.models import ResourceGrant
from my_fields.services import nspd
from my_fields.tests.test_gis_access import _mk_legacy

User = get_user_model()

INFO = '/me/gis/api/nspd/info/?bbox=4164035.3,7140885.4,4165000.3,7141850.4'
SEARCH = '/me/gis/api/nspd/search/?query=71:22:060301:95'
AUTH = '/me/gis/api/nspd/auth/'
REPORT = '/me/gis/api/nspd/blocked/'


def _feature(cad_num):
    return {'type': 'Feature', 'geometry': None,
            'properties': {'options': {'cad_num': cad_num}}}


def _resp(status=200, payload=None):
    resp = mock.Mock(status_code=status)
    resp.json.return_value = payload if payload is not None else {}
    return resp


class NspdApiTestCase(TestCase):
    @classmethod
    def setUpTestData(cls):
        cls.roles = {}
        for name in ('viewer', 'nobody'):
            cls.roles[name] = (User.objects.create_user(name, password='x'), _mk_legacy(name))
        ResourceGrant.objects.create(
            legacy_user=cls.roles['viewer'][1], level='view', resource_id=None,
            resource_type=ResourceGrant.ResourceType.GIS_LAYER)

    def setUp(self):
        cache.delete_many([nspd._BLOCK_KEY, nspd._SLOT_KEY])
        self.addCleanup(cache.delete_many, [nspd._BLOCK_KEY, nspd._SLOT_KEY])
        patcher = mock.patch('my_fields.services.nspd.requests.get')
        self.get = patcher.start()
        self.addCleanup(patcher.stop)

    def _login(self, role='viewer'):
        dj, lu = self.roles[role]
        self.client.force_login(dj)
        session = self.client.session
        session['legacy_user_id'] = lu.pk
        session.save()

    # ── Доступ ──
    def test_requires_gis_access(self):
        for url in (INFO, SEARCH):
            self.assertEqual(self.client.get(url).status_code, 401, url)
        self.assertEqual(self.client.post(REPORT).status_code, 401)
        self._login('nobody')
        for url in (INFO, SEARCH):
            self.assertEqual(self.client.get(url).status_code, 403, url)
        self.assertEqual(self.client.post(REPORT).status_code, 403)
        self.get.assert_not_called()
        # Чужой отказ в доступе предохранитель не включает.
        self.assertEqual(nspd.block_remaining(), 0)

    # ── Атрибуты по клику ──
    def test_feature_info_passes_features_through(self):
        self._login()
        self.get.return_value = _resp(payload={'features': [_feature('71:22:060301:95')]})
        resp = self.client.get(INFO, HTTP_USER_AGENT='TestBrowser/1')
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp['Cache-Control'], 'no-store')
        self.assertEqual(len(resp.json()['features']), 1)
        url = self.get.call_args.args[0]
        self.assertIn('REQUEST=GetFeatureInfo', url)
        self.assertIn('BBOX=4164035.3,7140885.4,4165000.3,7141850.4', url)
        self.assertIn('WIDTH=101&HEIGHT=101&I=50&J=50', url)
        headers = self.get.call_args.kwargs['headers']
        self.assertEqual(headers['Referer'], nspd.WMS_REFERER)
        self.assertEqual(headers['User-Agent'], 'TestBrowser/1')
        # Заголовок, на который защита НСПД отвечает 403, не отправляем.
        self.assertNotIn('X-Requested-With', headers)

    def test_feature_info_rejects_bad_bbox(self):
        self._login()
        for bbox in ('', '1,2,3', 'a,b,c,d', '1,2,nan,4', '5,5,1,9', '0,0,900000,900000'):
            resp = self.client.get('/me/gis/api/nspd/info/', {'bbox': bbox})
            self.assertEqual(resp.status_code, 400, bbox)
        self.get.assert_not_called()

    # ── Поиск ──
    def test_search_returns_only_exact_parcel(self):
        self._login()
        self.get.return_value = _resp(payload={'data': {'features': [
            _feature('71:22:060301:950'), _feature('71:22:060301:95')]}})
        resp = self.client.get(SEARCH)
        self.assertEqual(resp.status_code, 200)
        cads = [f['properties']['options']['cad_num'] for f in resp.json()['features']]
        self.assertEqual(cads, ['71:22:060301:95'])
        self.assertEqual(self.get.call_args.kwargs['headers']['Referer'], nspd.SEARCH_REFERER)

    def test_search_not_found_is_empty_list(self):
        self._login()
        self.get.return_value = _resp(status=404, payload={'code': 204})
        resp = self.client.get(SEARCH)
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()['features'], [])

    def test_search_accepts_only_cadastral_number(self):
        self._login()
        for query in ('', 'Тула, Ленина 1', '71:22:060301', '71:22:060301:95&x=1', "71:22:1:1' OR 1"):
            resp = self.client.get('/me/gis/api/nspd/search/', {'query': query})
            self.assertEqual(resp.status_code, 400, query)
        self.get.assert_not_called()

    # ── Лимит частоты ──
    def test_second_request_within_interval_is_rate_limited(self):
        self._login()
        self.get.return_value = _resp(payload={'features': []})
        self.assertEqual(self.client.get(INFO).status_code, 200)
        resp = self.client.get(SEARCH)
        self.assertEqual(resp.status_code, 429)
        self.assertEqual(resp.json()['error'], 'rate_limited')
        self.assertEqual(resp.json()['retry_after'], nspd.MIN_INTERVAL_S)
        self.assertEqual(self.get.call_count, 1)
        # Интервал прошёл — снова можно.
        cache.delete(nspd._SLOT_KEY)
        self.assertEqual(self.client.get(SEARCH).status_code, 200)

    # ── Предохранитель ──
    def test_403_from_nspd_stops_all_requests(self):
        self._login()
        self.get.return_value = _resp(status=403)
        resp = self.client.get(INFO)
        self.assertEqual(resp.status_code, 429)
        self.assertEqual(resp.json()['error'], 'nspd_blocked')
        self.assertGreater(resp.json()['retry_after'], nspd.BLOCK_S - 5)

        cache.delete(nspd._SLOT_KEY)
        self.get.reset_mock()
        self.get.return_value = _resp(payload={'features': []})
        for url in (INFO, SEARCH):
            self.assertEqual(self.client.get(url).json()['error'], 'nspd_blocked', url)
        self.get.assert_not_called()
        # Тайлы: гейт auth_request перестаёт пускать nginx в НСПД.
        self.assertEqual(self.client.get(AUTH).status_code, 403)

    def test_tile_403_report_trips_block_without_extending(self):
        self._login()
        self.assertEqual(self.client.get(AUTH).status_code, 204)
        first = self.client.post(REPORT).json()['retry_after']
        self.assertGreater(first, nspd.BLOCK_S - 5)
        self.assertEqual(self.client.get(AUTH).status_code, 403)
        # Повторное сообщение срок не продлевает.
        with mock.patch('my_fields.services.nspd.time.time',
                        return_value=nspd.time.time() + 600):
            again = self.client.post(REPORT).json()['retry_after']
        self.assertLess(again, first - 590)

    def test_network_error_is_502_and_does_not_trip_block(self):
        self._login()
        self.get.side_effect = nspd.requests.ConnectionError('boom')
        self.assertEqual(self.client.get(INFO).status_code, 502)
        self.assertEqual(nspd.block_remaining(), 0)
