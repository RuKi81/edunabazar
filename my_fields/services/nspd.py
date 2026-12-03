"""Обращения к НСПД (Росреестр) за сведениями об участках для карты /me/gis.

Через этот модуль идут только «точечные» запросы — атрибуты участка по
клику (WMS GetFeatureInfo) и поиск по кадастровому номеру. Картинки слоя
проксирует и кэширует nginx (``deploy/nginx.conf``).

API НСПД неофициальный, а все пользователи портала ходят в него с одного
IP сервера, поэтому бан от НСПД бьёт по всем сразу. Отсюда два правила:

* **лимит частоты** — не чаще одного запроса в ``MIN_INTERVAL_S`` секунд на
  весь сервер; лишние получают отказ сразу (клиент повторяет сам);
* **предохранитель** — на первый же ``403`` от НСПД прекращаем любые
  обращения на ``BLOCK_S`` секунд. Повторные запросы во время временного
  блока, по опыту, превращают его в постоянный.

Состояние обоих — в общем кэше (Redis в проде), т.е. едино для всех
воркеров gunicorn.
"""
from __future__ import annotations

import logging
import re
import time
import warnings

import requests
from django.core.cache import cache
from urllib3.exceptions import InsecureRequestWarning

logger = logging.getLogger(__name__)

WMS_URL = 'https://nspd.gov.ru/api/aeggis/v4/36048/wms'
SEARCH_URL = 'https://nspd.gov.ru/api/geoportal/v2/search/geoportal'
# У WMS и поискового API защита НСПД требует разный Referer.
WMS_REFERER = 'https://nspd.gov.ru/map'
SEARCH_REFERER = 'https://nspd.gov.ru/map?thematic=PKK'

MIN_INTERVAL_S = 2
BLOCK_S = 15 * 60
TIMEOUT = (5, 20)

CAD_NUM_RE = re.compile(r'^\d{1,2}:\d{1,2}:\d{1,7}:\d+$')

_BLOCK_KEY = 'nspd:blocked_until'
_SLOT_KEY = 'nspd:slot'


class NspdError(Exception):
    """НСПД недоступен или ответил неожиданно."""


class NspdBlocked(NspdError):
    """Сработал предохранитель: к НСПД не обращаемся ещё ``retry_after`` с."""

    def __init__(self, retry_after: int):
        super().__init__(f'NSPD blocked for {retry_after}s')
        self.retry_after = retry_after


class NspdRateLimited(NspdError):
    """Слишком частые запросы: повторить через ``retry_after`` с."""

    def __init__(self, retry_after: int = MIN_INTERVAL_S):
        super().__init__('NSPD rate limited')
        self.retry_after = retry_after


def block_remaining() -> int:
    """Сколько секунд ещё действует предохранитель (0 — не действует)."""
    until = cache.get(_BLOCK_KEY)
    if not until:
        return 0
    return max(0, int(until - time.time()) + 1)


def trip_block() -> int:
    """Включить предохранитель; уже включённый не продлевается.

    Не продлеваем намеренно: иначе каждый новый клиент, получив отказ,
    отодвигал бы срок, и блок не кончался бы, пока открыта хоть одна карта.
    """
    if cache.add(_BLOCK_KEY, time.time() + BLOCK_S, BLOCK_S):
        logger.warning('NSPD returned 403: requests paused for %ss', BLOCK_S)
    return block_remaining()


def _get(url: str, referer: str, user_agent: str) -> requests.Response:
    remaining = block_remaining()
    if remaining:
        raise NspdBlocked(remaining)
    if not cache.add(_SLOT_KEY, 1, MIN_INTERVAL_S):
        raise NspdRateLimited()
    headers = {'Referer': referer, 'User-Agent': user_agent or 'Mozilla/5.0'}
    try:
        with warnings.catch_warnings():
            # У nspd.gov.ru сертификат Минцифры, которого нет в certifi.
            warnings.simplefilter('ignore', InsecureRequestWarning)
            resp = requests.get(url, headers=headers, timeout=TIMEOUT, verify=False)
    except requests.RequestException as exc:
        raise NspdError(f'NSPD request failed: {exc}') from exc
    if resp.status_code == 403:
        raise NspdBlocked(trip_block())
    return resp


def _json(resp: requests.Response) -> dict:
    try:
        data = resp.json()
    except ValueError as exc:
        raise NspdError('NSPD returned non-JSON') from exc
    return data if isinstance(data, dict) else {}


def feature_info(bbox: tuple[float, float, float, float], size: int,
                 user_agent: str = '') -> list[dict]:
    """Участки в центре окна ``bbox`` (EPSG:3857) размером ``size`` px.

    Возвращает GeoJSON-объекты НСПД (геометрия в EPSG:3857, атрибуты в
    ``properties.options``); пустой список — в точке ничего нет.
    """
    half = size // 2
    url = (
        f'{WMS_URL}?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetFeatureInfo'
        '&LAYERS=36048&QUERY_LAYERS=36048&STYLES=&FORMAT=image/png'
        '&INFO_FORMAT=application/json&CRS=EPSG:3857&FEATURE_COUNT=5'
        f'&WIDTH={size}&HEIGHT={size}&I={half}&J={half}'
        f'&BBOX={",".join(repr(float(v)) for v in bbox)}'
    )
    resp = _get(url, WMS_REFERER, user_agent)
    if resp.status_code != 200:
        raise NspdError(f'NSPD GetFeatureInfo: HTTP {resp.status_code}')
    return _json(resp).get('features') or []


def search_parcel(cad_num: str, user_agent: str = '') -> list[dict]:
    """Участок с кадастровым номером ``cad_num``; пустой список — не найден.

    Поиск НСПД сквозной (участки, здания, сооружения) и нечёткий, поэтому
    оставляем только объект с точно таким номером.
    """
    if not CAD_NUM_RE.match(cad_num):
        raise ValueError('bad cadastral number')
    url = f'{SEARCH_URL}?thematicSearchId=1&query={cad_num}'
    resp = _get(url, SEARCH_REFERER, user_agent)
    if resp.status_code == 404:
        return []
    if resp.status_code != 200:
        raise NspdError(f'NSPD search: HTTP {resp.status_code}')
    features = (_json(resp).get('data') or {}).get('features') or []
    return [
        f for f in features
        if ((f.get('properties') or {}).get('options') or {}).get('cad_num') == cad_num
    ]
