"""OAuth views for VK and OK (Одноклассники) social login."""
import base64
import hashlib
import logging
import secrets
import urllib.parse

import requests
from django.conf import settings
from django.http import HttpRequest, HttpResponse
from django.shortcuts import redirect

from ..models import LegacyUser, SocialAccount

logger = logging.getLogger(__name__)

# ─── helpers ──────────────────────────────────────────────────────────────

def _login_social_user(request: HttpRequest, user: LegacyUser, next_url: str = '') -> HttpResponse:
    """Set session and redirect after successful social auth."""
    request.session['legacy_user_id'] = int(user.id)
    return redirect(next_url or '/adverts/')


def _find_or_start_social(request, provider, provider_uid, profile: dict):
    """
    If SocialAccount exists — log in.
    Otherwise (no linked account, no user with that email) send the visitor
    to email registration — sign-up via social networks is disabled.
    """
    try:
        sa = SocialAccount.objects.select_related('user').get(
            provider=provider, provider_uid=str(provider_uid),
        )
        next_url = request.session.pop('oauth_next', '')
        return _login_social_user(request, sa.user, next_url)
    except SocialAccount.DoesNotExist:
        pass

    # Check if user with same email already exists — link account
    email = (profile.get('email') or '').strip().lower()
    if email:
        try:
            existing = LegacyUser.objects.get(email=email)
            SocialAccount.objects.create(
                user=existing,
                provider=provider,
                provider_uid=str(provider_uid),
                access_token=profile.get('access_token', ''),
                extra_data=profile,
            )
            next_url = request.session.pop('oauth_next', '')
            return _login_social_user(request, existing, next_url)
        except LegacyUser.DoesNotExist:
            pass

    # New user — registration is by email only
    url = '/register/email/?social=1'
    next_url = request.session.pop('oauth_next', '')
    if next_url:
        url += '&next=' + urllib.parse.quote(next_url)
    return redirect(url)


# ─── VK ID (id.vk.com, PKCE) ─────────────────────────────────────────────

def _generate_pkce() -> tuple[str, str]:
    """Generate PKCE code_verifier and code_challenge (S256)."""
    code_verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(code_verifier.encode('ascii')).digest()
    code_challenge = base64.urlsafe_b64encode(digest).rstrip(b'=').decode('ascii')
    return code_verifier, code_challenge


# Allowed provider hints for VK ID unified auth (VK, OK, Mail.ru)
_ALLOWED_PROVIDERS = {'', 'vk', 'ok_ru', 'mail_ru'}


def oauth_vk_start(request: HttpRequest) -> HttpResponse:
    """Redirect user to VK ID authorization page.

    Optional ?provider=ok_ru or ?provider=mail_ru to hint at the login method.
    """
    next_url = (request.GET.get('next') or '').strip()
    if next_url:
        request.session['oauth_next'] = next_url

    provider_hint = (request.GET.get('provider') or '').strip()
    if provider_hint not in _ALLOWED_PROVIDERS:
        provider_hint = ''

    state = secrets.token_urlsafe(16)
    code_verifier, code_challenge = _generate_pkce()

    request.session['oauth_state'] = state
    request.session['oauth_code_verifier'] = code_verifier

    params = {
        'client_id': settings.VK_CLIENT_ID,
        'redirect_uri': settings.VK_REDIRECT_URI,
        'response_type': 'code',
        'state': state,
        'scope': 'email phone',
        'code_challenge': code_challenge,
        'code_challenge_method': 'S256',
    }
    if provider_hint:
        params['provider'] = provider_hint
    url = 'https://id.vk.com/authorize?' + urllib.parse.urlencode(params)
    return redirect(url)


def oauth_vk_callback(request: HttpRequest) -> HttpResponse:
    """Handle VK ID OAuth callback (new id.vk.com API)."""
    error = request.GET.get('error')
    if error:
        logger.warning('VK ID error: %s — %s', error, request.GET.get('error_description', ''))
        return redirect('/login/')

    code = request.GET.get('code', '')
    device_id = request.GET.get('device_id', '')
    state = request.GET.get('state', '')

    if not code or state != request.session.pop('oauth_state', ''):
        logger.warning('VK ID: missing code or state mismatch')
        return redirect('/login/')

    code_verifier = request.session.pop('oauth_code_verifier', '')

    # Exchange code for access_token via VK ID
    try:
        resp = requests.post('https://id.vk.com/oauth2/auth', data={
            'grant_type': 'authorization_code',
            'code': code,
            'code_verifier': code_verifier,
            'client_id': settings.VK_CLIENT_ID,
            'device_id': device_id,
            'redirect_uri': settings.VK_REDIRECT_URI,
            'state': state,
        }, timeout=10)
        data = resp.json()
    except Exception:
        logger.exception('VK ID token exchange failed')
        return redirect('/login/')

    access_token = data.get('access_token', '')
    vk_user_id = data.get('user_id')

    if not access_token or not vk_user_id:
        logger.warning('VK ID: no access_token/user_id: %s', data)
        return redirect('/login/')

    # Fetch user profile via VK ID user_info endpoint
    name = ''
    email = ''
    phone = ''
    try:
        info_resp = requests.post('https://id.vk.com/oauth2/user_info', data={
            'client_id': settings.VK_CLIENT_ID,
            'access_token': access_token,
        }, timeout=10)
        info = info_resp.json().get('user', {})
        first = info.get('first_name', '')
        last = info.get('last_name', '')
        name = f'{first} {last}'.strip()
        email = info.get('email', '') or ''
        phone = info.get('phone', '') or ''
    except Exception:
        logger.exception('VK ID user_info failed')

    profile = {
        'name': name,
        'email': email,
        'phone': phone,
        'access_token': access_token,
    }
    return _find_or_start_social(request, SocialAccount.PROVIDER_VK, str(vk_user_id), profile)
