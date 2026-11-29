"""
Тесты полных сценариев регистрации и восстановления доступа
(``legacy/views/auth.py``) — страховочная сетка перед рефакторингом.

Покрывается: email-регистрация (единственный способ), вход через соцсеть без
регистрации, lockout логина, защита от open redirect,
set-password токен (выдача, повторное использование, валидация пароля).
"""
import hashlib
import time
from unittest import mock

from django.test import Client, TestCase, override_settings
from django.utils import timezone

from .constants import USER_STATUS_ACTIVE
from .models import LegacyUser, SocialAccount
from .views.helpers import _ANTISPAM_SECRET, _make_set_password_token


def _antispam_fields(age_seconds=10):
    """Валидные antispam-поля формы: токен возрастом age_seconds."""
    ts = str(int(time.time()) - age_seconds)
    th = hashlib.sha256(f'{ts}:{_ANTISPAM_SECRET}'.encode()).hexdigest()[:16]
    return {'_ts': ts, '_th': th, 'website': ''}


def _make_user(username='user1', email='u1@test.com', phone='', password_hash='',
               auth_key='key-abc'):
    now = timezone.now()
    return LegacyUser.objects.create(
        type=0, username=username, auth_key=auth_key, password_hash=password_hash,
        email=email, currency='RU', name='', address='', phone=phone, inn='',
        status=USER_STATUS_ACTIVE, created_at=now, updated_at=now, contacts='',
    )


class LoginLockoutTests(TestCase):
    def setUp(self):
        from django.contrib.auth.hashers import make_password
        self.user = _make_user(password_hash=make_password('correct-pw'))
        self.client = Client()

    def test_lockout_after_max_fails(self):
        for _ in range(10):
            resp = self.client.post('/login/', {
                'username': self.user.username, 'password': 'wrong',
            })
        self.assertContains(resp, 'Слишком много попыток')
        # Даже правильный пароль не пускает, пока действует блокировка
        resp = self.client.post('/login/', {
            'username': self.user.username, 'password': 'correct-pw',
        })
        self.assertContains(resp, 'Слишком много попыток')
        self.assertIsNone(self.client.session.get('legacy_user_id'))

    def test_success_resets_fail_counter(self):
        for _ in range(3):
            self.client.post('/login/', {
                'username': self.user.username, 'password': 'wrong',
            })
        resp = self.client.post('/login/', {
            'username': self.user.username, 'password': 'correct-pw',
        })
        self.assertEqual(resp.status_code, 302)
        self.assertIsNone(self.client.session.get('login_fail_count'))

    def test_open_redirect_is_blocked(self):
        resp = self.client.post('/login/', {
            'username': self.user.username, 'password': 'correct-pw',
            'next': 'https://evil.example.com/phish',
        })
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/adverts/')


class EmailRegistrationTests(TestCase):
    def setUp(self):
        self.client = Client()

    def _payload(self, **overrides):
        data = {
            'username': 'mailuser',
            'email': 'mail@test.com',
            'name': 'Тест',
            'phone': '',
            **_antispam_fields(),
        }
        data.update(overrides)
        return data

    def test_register_success(self):
        resp = self.client.post('/register/email/', self._payload())
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/adverts/')
        user = LegacyUser.objects.get(username='mailuser')
        self.assertEqual(self.client.session.get('legacy_user_id'), user.pk)
        # Пароль случайный — прямой вход без set-password невозможен
        self.assertTrue(user.password_hash)
        self.assertTrue(user.auth_key)

    def test_register_duplicate_email(self):
        _make_user(username='other', email='mail@test.com')
        resp = self.client.post('/register/email/', self._payload())
        self.assertContains(resp, 'email уже занят')
        self.assertFalse(LegacyUser.objects.filter(username='mailuser').exists())

    def test_register_missing_fields(self):
        resp = self.client.post('/register/email/', self._payload(username='', email=''))
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(LegacyUser.objects.count(), 0)

    def test_open_redirect_is_blocked(self):
        resp = self.client.post(
            '/register/email/', self._payload(next='https://evil.example.com/'),
        )
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/adverts/')


class SetPasswordTests(TestCase):
    def setUp(self):
        self.user = _make_user(auth_key='original-key-123')
        self.client = Client()

    def _token(self):
        return _make_set_password_token(self.user.pk, self.user.auth_key)

    def test_get_shows_form(self):
        resp = self.client.get(f'/set-password/{self._token()}/')
        self.assertEqual(resp.status_code, 200)
        self.assertNotContains(resp, 'недействительна')

    def test_set_password_success_and_rotates_auth_key(self):
        from django.contrib.auth.hashers import check_password
        token = self._token()
        resp = self.client.post(f'/set-password/{token}/', {
            'password1': 'brand-new-pw', 'password2': 'brand-new-pw',
        })
        self.assertEqual(resp.status_code, 302)
        self.user.refresh_from_db()
        self.assertTrue(check_password('brand-new-pw', self.user.password_hash))
        self.assertNotEqual(self.user.auth_key, 'original-key-123')
        self.assertEqual(self.client.session.get('legacy_user_id'), self.user.pk)

    def test_token_is_single_use(self):
        token = self._token()
        self.client.post(f'/set-password/{token}/', {
            'password1': 'first-pw-123', 'password2': 'first-pw-123',
        })
        # auth_key ротирован — старый токен больше не находит пользователя
        resp = Client().post(f'/set-password/{token}/', {
            'password1': 'second-pw-456', 'password2': 'second-pw-456',
        })
        self.assertContains(resp, 'недействительна')

    def test_garbage_token_rejected(self):
        resp = self.client.get('/set-password/not-a-valid-token/')
        self.assertContains(resp, 'недействительна')

    def test_short_password_rejected(self):
        resp = self.client.post(f'/set-password/{self._token()}/', {
            'password1': 'abc', 'password2': 'abc',
        })
        self.assertContains(resp, 'слишком короткий')
        self.user.refresh_from_db()
        self.assertEqual(self.user.auth_key, 'original-key-123')

    def test_password_mismatch_rejected(self):
        resp = self.client.post(f'/set-password/{self._token()}/', {
            'password1': 'password-one', 'password2': 'password-two',
        })
        self.assertContains(resp, 'не совпадают')


@override_settings(CACHES={
    'default': {'BACKEND': 'django.core.cache.backends.dummy.DummyCache'},
})
class SetPasswordOpenRedirectTests(TestCase):
    def test_external_next_ignored(self):
        user = _make_user(auth_key='redirect-key-1')
        token = _make_set_password_token(user.pk, user.auth_key)
        resp = Client().post(
            f'/set-password/{token}/?next=https://evil.example.com/',
            {'password1': 'safe-password', 'password2': 'safe-password'},
        )
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/adverts/')


class RegisterEntryTests(TestCase):
    def test_register_redirects_to_email_form(self):
        resp = Client().get('/register/?next=/me/')
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/register/email/?next=/me/')

    def test_other_registration_methods_removed(self):
        for url in ('/register/sms/', '/register/sms/confirm/', '/oauth/complete/'):
            self.assertEqual(Client().get(url).status_code, 404, url)

    def test_email_form_offers_no_other_methods(self):
        resp = Client().get('/register/email/')
        self.assertEqual(resp.status_code, 200)
        self.assertNotContains(resp, '/oauth/')
        self.assertNotContains(resp, '/register/sms/')

    def test_menu_links_to_email_form(self):
        self.assertContains(Client().get('/login/'), '/register/email/?next=')


class SocialLoginTests(TestCase):
    def setUp(self):
        self.client = Client()

    def _callback(self, email=''):
        session = self.client.session
        session['oauth_state'] = 'st'
        session['oauth_next'] = '/me/'
        session.save()
        token = mock.Mock()
        token.json.return_value = {'access_token': 'tok', 'user_id': 777}
        info = mock.Mock()
        info.json.return_value = {'user': {'first_name': 'A', 'last_name': 'B', 'email': email}}
        with mock.patch('legacy.views.oauth.requests.post', side_effect=[token, info]):
            return self.client.get(
                '/oauth/vk/callback/', {'code': 'c', 'state': 'st', 'device_id': 'd'},
            )

    def test_unknown_social_user_sent_to_email_registration(self):
        resp = self._callback(email='stranger@test.com')
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp.url, '/register/email/?social=1&next=/me/')
        self.assertEqual(LegacyUser.objects.count(), 0)
        self.assertEqual(SocialAccount.objects.count(), 0)
        self.assertIsNone(self.client.session.get('legacy_user_id'))

    def test_linked_account_logs_in(self):
        user = _make_user()
        SocialAccount.objects.create(
            user=user, provider=SocialAccount.PROVIDER_VK, provider_uid='777',
        )
        resp = self._callback()
        self.assertEqual(resp.url, '/me/')
        self.assertEqual(self.client.session.get('legacy_user_id'), user.pk)

    def test_existing_email_is_linked_and_logs_in(self):
        user = _make_user(email='known@test.com')
        resp = self._callback(email='known@test.com')
        self.assertEqual(resp.url, '/me/')
        self.assertEqual(self.client.session.get('legacy_user_id'), user.pk)
        self.assertTrue(SocialAccount.objects.filter(user=user, provider_uid='777').exists())
