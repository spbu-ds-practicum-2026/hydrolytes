import hashlib
import json
import re
from bisect import bisect_left
from datetime import datetime, timezone
from email.utils import make_msgid

DOMAIN = 'mail.example'
MAX_BODY = 1024 * 1024
MAX_RAW = 5 * 1024 * 1024  

class MailError(Exception):
    def __init__(self, code, message=None):
        self.code = code
        self.status, default, self.retry = {
            'VALIDATION': (400, 'Некорректный запрос', None),
            'UNAUTHORIZED': (401, 'Неизвестный пользователь', None),
            'NOT_FOUND': (404, 'Письмо не найдено', None),
            'MIGRATING': (503, 'Раздел обновляется, повторите через несколько секунд', 2000),
            'UNAVAILABLE': (503, 'Временно недоступно', 5000),
            'INTERNAL': (500, 'Внутренняя ошибка', None),
        }[code]
        self.message = message or default
        super().__init__(self.message)

    def payload(self):
        e = dict(code=self.code, message=self.message)
        if self.retry is not None:
            e['retry_after_ms'] = self.retry
        return {'error': e}


def utc(value=None):
    return (value or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')


def hash64(value):
    return int.from_bytes(hashlib.sha256(str(value).encode()).digest()[:8], 'big')


def shard_for(user_id, names):
    ring = sorted((hash64(f'{name}:{i}'), name) for name in names for i in range(64))
    if not ring:
        raise MailError('UNAVAILABLE')
    i = bisect_left(ring, (hash64(user_id), ''))
    return ring[i % len(ring)][1]


def in_range(value, start, end):
    return start <= value < end if start < end else value >= start or value < end


def address(value, local=False):
    if not isinstance(value, str) or len(value) > 254 or not re.fullmatch(r'[A-Za-z0-9.!#$%&\x27*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?', value):
        raise MailError('VALIDATION', 'Некорректный адрес')
    value = value.lower()
    if local and value.rsplit('@', 1)[1] != DOMAIN:
        raise MailError('VALIDATION', f'Допустим только домен {DOMAIN}')
    return value


def validate_text(subject, body):
    if not isinstance(subject, str) or any(x in subject for x in ('\r', '\n', '\x00')) or len(subject.encode('utf-8')) > 8192:
        raise MailError('VALIDATION', 'Некорректная тема')
    if not isinstance(body, str) or not body.strip() or '\x00' in body or len(body.encode('utf-8')) > MAX_BODY:
        raise MailError('VALIDATION', 'Тело должно быть непустым и не больше 1 МБ')


def inbound_id(message_id, sender, recipient, subject, body):
    if message_id is not None and message_id != '':
        if not isinstance(message_id, str) or len(message_id) > 998 or not re.fullmatch(r'<[^<>\s\x00]+>', message_id):
            raise MailError('VALIDATION', 'Некорректный Message-ID')
        return message_id
    data = json.dumps([sender, recipient, subject, body], ensure_ascii=False, separators=(',', ':'))
    return f'<fallback-{hashlib.sha256(data.encode()).hexdigest()}@{DOMAIN}>'


def new_id():
    return make_msgid(domain=DOMAIN)
