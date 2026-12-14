import asyncio
import random
import time
from collections import OrderedDict

from redis.exceptions import RedisError, TimeoutError as RedisTimeoutError

from .metrics import cache_reads, redis_calls

from .models import Features


class CacheUnavailable(Exception):
    pass


class RedisFeatures:
    def __init__(self, client):
        self.client = client
        self.breaker_until = 0.0

    @property
    def breaker_open(self):
        return time.monotonic() < self.breaker_until

    async def _call(self, command, user_id, *args, **kwargs):
        try:
            async with asyncio.timeout(0.030):
                result = await command("history:v1:" + user_id, *args, **kwargs)
        except (TimeoutError, RedisError) as error:
            outcome = "timeout" if isinstance(error, (TimeoutError, RedisTimeoutError)) else "error"
            redis_calls.labels(command.__name__, outcome).inc()
            self.breaker_until = time.monotonic() + 1
            raise CacheUnavailable from error
        redis_calls.labels(command.__name__, "ok").inc()
        return result

    async def get(self, user_id):
        cached = await self._call(self.client.get, user_id)
        cache_reads.labels("redis", "hit" if cached is not None else "miss").inc()
        if cached is not None:
            return Features.model_validate_json(cached)

    async def set(self, user_id, features):
        await self._call(self.client.set, user_id, features.model_dump_json(), ex=random.randint(50, 60))

    async def delete(self, user_id):
        await self._call(self.client.delete, user_id)


class LocalFeatures:
    ttl = 300
    capacity = 4096

    def __init__(self):
        self.entries = OrderedDict()
        self.generation = 0

    def clear(self):
        self.generation += 1
        self.entries.clear()

    def get(self, user_id, now):
        entry = self.entries.get(user_id)
        if entry:
            if entry[0] > now:
                self.entries.move_to_end(user_id)
                cache_reads.labels("l1", "hit").inc()
                return entry
            del self.entries[user_id]
        cache_reads.labels("l1", "miss").inc()

    def set(self, user_id, features, started, generation):
        # A reset during an in-flight read must also discard its pending fill.
        if generation != self.generation:
            return 0
        expires = started + self.ttl
        self.entries[user_id] = expires, features
        self.entries.move_to_end(user_id)
        if len(self.entries) > self.capacity:
            self.entries.popitem(last=False)
        return expires
