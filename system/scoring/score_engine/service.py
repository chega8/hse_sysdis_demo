import time

from lifecycle.model import Routing

from .cache import CacheUnavailable, LocalFeatures, RedisFeatures
from .metrics import breaker_skips, feature_seconds
from .models import Features, ProfilePrediction
from .repository import ProfileRepository


def defaults():
    return Features(paid_orders=0, unpaid_orders=0)


class ScoringService:
    def __init__(self, profiles: ProfileRepository, shared: RedisFeatures, local: LocalFeatures, replica: str):
        self.routing = Routing()
        self.profiles = profiles
        self.shared = shared
        self.local = local
        self.replica = replica

    async def update_profile(self, user_id, features):
        async with self.profiles.locked_profile(user_id) as profile:
            await profile.save(features)
        try:
            await self.shared.delete(user_id)
            return True
        except CacheUnavailable:
            return False

    async def _load_features(self, user_id):
        if self.shared.breaker_open:
            breaker_skips.inc()
            return defaults(), "defaults", "breaker_open"
        try:
            cached = await self.shared.get(user_id)
            if cached is not None:
                return cached, "redis", "hit"
            async with self.profiles.locked_profile(user_id) as profile:
                # Another replica may have filled Redis while we waited for the lock.
                cached = await self.shared.get(user_id)
                if cached is not None:
                    return cached, "redis", "hit"
                features = await profile.get()
                if features is None:
                    history = {"demo-paid": (9, 1), "demo-unpaid": (1, 19)}.get(user_id)
                    features = defaults()
                    if history:
                        features = Features(paid_orders=history[0], unpaid_orders=history[1])
                        await profile.save(features)
                try:
                    await self.shared.set(user_id, features)
                except CacheUnavailable:
                    return features, "postgres", "fill_failed"
                return features, "postgres", "miss"
        except CacheUnavailable:
            return defaults(), "defaults", "redis_unavailable"

    async def profile_prediction(self, user_id, use_local=True):
        started = time.monotonic()
        entry = self.local.get(user_id, started) if use_local else None
        if entry:
            expires, features = entry
            source, status = "l1", "l1_hit"
        else:
            generation = self.local.generation
            features, source, status = await self._load_features(user_id)
            expires = 0
            if use_local and source != "defaults":
                expires = self.local.set(user_id, features, started, generation)
        feature_seconds.labels(source).observe(time.monotonic() - started)
        return ProfilePrediction(
            **self.routing.evaluate(features, user_id)[0].model_dump(), features=features, feature_source=source,
            fallback_used=source == "defaults", cache_status=status, replica=self.replica,
            l1_remaining_s=round(max(0, expires - time.monotonic()), 1),
        )
