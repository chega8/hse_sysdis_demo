import os
import time

import provider_repository as repository


class ProviderFailure(Exception):
    pass


class NotificationConflict(Exception):
    pass


def accept(notification):
    if os.getenv("PROVIDER_SLOW") == "1":
        time.sleep(5)
    if os.getenv("PROVIDER_FAIL") == "1":
        raise ProviderFailure
    receipt, inserted = repository.insert_or_read(notification)
    if receipt.order_id != notification.order_id or receipt.decision != notification.decision:
        raise NotificationConflict
    if inserted and os.getenv("PROVIDER_LOSE_FIRST_REPLY") == "1":
        # Acceptance is durable even when the sender times out.
        time.sleep(9)
    return receipt, inserted
