"""Reconciliation: prove the money adds up.

Every check is a single set-based SQL query, so it runs in seconds even with
millions of rows. Exits non-zero on any discrepancy so it can run as a cron
job or CI step and page someone.
"""

import sys

from django.conf import settings
from django.core.management.base import BaseCommand
from django.db import connection

CHECKS = {
    # 1. Each wallet's balance equals the sum of its ledger.
    "wallet_balance_matches_ledger": """
        SELECT count(*) FROM wallets_wallet w
        LEFT JOIN (SELECT wallet_id, sum(amount) AS total
                   FROM wallets_transaction GROUP BY wallet_id) t ON t.wallet_id = w.id
        WHERE w.balance <> coalesce(t.total, 0)
    """,
    # 2. Each wallet's latest ledger row has the current balance as balance_after.
    "wallet_balance_matches_last_entry": """
        SELECT count(*) FROM wallets_wallet w
        JOIN LATERAL (SELECT balance_after FROM wallets_transaction
                      WHERE wallet_id = w.id ORDER BY id DESC LIMIT 1) last ON true
        WHERE w.balance <> last.balance_after
    """,
    # 3. Coins debited for gifts equal the coins recorded on gift events.
    "gift_debits_match_gift_events": """
        SELECT abs(
            (SELECT coalesce(-sum(amount), 0) FROM wallets_transaction WHERE kind = 'GIFT_SENT')
          - (SELECT coalesce(sum(coins), 0) FROM gifting_giftevent))
    """,
}


class Command(BaseCommand):
    help = "Check that balances, ledger, gift events and creator earnings agree."

    def handle(self, *args, **options):
        failures = 0
        with connection.cursor() as cur:
            for name, sql in CHECKS.items():
                cur.execute(sql)
                bad = cur.fetchone()[0]
                failures += bool(bad)
                self.stdout.write(f"{'FAIL' if bad else 'ok  '}  {name}  ({bad})")

            cur.execute("SELECT coalesce(sum(units), 0) FROM gifting_creatorearnings")
            earned = cur.fetchone()[0]
            bps = settings.CREATOR_SHARE_BPS

            if settings.CREATOR_CREDIT_MODE == "sync":
                cur.execute("SELECT coalesce(sum(coins), 0) FROM gifting_giftevent")
                expected = cur.fetchone()[0] * bps
                lag = 0
            else:
                # Only events the consumer has applied should be in earnings;
                # the rest are in flight (outbox or Kafka) and reported as lag.
                cur.execute(
                    """
                    SELECT coalesce(sum(g.coins) FILTER (WHERE p.event_id IS NOT NULL), 0),
                           count(*) FILTER (WHERE p.event_id IS NULL)
                    FROM gifting_giftevent g
                    LEFT JOIN gifting_processedevent p ON p.event_id = g.id
                    """
                )
                processed_coins, lag = cur.fetchone()
                expected = processed_coins * bps

            ok = earned == expected
            failures += not ok
            self.stdout.write(
                f"{'ok  ' if ok else 'FAIL'}  creator_earnings_match_gifts  "
                f"(earned={earned} expected={expected})"
            )
            self.stdout.write(f"info  events_in_flight  ({lag})")

        if failures:
            self.stderr.write(f"{failures} check(s) failed")
            sys.exit(1)
        self.stdout.write("all checks passed")
