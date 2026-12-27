import os
import unittest
from unittest.mock import patch

# mirror_platform reads DATABASE_URL during import; these tests exercise only
# its pure payment validator and never open a database connection.
os.environ.setdefault("DATABASE_URL", "postgresql://test:test@localhost/test")
os.environ.setdefault("MIRROR_PRICE_STARS", "50")

import mirror_platform


class MirrorPaymentValidationTests(unittest.TestCase):
    def test_accepts_matching_stars_invoice(self):
        self.assertTrue(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50", 12345, "XTR", 50
            )
        )

    def test_rejects_invoice_for_another_user(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50", 99999, "XTR", 50
            )
        )

    def test_rejects_wrong_currency(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50", 12345, "USD", 50
            )
        )

    def test_rejects_wrong_amount(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50", 12345, "XTR", 1
            )
        )

    def test_rejects_malformed_payload_and_amount(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345", 12345, "XTR", 50
            )
        )
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50", 12345, "XTR", "not-a-number"
            )
        )


    def test_rejects_extra_payload_fields(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:50:extra", 12345, "XTR", 50
            )
        )

    def test_rejects_non_positive_invoice_price(self):
        self.assertFalse(
            mirror_platform.validate_mirror_payment(
                "mirror_create:12345:0", 12345, "XTR", 0
            )
        )

    def test_encryption_key_must_be_a_valid_fernet_key(self):
        with patch.object(mirror_platform, "ENCRYPTION_KEY", "not-a-valid-fernet-key"):
            self.assertFalse(mirror_platform.encryption_ready())

    def test_valid_fernet_key_enables_mirror_creation(self):
        from cryptography.fernet import Fernet
        with patch.object(mirror_platform, "ENCRYPTION_KEY", Fernet.generate_key().decode()):
            self.assertTrue(mirror_platform.encryption_ready())

    def test_accepts_valid_monthly_subscription_invoice(self):
        self.assertTrue(
            mirror_platform.validate_subscription_payment(
                "mirror_subscribe:12345:100", 12345, "XTR", 100
            )
        )

    def test_rejects_subscription_for_another_user(self):
        self.assertFalse(
            mirror_platform.validate_subscription_payment(
                "mirror_subscribe:12345:100", 99999, "XTR", 100
            )
        )

    def test_rejects_subscription_wrong_currency_or_amount(self):
        self.assertFalse(
            mirror_platform.validate_subscription_payment(
                "mirror_subscribe:12345:100", 12345, "USD", 100
            )
        )
        self.assertFalse(
            mirror_platform.validate_subscription_payment(
                "mirror_subscribe:12345:100", 12345, "XTR", 99
            )
        )

    def test_rejects_malformed_or_out_of_range_subscription_invoice(self):
        for payload in (
            "mirror_subscribe:12345",
            "mirror_subscribe:12345:0",
            "mirror_subscribe:12345:10001",
            "mirror_subscribe:12345:100:extra",
        ):
            self.assertFalse(
                mirror_platform.validate_subscription_payment(payload, 12345, "XTR", 100)
            )

    def test_subscription_period_is_thirty_days(self):
        self.assertEqual(mirror_platform.SUBSCRIPTION_PERIOD_SECONDS, 2592000)


if __name__ == "__main__":
    unittest.main()
