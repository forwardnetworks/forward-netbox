# The Forward client decrypts its stored password exactly as the crypto module does, and
# turns a failure into ForwardClientError with crypto's message and its ValueError as cause.
# This file does not import the credential port, so it runs the same before and after it.
from django.test import SimpleTestCase

from forward_netbox.exceptions import ForwardClientError
from forward_netbox.utilities import crypto
from forward_netbox.utilities.forward_client_config import decrypt_client_password


class DecryptClientPasswordTest(SimpleTestCase):
    def test_decrypt_client_password_behaves_as_before(self):
        self.assertEqual(
            decrypt_client_password(crypto.encrypt_secret("pw")),
            "pw",
        )
        with self.assertRaises(ValueError) as direct:
            crypto.decrypt_secret("plain")
        with self.assertRaises(ForwardClientError) as caught:
            decrypt_client_password("plain")
        self.assertEqual(str(caught.exception), str(direct.exception))
        self.assertIsInstance(caught.exception.__cause__, ValueError)
        self.assertEqual(str(caught.exception.__cause__), str(direct.exception))
        self.assertEqual(decrypt_client_password(""), "")
        self.assertIsNone(decrypt_client_password(None))
        damaged = crypto.SECRET_PREFIX + "not-a-fernet-token"
        with self.assertRaises(ValueError) as direct:
            crypto.decrypt_secret(damaged)
        with self.assertRaises(ForwardClientError) as caught:
            decrypt_client_password(damaged)
        self.assertEqual(str(caught.exception), str(direct.exception))
        self.assertIsInstance(caught.exception.__cause__, ValueError)
        self.assertEqual(str(caught.exception.__cause__), str(direct.exception))
