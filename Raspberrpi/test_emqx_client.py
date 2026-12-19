"""Offline checks. These tests never open a broker connection."""
import os
import ssl
import unittest
from unittest.mock import patch

import emqx_client as broker


class EmqxTests(unittest.TestCase):
    @patch.dict(os.environ, {}, clear=True)
    def test_requires_both_credentials(self):
        with self.assertRaises(ValueError):
            broker.new_client()
        os.environ["MQTT_USERNAME"] = "unit"
        with self.assertRaises(ValueError):
            broker.new_client()

    @patch.dict(os.environ, {}, clear=True)
    def test_gateway_continues_without_mqtt_login(self):
        from wio_to_meshtastic import setup_mqtt_client
        self.assertIsNone(setup_mqtt_client())

    @patch.dict(os.environ, {"MQTT_USERNAME": "unit", "MQTT_PASSWORD": "dummy"}, clear=True)
    @patch("emqx_client.mqtt.Client")
    def test_verified_tls_and_websockets(self, constructor):
        for transport in ("tcp", "websockets"):
            constructor.reset_mock()
            with patch.object(broker, "TRANSPORT", transport):
                client = broker.new_client("unit-client")
            self.assertEqual(constructor.call_args.kwargs["transport"], transport)
            client.username_pw_set.assert_called_once_with("unit", "dummy")
            context = client.tls_set_context.call_args.args[0]
            self.assertTrue(context.check_hostname)
            self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
            self.assertGreater(context.cert_store_stats()["x509_ca"], 0)
            if transport == "websockets":
                client.ws_set_options.assert_called_once_with(path="/mqtt")
            else:
                client.ws_set_options.assert_not_called()


if __name__ == "__main__":
    unittest.main()
