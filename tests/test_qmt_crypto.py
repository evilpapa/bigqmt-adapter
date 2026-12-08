# coding: utf-8
"""Unit tests for scripts/qmt_crypto.py."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT_PATH = os.path.join(ROOT, "scripts", "qmt_crypto.py")

_spec = importlib.util.spec_from_file_location("qmt_crypto", SCRIPT_PATH)
qmt_crypto = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(qmt_crypto)


class QmtCryptoTest(unittest.TestCase):
    def test_text_round_trip_gbk_and_utf8(self):
        sample = "#coding:gbk\n# 量化策略测试\nprint('ok')\r\n"
        enc_gbk = qmt_crypto.encrypt_text(sample, encoding="gbk")
        self.assertEqual(qmt_crypto.decrypt_text(enc_gbk, encoding="gbk"), sample)

        enc_utf8 = qmt_crypto.encrypt_text(sample, encoding="utf-8")
        self.assertEqual(qmt_crypto.decrypt_text(enc_utf8, encoding="utf-8"), sample)

    def test_binary_round_trip_with_custom_password(self):
        payload = bytes(range(256)) + b"\r\n\x00\xff"
        pw = b"custom-pw-123"
        enc = qmt_crypto.encrypt(payload, password=pw)
        self.assertNotEqual(enc, payload)
        self.assertEqual(qmt_crypto.decrypt(enc, password=pw), payload)
        self.assertNotEqual(qmt_crypto.decrypt(enc, password=b"wrong-pw"), payload)

    def test_transform_file_preserves_exact_bytes_and_refuses_overwrite_by_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "strategy.py"
            enc = Path(tmp) / "strategy.encrypted.py"
            dec = Path(tmp) / "strategy.decrypted.py"
            original = "#coding:gbk\r\n# 测试\r\nx = 1\r\n".encode("gbk")
            src.write_bytes(original)

            qmt_crypto.transform_file(src, enc, operation="encrypt")
            qmt_crypto.transform_file(enc, dec, operation="decrypt")
            self.assertEqual(dec.read_bytes(), original)

            with self.assertRaises(FileExistsError):
                qmt_crypto.transform_file(src, enc, operation="encrypt", overwrite=False)

            qmt_crypto.transform_file(src, enc, operation="encrypt", overwrite=True)

            with self.assertRaises(ValueError):
                qmt_crypto.transform_file(src, src, operation="encrypt", overwrite=True)


if __name__ == "__main__":
    unittest.main()
