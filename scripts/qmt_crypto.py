"""QMT legacy strategy codec. Only for files you own or may access.
Install: python -m pip install cryptography
"""
import argparse
import base64
import hashlib
import sys
from pathlib import Path
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

DEFAULT_PASSWORD = b'RZRK.MODEL'
BASE_KEY = b'rzrk.key'


def derive_key_iv(password: bytes = DEFAULT_PASSWORD) -> tuple[bytes, bytes]:
    material = bytearray(BASE_KEY)
    for i, value in enumerate(password[:8]):
        material[i] = (material[i] + value) & 255
    d1 = hashlib.md5(material).digest()
    d2 = hashlib.md5(d1 + material).digest()
    d3 = hashlib.md5(d2 + material).digest()
    return d1 + d2, d3


def encrypt(data: bytes, password: bytes = DEFAULT_PASSWORD) -> bytes:
    key, iv = derive_key_iv(password)
    ctx = Cipher(algorithms.AES(key), modes.CFB(iv)).encryptor()
    return base64.urlsafe_b64encode(ctx.update(data) + ctx.finalize()) + b'\r\n'


def decrypt(data: bytes, password: bytes = DEFAULT_PASSWORD) -> bytes:
    encoded = b''.join(data.split())
    encoded += b'=' * (-len(encoded) % 4)
    ciphertext = base64.b64decode(encoded, altchars=b'-_', validate=True)
    key, iv = derive_key_iv(password)
    ctx = Cipher(algorithms.AES(key), modes.CFB(iv)).decryptor()
    return ctx.update(ciphertext) + ctx.finalize()


def encrypt_text(text: str, password: bytes = DEFAULT_PASSWORD, encoding: str = 'gbk') -> str:
    return encrypt(text.encode(encoding), password).decode('ascii')


def decrypt_text(text: str, password: bytes = DEFAULT_PASSWORD, encoding: str = 'gbk') -> str:
    return decrypt(text.encode('ascii'), password).decode(encoding)


def transform_file(source, destination, *, operation, password=DEFAULT_PASSWORD, overwrite=False):
    source, destination = Path(source), Path(destination)
    if source.resolve() == destination.resolve():
        raise ValueError('Input and output must be different files.')
    if destination.exists() and source.samefile(destination):
        raise ValueError('Input and output refer to the same file.')
    if operation not in ('encrypt', 'decrypt'):
        raise ValueError('Invalid operation')
    result = (encrypt if operation == 'encrypt' else decrypt)(source.read_bytes(), password)
    with destination.open('wb' if overwrite else 'xb') as f:
        f.write(result)
    return destination


def main():
    parser = argparse.ArgumentParser(description='QMT legacy AES-256-CFB file/text codec (not authenticated).')
    sub = parser.add_subparsers(dest='operation', required=True)
    for operation in ('encrypt', 'decrypt'):
        p = sub.add_parser(operation)
        group = p.add_mutually_exclusive_group(required=True)
        group.add_argument('-f', '--file', type=Path)
        group.add_argument('-t', '--text')
        p.add_argument('-o', '--output', type=Path)
        p.add_argument('--encoding', default='gbk', help='Text encoding only (default: gbk)')
        p.add_argument('--password', help='Optional strategy parameter, encoded as UTF-8; not an account password')
        p.add_argument('--force', action='store_true', help='Allow replacing an existing output (never the input)')
    args = parser.parse_args()
    password = DEFAULT_PASSWORD if args.password is None else args.password.encode('utf-8')
    try:
        if args.file is not None:
            suffix = '.encrypted' if args.operation == 'encrypt' else '.decrypted'
            output = args.output or args.file.with_name(args.file.name + suffix)
            transform_file(args.file, output, operation=args.operation, password=password, overwrite=args.force)
            print(f'Saved: {output}')
        else:
            if args.operation == 'encrypt':
                result = encrypt(args.text.encode(args.encoding), password)
            else:
                result = decrypt(args.text.encode('ascii'), password)
            if args.output is not None:
                with args.output.open('wb' if args.force else 'xb') as f:
                    f.write(result)
                print(f'Saved: {args.output}')
            else:
                print(result.decode('ascii' if args.operation == 'encrypt' else args.encoding).rstrip('\r\n') if args.operation == 'encrypt' else result.decode(args.encoding), end='\n' if args.operation == 'encrypt' else '')
    except (OSError, ValueError, LookupError) as exc:
        parser.exit(1, f'Error: {exc}\n')


if __name__ == '__main__':
    main()
