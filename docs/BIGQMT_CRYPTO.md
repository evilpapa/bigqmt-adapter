# QMT 策略文件加解密算法命令行工具 `qmt_crypto.py`

支持以下功能：

- 加密任意文件，包括 Python、TXT、JSON 和二进制文件。
- 解密 QMT 格式的加密文件。
- 直接加密、解密字符串。
- 支持自定义加密参数，默认兼容之前验证成功的 QMT 格式。
- 支持 GBK、UTF-8 等文本编码。
- 默认不覆盖已有文件，避免误操作。

安装依赖（此版本使用 cryptography）：

    pip install cryptography

## 一、命令行使用方法

1. 加密文件
   python .\scripts\qmt_crypto.py encrypt -f TEST.py -o TEST.encrypted.py
2. 解密文件
   python .\scripts\qmt_crypto.py decrypt -f TEST.encrypted.py -o TEST.decrypted.py
3. 加密字符串
   python .\scripts\qmt_crypto.py encrypt -t "Hello QMT"

支持中文：
python .\scripts\qmt_crypto.py encrypt -t "量化交易测试"

4. 解密字符串
   python .\scripts\qmt_crypto.py decrypt -t "这里填写Base64密文"
5. 指定 UTF-8 编码
   默认文本编码为 GBK，也可以手动指定。
   python .\scripts\qmt_crypto.py encrypt -t "量化交易" --encoding utf-8
6. 指定自定义加密参数
   python .\scripts\qmt_crypto.py encrypt -f TEST.py --password "test1234"

解密时使用相同参数。

## 二、命令行参数说明

| 参数 |	说明 |
| -- | -- |
| encrypt | 加密模式 |
| decrypt | 解密模式 |
| -f / --file | 输入文件 |
| -t / --text | 输入字符串 |
| -o / --output| 输出文件路径 |
| --encoding	| 字符串编码，默认 GBK |
| --password	| 自定义策略加密参数 |
| --force | 允许覆盖已有输出文件 |
| -h / --help | 查看帮助 |

如果不指定输出文件路径，自动添加 .encrypted 或 .decrypted 后缀。

文件加解密直接处理二进制字节，不会改变原始文件的字符编码、换行符及内容。

## 三、直接调用

脚本已经封装好了独立函数，可以直接作为模块使用。

字符串加解密：

```python
from qmt_crypto import encrypt_text, decrypt_text

source = "#coding:gbk\n# 测试策略"

encrypted = encrypt_text(source)
print(encrypted)

decrypted = decrypt_text(encrypted)
print(decrypted)

assert decrypted == source
```

二进制数据加解密：

```python
from qmt_crypto import encrypt, decrypt
data = b"Hello QMT"
encrypted = encrypt(data)
decrypted = decrypt(encrypted)
assert decrypted == data
```

文件加解密：

```python

from qmt_crypto import transform_file
transform_file(    
    "TEST.py",    
    "TEST.encrypted.py",
   operation="encrypt")
transform_file(    
    "TEST.encrypted.py", 
    "TEST.decrypted.py",
    operation="decrypt")
```
