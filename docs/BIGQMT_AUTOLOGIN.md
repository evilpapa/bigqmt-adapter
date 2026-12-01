# 保存密码和自动登录设置

## 1. 保存密码和自动登录

找到了，两处配置都在同一个文件里：D:\gjzq_qmt_ceshi_new\userdata\users\<资金账号>\Config.xml（每个登录过的账号一份）。

1) 自动登录
第 1145 行：

```xml
  <autoLoginSetting auto_login="1" key_password=""/>
```

- auto_login="1" 开 / "0" 关
- key_password 是自动登录的附加校验密码，当前两个账号都为空（即启动直接登录、不再输密码）

2) 保存密码（记住密码）
<Accounts> 段里的账号节点自带 password 属性：

 ```xml
   <Account type="49" broker_type="2" password="<已保存,9字符>" ... user_id="99021736"/>
 ```

- 勾选"保存密码"后 QMT 把密码写入该 password 属性（经过编码，不是明文可直接复用）；不保存时该属性为空
- 该文件的 password 是唯一持久化位置，登录框只是读写它

相关文件（同一账号目录下）

| 文件 | 作用 |
| -- | -- |
| userdata\users\<账号>\Config.xml                        | 生效配置，上面两个配置项都在这里（第 1145 行 + <Accounts> 段） |
| userdata\users\<账号>\Config_backup.xml                 | QMT 自备份，同样含 autoLoginSetting，异常时会被回读          |
| userdata\users\<账号>\accountInfo.ini                   | 二进制加密的账号登录信息（不可文本编辑）                     |
| userdata\users\<账号>\Config.xml.before-qmt-autologin.bak | 之前一次把 auto_login 从 0 改成 1 时留下的备份，可作对照     |

实测现状（两个账号 9******6 / 8******1）
- Config.xml：auto_login="1"，password 已设置（保存密码已开）
- Config_backup.xml：8******1 是 auto_login="0"，与生效文件不一致

 注意
 - 改 Config.xml 必须在 QMT 完全退出后做，运行中会被内存状态覆盖；改完若 Config_backup.xml 版本更"新"也可能被回滚。
 - 我用控制台读取时中文账号名显示乱码是代码页问题，文件本身是 UTF-8，没用编辑器重写，未改动任何文件。

## 2. 策略自动运行

打开“策略交易”，选择对应的策略，弹窗之后，选择对应的选项，并选中“终端启动后自动运行”。