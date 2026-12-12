# fnm-lite — 飞牛影视轻量在线源插件

给飞牛影视（trim.media）加一层**在线片源浏览 + 搜索 + 播放**能力。左侧栏按分类聚合订阅源，可直接逛海报墙；也可以在官方搜索框输入片名找在线资源，用飞牛自带播放器直接播。

只做浏览、搜索、播放这三件事。

## 特性

- **零第三方依赖**：纯 Python 标准库实现，不打包 aiohttp/venv，不怕系统 Python 升级
- **极轻**：FPK 只有 117KB（fnmedia-ext 约 28MB）
- **可逆接管**：官方 socket 改名保管，自己在原路径监听；卸载自动还原，不改官方二进制/配置/数据库
- **订阅直读**：直接解析苹果 CMS `api_site` 格式订阅（JSON / Base58 都认），配置一次即可加载全部源站
- **侧栏分类库**：自动探测订阅源的 CMS 分类，按「在线电影 / 在线剧集 / 在线综艺 / 在线动漫 / 在线短剧 / 在线其他」注入飞牛左侧栏；点进去是可翻页的海报墙，卡片副标题标注「来源站 · 分类」
- **全端通用**：接管的是影视后端 socket，Web / 手机 / TV 端都走同一套逻辑

## 下载

前往本仓库 [Releases](https://github.com/xandy0209/fnm-lite/releases) 页面，下载最新版本的 `fnm-lite-<版本>.fpk` 安装包（附 SHA256 校验文件）。

## 安装

1. 飞牛管理后台 → 应用中心 → 手动安装 → 选择下载的 `.fpk` 文件
   - 从旧版本升级安装即可，订阅配置会保留
2. 安装向导勾选免责声明同意
3. 安装依赖官方「影视（trim.media）」处于运行状态
4. 安装会重启一次接管服务，影视中断几秒属正常

> 部分环境下命令行 `install-fpk` 可能报 10900 错误，**建议用应用中心界面手动安装**。

## 配置源

安装后打开配置页：

```
https://<NAS地址>:5443/v/fnm/config
```

填入你的订阅地址并保存：

```
https://<你的订阅服务地址>/?format=0&source=<源组名>
```

`format=0` 输出明文 `api_site` JSON，插件直接解析。保存后自动刷新源，显示「已刷新，载入 N 个源」即成功。随后后台会自动探测各源分类（约 10–30 秒），配置页「侧栏分类库」一行会显示每个库聚合了多少个源站分类。

也可以用 `?format=2&source=xxx` 的 Base58 订阅——插件会自动解码。

## 验证

1. **接管生效**：
   ```bash
   curl -s --unix-socket /var/run/trim_media.sock http://x/v/fnm/health
   # 应返回 {"mitm":1,"app":"fnm-lite"}
   ```
2. **侧栏分类库**：影视左侧栏出现「在线电影 / 在线剧集 / 在线综艺 / 在线动漫 / 在线短剧 / 在线其他」，点进去是海报墙，可继续翻页；卡片副标题为「来源站 · 分类」
3. **搜索**：搜「斗罗大陆」等片名，结果里应出现带【线上源】标记（来源名在副标题）的条目
4. **播放**：点开条目 → 选集 → 应能起播（分类库、搜索结果走同一条播放链路）

## 卸载

应用中心 → 卸载 `fnm-lite`。卸载脚本会：
- 停服务、删 systemd 单元
- 把官方 socket 从 `trim_media.real.sock` 还原到 `trim_media.sock`
- 删除运行文件；保留你的订阅配置（`conf/config.json`）和条目缓存（`data/registry.json`）

如需彻底清理，手动删除 `/usr/local/fnm_lite/conf` 和 `/usr/local/fnm_lite/data`。

## 已知限制（诚实说明）

- **官方升级会失配**：fnOS / trim.media 升级后若接口结构变化，可能导致搜索或播放失效。停用插件立即恢复官方影视。
- **TV 端播放**：Web 端链路完整；TV 端 `/media/range` 的 302 重定向取流尚未适配（参考 aimimang 的"通行证"机制）。若 TV 端点开失败，Web 端不受影响，后续可补。
- **不内置任何片源**：插件只是取你订阅里接口的搜索结果，源的有效性取决于源站。
- **仅内网使用**：配置页无鉴权，不要暴露到公网。

## 项目结构

```
fnos-media-lite/
├── src/fnm-lite/           # FPK 源码
│   ├── manifest            # 应用清单（含 checksum）
│   ├── cmd/main            # 启停入口
│   ├── cmd/_common         # 载荷目录解析
│   ├── config/privilege    # 声明 root 运行
│   ├── wizard/install      # 安装向导（免责声明）
│   └── app/mitm/
│       ├── mitm.py         # 核心：socket 接管 + 搜索注入 + 播放代理（83KB，零依赖）
│       ├── ensure_takeover.sh   # socket 换名
│       ├── setup_units.sh       # 写 systemd 单元
│       ├── teardown_units.sh    # 删单元 + 还原 socket
│       ├── pkg_install.sh       # 安装回调
│       ├── pkg_uninstall.sh     # 卸载回调
│       └── ui/index.html        # 配置页
└── tools/build_fpk.py      # 打包脚本
```

## 重新打包

```bash
cd fnos-media-lite
python3 tools/build_fpk.py 1.0.0
# 产出 dist/fnm-lite-1.0.0.fpk + .sha256（构建产物不入仓库，发布走 Releases）
```

## 接口契约来源

全部来自 aimimang（GPL-3.0）与 fnmedia-ext（MIT）公开源码的实测结构，未猜测字段：
- 搜索 `GET /v/api/v1/search/list?q=` → `{"code":0,"data":[...]}`
- 详情 `/v/api/v1/item/<guid>`、季集 `season/list`、`episode/list`
- 播放 `play/info`、`play/play`、`stream/list/<guid>` → `play_link` 指向 `/v/media/online/<guid>.m3u8?ep=N`
- CMS 源 `api?ac=videolist&wd=` 搜索、`?ac=detail&ids=` 详情、`?ac=videolist&t=<type_id>&pg=<page>` 按分类分页
- 侧栏 `/v/api/v1/mediadb/list`（追加伪库）、`/v/api/v1/mediadb/sum`（计数）、`/v/api/v1/mdb/<库guid>`（库详情）、`POST /v/api/v1/item/list`（按 page/page_size 返回库内容，body 里库 guid 字段兼容 parent_guid / library_guid / guid 等七种写法）
