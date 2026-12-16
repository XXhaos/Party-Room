# Party Room · JBL 局域网共享无损点歌台

面向家庭聚会与局域网共享场景的 **Spotify 官方 FLAC 无损 + AirPlay 2 音响共享点歌台**，专为移动端扫码即用体验打造，支持部署在 OpenWrt / iStoreOS 软路由或任意 Linux Docker 主机上。

## 核心特性

- **官方无损秒切引擎**：集成官方 `Spotify Soloist v2.0` 无损播放守护进程 + `PulseAudio` 20ms 实时 PCM 节拍器 + `cliairplay` AirPlay 2 PTP 推流，支持 `FLAC 无损` 局域网秒切。
- **零幽灵设备（无头纯 Python 曲库直连）**：通过纯 Python Protobuf `ClientToken` + `Login5` 后台静默签发令牌，直连官方 `Pathfinder` 与 `spclient` 获取个性化推荐首页、四类搜索、专辑/歌单/艺人曲目展开及红心收藏，Spotify Connect 设备列表中仅保留真实音响设备。
- **公网智能单二维码进房（`docs/`）**：
  - 共享弹窗仅展示 **1 个二维码**（指向 GitHub Pages 托管的 5KB 纯静态引导页，Wi-Fi 参数仅保存在二维码本地 `#hash` 锚点中，绝不上传或落盘服务器）。
  - **已连家里 Wi-Fi**：扫码毫秒级探测内网 HTTPS 连通，0 点击无感直跳点歌界面。
  - **未连家里 Wi-Fi（4G/5G 流量）**：扫码秒开引导页，一键复制 Wi-Fi 密码去系统设置连接；后台每 `0.8s` 自动感应内网，连上切回即自动跳入点歌台。
- **多人共享队列**：支持置顶下一首、拖拽重排（含移动端 60fps 触控拖拽）、单曲移除与一键清空，所有在线手机通过 WebSocket 实时同步播放进度与队列。
- **容器级隔离网络与自动续期 HTTPS**：
  - 容器运行在独立 `macvlan` 局域网 IP 上，内置 `redsocks` 透明代理与直连自动回退，零侵入宿主机路由。
  - 内置 `tls_manager.py`（RFC 8555 ACME v2 + Cloudflare DNS-01），自动签发并每 12 小时热重载续期 Let's Encrypt HTTPS 证书。

## 目录结构

```text
.
├── Dockerfile              # 容器镜像构建定义 (Debian Trixie + Python 3.12)
├── docker-compose.yml      # Macvlan 独立局域网 IP 部署编排
├── ctl.sh                  # 容器启停、重建与 macvlan 网桥维护脚本
├── requirements.txt        # Python 依赖清单
├── server.py               # HTTP/HTTPS/WebSocket 主服务、队列编排与 AirPlay 桥接
├── soloist_engine.py       # 官方 Spotify Soloist 守护进程与实时 PCM 管道管理
├── spotify_catalog.py      # 无头纯 Python Login5 换票与 Pathfinder/spclient 曲库客户端
├── tls_manager.py          # Cloudflare DNS-01 自动签发与热续期 Let's Encrypt 证书管理器
├── static/
│   └── index.html          # Party Room 移动端优先响应式前端界面
└── docs/
    ├── CNAME               # GitHub Pages 自定义子域名绑定
    └── index.html          # 智能单二维码连 Wi-Fi + 自动进房静态引导页 (零后端、零密钥存储)
```

## 快速部署

1. 复制项目到软路由或 Docker 主机持久化目录（如 `/mnt/sda4/jbl-spotify-web`），按局域网网段在 `docker-compose.yml` 与 `ctl.sh` 中调整 `macvlan` 子网与容器 IP。
2. 如需开启内网域名自动 HTTPS（供公网智能单二维码跨域探测），在 `data/tls_config.json`（已被 `.gitignore` 忽略，切勿提交仓库）写入：
   ```json
   {
     "enabled": true,
     "domain": "music.example.com",
     "cf_dns_api_token": "YOUR_CLOUDFLARE_DNS_EDIT_TOKEN",
     "cf_zone_id": "YOUR_CLOUDFLARE_ZONE_ID",
     "bootstrap_url": "https://party.example.com"
   }
   ```
3. 启动服务：
   ```bash
   ./ctl.sh up
   ```
4. 打开浏览器访问局域网容器地址或内网域名，在顶部完成 Spotify 授权与网络/音响配置，并在「共享 → ⚙」中保存一次家里 Wi-Fi 名称与密码，即可生成唯一智能进房二维码。
