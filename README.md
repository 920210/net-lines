# net-lines

线路池自动刷新（Clash / mihomo），GitHub Actions 版。

## 地址

- 全部 CLEAN 线路：https://raw.githubusercontent.com/920210/net-lines/main/feed/clash.yaml
- 单地区：把 `clash.yaml` 换成 `PT.yaml` / `TH.yaml` / `IL.yaml` / `TR.yaml` / `BR.yaml` / `SG.yaml`（当前有 CLEAN 线路的地区自动生成）

手机 Clash 扫 `feed/FEED_ALL_QR.png`（或 `FEED_<CC>_QR.png`）导入配置链接。

## 自动更新

- GitHub Actions `ur-collect`，每 30 分钟跑一轮；也可在 Actions 页手动 `Run workflow`（勾选 recheck 强制复检）。
- 账号种子存在仓库 Secret `UR_ACCOUNTS_JSON`（内容 = `accounts.seed.json` 整个 JSON），不落库。
- 每轮跑完自动提交 `feed/` 与 `state.json`。

## 产物

| 文件 | 说明 |
| --- | --- |
| `feed/clash.yaml` | 全量 CLEAN 配置 |
| `feed/<CC>.yaml` | 单国配置（仅当前有 CLEAN 线路的国家） |
| `feed/list.txt` | 原始代理 URL 列表 |
| `feed/orig_urls.txt` | 线路名/国家/出口 IP/URL/二维码对照 |
| `feed/ORIG_<CC>_<线路>_QR.png` | 原始代理 URL 标注二维码 |
| `feed/FEED_*_QR.png` | 配置地址二维码 |

## 规则

每条线路 3 次采样：非 proxy、非 hosting、国家匹配、IP 稳定 => CLEAN，否则删 client 重抽（最多 4 次）。