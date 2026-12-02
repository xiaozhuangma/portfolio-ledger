# 个人资产总览 · Portfolio Ledger v3

支持 **每日自动行情与净值同步、盘中实时估值、TWR 单位净值与大盘基准对比、收益日历、目标仓位再平衡、结构化交易复盘及可选访问密码保护**。

## 每日自动更新任务（3 种运行方式）

### 1. 服务端内置定时调度器（启动 `server.py` 即自动生效）
```bash
python3 server.py
```
- **唤醒自动补录**：服务启动时自动检查并拉取最新净值/行情；
- **交易日盘中**：`09:30–16:15 (UTC+8)` 每 15 分钟自动更新盘中估值与实时股价；
- **工作日收盘快照**：`09:05 / 15:05 / 21:30 / 22:45 (UTC+8)` 自动拉取官方净值、记录当日快照并生成每日 JSON 备份（保存于 `data/backups/`）。

### 2. Linux 系统 Cron 定时任务
已提供带 `flock` 防重入锁的脚本 `scripts/run_daily_cron.sh`（日志写入 `data/logs/daily_update.log`）：
```cron
5 1 * * 1-5 /home/antigravity/AAA/scripts/run_daily_cron.sh
5 7 * * 1-5 /home/antigravity/AAA/scripts/run_daily_cron.sh
30 13 * * 1-5 /home/antigravity/AAA/scripts/run_daily_cron.sh
45 14 * * 1-5 /home/antigravity/AAA/scripts/run_daily_cron.sh
```

### 3. 7×24 云端无人值守（GitHub Actions + GitHub Pages）
已内置 `.github/workflows/daily-update.yml`：推送至 GitHub 仓库并在 Settings → Pages 中选择 `GitHub Actions` 作为发布源，即可每天零成本 7×24 自动更新并发布固定 HTTPS 网址。
