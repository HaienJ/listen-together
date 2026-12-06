# 部署与跨网络联调

目标：两台设备**在不同网络**下（一个家里 Wi-Fi，一个手机 4G）也能连上、一起听。

---

## 第一步：放到公网（iPhone 必须有 HTTPS）

GitHub Pages 免费、自带证书，全程网页点选，不用命令行。

1. 打开 https://github.com/new ；
2. **Repository name** 填 `listen-together`，选 **Public**，点 **Create repository**；
3. 页面上点 **uploading an existing file**；
4. 用资源管理器打开本文件夹（`listen-together`），**全选里面的内容**（`index.html`、`css`、`js`、`vendor`、`icons`、`manifest.webmanifest`、`.nojekyll`），
   直接拖进浏览器网页上的上传框；
5. 等文件列表出来，点底部的 **Commit changes**；
6. 进仓库的 **Settings → Pages**：
   - **Source** 选 `Deploy from a branch`
   - **Branch** 选 `main`，目录选 `/(root)`，点 **Save**
7. 等 1~2 分钟，刷新这个页面，顶部会出现：
   `https://你的用户名.github.io/listen-together/`

把这个网址发给自己，两台设备都打开它。

> 常见问题
> - 打开是 404：等两分钟再看；确认 `index.html` 在仓库根目录，不是套在 `listen-together/listen-together/` 里。
> - 页面能开但一直"正在连接信令"：见下面第三节。

---

## 第二步：两台设备、两个网络

1. 手机 A 连家里 Wi-Fi，手机 B 用 4G（或反过来），**故意用不同网络**；
2. 两边打开同一个网址；
3. 填同一个房间码（如 `2026`）和口令（如 `1234`）；
4. 各点「连接」；
5. 连上后，A 导入一首歌 → 点播放；B 会自动收到文件并跟上。

iPhone 上要先「分享 → 添加到主屏幕」，从桌面图标打开，否则后台容易被系统清掉。

---

## 第三步：连不上时怎么判断

点右下角 `i` 打开诊断面板，重点看三行：

| 行 | 正常值 | 说明 |
|---|---|---|
| 状态 | 已连接 | 停在"正在建立直连…"说明还没打通 |
| ICE | connected / completed | checking 卡住 = 打洞中；failed = 打不通 |
| 通路 | 直连（P2P） | 显示"中继（TURN）"说明走了转发，慢但能用 |

### 按顺序试这四招

1. **换一端网络**：让一台上 4G、另一台上 Wi-Fi（不要两边都 4G，也尽量别两边都在同一个运营商）；
2. **关掉省电模式**，两台都关；
3. **等 20 秒重试**一次（点「断开」再点「连接」）；
4. **换个房间码**重新配对一次。

如果两台设备都显示 `ICE: checking` 一直不动、最后超时，那就是打洞失败，需要 TURN 中转（下一节）。

> 参考概率：家用宽带 + 手机 4G 这种组合，国内大约 85% 能直连成功。
> 两边都是手机 4G 时失败率明显高——这属于运营商 CGNAT 的限制，不是代码问题。

---

## 第四步：加一个免费的 TURN（打不通时才需要）

直连失败时，需要一个"中转站"帮忙转发。免费额度够两个人用很久。

1. 打开 https://www.metered.ca/tools/openrelay/ （或注册 https://dashboard.metered.ca 拿免费额度）；
2. 在控制台里找到形如 `turn:xxx.metered.live:80` 的地址，以及 `username` / `credential`；
3. 打开 `js/config.js`，把最后一行取消注释并替换成你自己的：

```js
export const ICE_SERVERS = [
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun.miwifi.com:3478' },

  // 加这一条
  { urls: 'turn:xxx.metered.live:80', username: '你的用户名', credential: '你的密码' },
];
```

4. 重新上传 `js/config.js` 到 GitHub（网页上点该文件 → 铅笔图标 → 粘贴 → Commit），等一分钟生效。

之后诊断面板的「通路」如果显示**中继（TURN）**，说明连接是靠它救回来的。

### 另一个更稳但花钱的选择

一台 ¥24/月 的轻量云服务器跑 coturn，自己掌控，不依赖别人家的免费额度。
需要的话告诉我，我把配置和部署脚本写好。

---

## 已知会影响跨网络体验的点

- **两边都用手机 4G**：运营商 CGNAT 下直连成功率低，没有 TURN 基本连不上；
- **公司/学校网络**：常封 UDP，只能靠 TURN 的 443/TLS；
- **iPhone 锁屏**：网页会被系统挂起，连接断开，回来要自动重连（已实现，约 2~5 秒）；
- **GitHub Pages 在国内偶尔慢**：加载慢但能用，不影响连接本身。
