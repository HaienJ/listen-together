// 连接配置：改这里就能换 STUN / TURN，不用动其它代码。

export const ICE_SERVERS = [
  // STUN：只负责告诉双方“你的公网地址是什么”，免费。
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun.miwifi.com:3478' },

  // TURN：直连打不通时用来中转。默认留空，需要时把下面一行取消注释并填上。
  // 免费额度申请办法见 DEPLOY.md 最后一节。
  // { urls: 'turn:xxx.metered.live:80', username: '你的用户名', credential: '你的密码' },
];
