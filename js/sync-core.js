// 时钟同步与漂移校正的纯计算部分（不碰 DOM，方便单独测试）

/**
 * 一次 NTP 式往返测量的结果。
 * t0 = 我发出的本地时刻；t1 = 对方收到的时刻；t2 = 对方发出的时刻；t3 = 我收到的本地时刻
 * 返回 rtt（往返延迟，毫秒）与 offset（对方时钟 − 我的时钟，毫秒）
 */
export function sampleOffset(t0, t1, t2, t3) {
  const rtt = (t3 - t0) - (t2 - t1);
  const offset = ((t1 - t0) + (t2 - t3)) / 2;
  return { rtt, offset };
}

/** 取最近若干个样本里 RTT 最小的那个（排队最少，估计最准） */
export function pickOffset(samples, keep = 8) {
  if (!samples || samples.length === 0) return 0;
  const recent = samples.slice(-keep);
  let best = recent[0];
  for (const s of recent) {
    if (s.rtt < best.rtt) best = s;
  }
  return best.offset;
}

/** 基于权威状态推算“此刻应该播到第几秒” */
export function targetPos(state, nowAuth) {
  if (!state) return 0;
  const pos = Number(state.pos) || 0;
  if (!state.playing) return pos;
  const rate = Number(state.rate) || 1;
  return pos + ((nowAuth - state.t0) / 1000) * rate;
}

export const SYNC = {
  IGNORE_MS: 80,   // 小于这个值不管
  SEEK_MS: 500,    // 大于这个值直接跳
  RATE_MIN: 0.94,
  RATE_MAX: 1.06,
  GAIN: 0.4,
};

/**
 * 决定谁是“发起方（时间基准）”，全自动，不需要用户做任何选择：
 *   - 一台是电脑、一台是手机 → 电脑当发起方（电脑不会中途休眠，音频管线也更稳）
 *   - 两台同类设备 → 按 id 字典序，小者当发起方（结果确定，不会两边都抢）
 */
export function decideHost(myMobile, theirMobile, myId, theirId) {
  if (Boolean(myMobile) !== Boolean(theirMobile)) return !myMobile;
  return String(myId) < String(theirId);
}

/**
 * 根据误差决定怎么修。
 * diffMs > 0 表示我播快了（本地位置大于目标），需要减速。
 */
export function driftAction(diffMs) {
  const a = Math.abs(diffMs);
  if (!Number.isFinite(a) || a < SYNC.IGNORE_MS) return { mode: 'none', rate: 1 };
  if (a > SYNC.SEEK_MS) return { mode: 'seek', rate: 1 };
  let rate = 1 - SYNC.GAIN * (diffMs / 1000);
  rate = Math.max(SYNC.RATE_MIN, Math.min(SYNC.RATE_MAX, rate));
  return { mode: 'rate', rate };
}
