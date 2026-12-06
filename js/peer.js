// 点对点连接：WebRTC 数据通道 + 后续的信令（重连/加轨道都走数据通道，不再需要第三方）

import { ICE_SERVERS } from './config.js';

export { ICE_SERVERS };

export class Peer extends EventTarget {
  constructor({ isHost = false } = {}) {
    super();
    this.isHost = isHost;
    this.pc = null;
    this.dc = null;
    this.iceQueue = [];
    this._closed = false;
  }

  _emit(type, detail) {
    this.dispatchEvent(new CustomEvent(type, { detail }));
  }

  async init() {
    const pc = new RTCPeerConnection({
      iceServers: ICE_SERVERS,
      bundlePolicy: 'max-bundle',
      rtcpMuxPolicy: 'require',
    });
    this.pc = pc;
    this.remoteStream = new MediaStream();

    pc.onicecandidate = (e) => {
      if (!e.candidate) return;
      // 初次建连时把候选写进 SDP（非 trickle），连上之后才走数据通道透传
      if (this.dc && this.dc.readyState === 'open') {
        this.sendJson({ t: 'ice', c: e.candidate.toJSON() });
      }
    };

    // 对方的音轨（语音通话）到这里
    pc.ontrack = (e) => {
      try {
        this.remoteStream.addTrack(e.track);
      } catch {}
      this._emit('track', this.remoteStream);
    };

    pc.onconnectionstatechange = () => {
      this._emit('state', pc.connectionState);
      if (pc.connectionState === 'failed') this._emit('failed');
    };
    pc.oniceconnectionstatechange = () => this._emit('ice', pc.iceConnectionState);

    if (this.isHost) {
      const dc = pc.createDataChannel('data', { ordered: true });
      this._bindDC(dc);
    } else {
      pc.ondatachannel = (e) => this._bindDC(e.channel);
    }
    return this;
  }

  _bindDC(dc) {
    this.dc = dc;
    dc.binaryType = 'arraybuffer';
    dc.onopen = () => this._emit('open');
    dc.onclose = () => this._emit('close');
    dc.onerror = (e) => this._emit('error', e);
    dc.onmessage = (e) => {
      if (typeof e.data === 'string') {
        let msg;
        try {
          msg = JSON.parse(e.data);
        } catch {
          return;
        }
        this._onControl(msg);
      } else {
        this._emit('binary', new Uint8Array(e.data));
      }
    };
  }

  _onControl(msg) {
    switch (msg.t) {
      case 'sdp':
        this._onRemoteSdp(msg.sdp).catch((err) => this._emit('error', err));
        break;
      case 'ice':
        this._onRemoteIce(msg.c);
        break;
      case 'need-offer':
        this.createOffer()
          .then((offer) => this.sendJson({ t: 'sdp', sdp: offer }))
          .catch((err) => this._emit('error', err));
        break;
      default:
        this._emit('control', msg);
    }
  }

  async _onRemoteSdp(sdp) {
    if (sdp.type === 'offer') {
      await this.pc.setRemoteDescription(sdp);
      await this._drainIce();
      const answer = await this.pc.createAnswer();
      await this.pc.setLocalDescription(answer);
      this.sendJson({ t: 'sdp', sdp: { type: 'answer', sdp: this.pc.localDescription.sdp } });
    } else {
      await this.pc.setRemoteDescription(sdp);
      await this._drainIce();
    }
  }

  async _onRemoteIce(c) {
    if (!this.pc.remoteDescription || !this.pc.remoteDescription.type) {
      this.iceQueue.push(c);
      return;
    }
    try {
      await this.pc.addIceCandidate(c);
    } catch {}
  }

  async _drainIce() {
    const queue = this.iceQueue;
    this.iceQueue = [];
    for (const c of queue) {
      try {
        await this.pc.addIceCandidate(c);
      } catch {}
    }
  }

  /** 等待候选收集完成（最多 4 秒），让 SDP 自带候选，省掉 trickle 的复杂度 */
  _waitIce(timeout = 4000) {
    if (this.pc.iceGatheringState === 'complete') return Promise.resolve();
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.pc.removeEventListener('icegatheringstatechange', check);
        resolve();
      };
      const check = () => {
        if (this.pc.iceGatheringState === 'complete') done();
      };
      const timer = setTimeout(done, timeout);
      this.pc.addEventListener('icegatheringstatechange', check);
    });
  }

  async createOffer() {
    const offer = await this.pc.createOffer();
    await this.pc.setLocalDescription(offer);
    await this._waitIce();
    return { type: 'offer', sdp: this.pc.localDescription.sdp };
  }

  async acceptOffer(remote) {
    await this.pc.setRemoteDescription({ type: 'offer', sdp: remote.sdp });
    await this._drainIce();
    const answer = await this.pc.createAnswer();
    await this.pc.setLocalDescription(answer);
    await this._waitIce();
    return { type: 'answer', sdp: this.pc.localDescription.sdp };
  }

  async acceptAnswer(remote) {
    await this.pc.setRemoteDescription({ type: 'answer', sdp: remote.sdp });
    await this._drainIce();
  }

  get isOpen() {
    return !!(this.dc && this.dc.readyState === 'open');
  }

  sendJson(obj) {
    if (this.isOpen) {
      try {
        this.dc.send(JSON.stringify(obj));
      } catch {}
    }
  }

  sendBinary(bytes) {
    if (this.isOpen) {
      try {
        this.dc.send(bytes);
      } catch {}
    }
  }

  get bufferedAmount() {
    return this.dc ? this.dc.bufferedAmount : 0;
  }

  /** 加一路麦克风。加完要重新协商，通话才会真正建立 */
  addAudio(track, stream) {
    try {
      return this.pc.addTrack(track, stream);
    } catch {
      return null;
    }
  }

  /** 加一路摄像头，用法同 addAudio */
  addVideo(track, stream) {
    try {
      return this.pc.addTrack(track, stream);
    } catch {
      return null;
    }
  }

  removeAudio(sender) {
    try {
      if (sender) this.pc.removeTrack(sender);
    } catch {}
  }

  /**
   * 重新协商：只有发起方发 offer，加入方只请求一次。
   * 这样不会两边同时发 offer 打架。
   */
  async renegotiate() {
    if (!this.pc) return;
    if (this.isHost) {
      const offer = await this.pc.createOffer();
      await this.pc.setLocalDescription(offer);
      this.sendJson({ t: 'sdp', sdp: { type: 'offer', sdp: this.pc.localDescription.sdp } });
    } else {
      this.sendJson({ t: 'need-offer' });
    }
  }

  /**
   * 看看这次到底是怎么连上的：直连还是走了中继。
   * 返回 { pair: 'direct'|'relay'|'unknown', local: 'host'|'srflx'|'prflx'|'relay'|'—', remote: ... }
   */
  async getPathInfo() {
    const out = { pair: 'unknown', local: '—', remote: '—', rtt: null };
    if (!this.pc) return out;
    try {
      const stats = await this.pc.getStats();
      const byId = new Map();
      let selectedId = null;

      stats.forEach((r) => {
        byId.set(r.id, r);
        // Chrome 会把“真正在用的那条链路”挂在 transport 上，这个最准
        if (r.type === 'transport' && r.selectedCandidatePairId) {
          selectedId = r.selectedCandidatePairId;
        }
      });

      let chosen = selectedId ? byId.get(selectedId) : null;
      if (!chosen) {
        stats.forEach((r) => {
          if (!chosen && r.type === 'candidate-pair' && r.state === 'succeeded' && r.nominated) chosen = r;
        });
      }
      if (!chosen) {
        stats.forEach((r) => {
          if (!chosen && r.type === 'candidate-pair' && r.state === 'succeeded') chosen = r;
        });
      }
      if (!chosen) return out;

      const l = byId.get(chosen.localCandidateId);
      const rm = byId.get(chosen.remoteCandidateId);
      out.local = l ? l.candidateType : '—';
      out.remote = rm ? rm.candidateType : '—';
      out.pair = out.local === 'relay' || out.remote === 'relay' ? 'relay' : 'direct';
      if (Number.isFinite(chosen.currentRoundTripTime)) {
        out.rtt = Math.round(chosen.currentRoundTripTime * 1000);
      }
      return out;
    } catch {
      return out;
    }
  }

  close() {
    this._closed = true;
    try {
      if (this.dc) this.dc.close();
    } catch {}
    try {
      if (this.pc) this.pc.close();
    } catch {}
  }
}
