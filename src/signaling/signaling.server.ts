import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createServer as createHttpServer, Server as HttpServer } from 'http';
import { createServer as createHttpsServer, Server as HttpsServer } from 'https';
import { readFileSync } from 'fs';
import WebSocket, { WebSocketServer } from 'ws';
import { v4 as uuidv4 } from 'uuid';
import { types } from 'mediasoup';
import { MediasoupService } from '../mediasoup/mediasoup.service';

interface PeerRecord {
  ws: WebSocket;
  transports: any[];
  producers: any[];
  consumers: any[];
  peerId: string;
  roomId?: string;
}

type AnyServer = HttpServer | HttpsServer;

@Injectable()
export class SignalingServer implements OnModuleInit, OnModuleDestroy {
  private wss: WebSocketServer;
  private server: AnyServer;
  private peers: Map<string, PeerRecord> = new Map();
  private rooms: Map<string, Set<string>> = new Map();
  private listenIps: types.TransportListenIp[] = [];

  constructor(
    private readonly mediasoupService: MediasoupService,
    private readonly configService: ConfigService,
  ) {}

  onModuleInit() {
    this.listenIps = this.parseListenIps();

    const port = this.getNumber('SIGNALING_PORT', 5001);
    const host = this.configService.get<string>('SIGNALING_HOST') ?? '0.0.0.0';
    const tlsCertificate = this.configService.get<string>('TLS_CERT_PATH');
    const tlsKey = this.configService.get<string>('TLS_KEY_PATH');
    const useTls = Boolean(tlsCertificate && tlsKey);

    if (useTls) {
      this.server = createHttpsServer({
        cert: readFileSync(tlsCertificate!),
        key: readFileSync(tlsKey!),
      });
    } else {
      this.server = createHttpServer();
    }

    this.wss = new WebSocketServer({ server: this.server });

    const scheme = useTls ? 'wss' : 'ws';
    const publicUrl =
      this.configService.get<string>('SIGNALING_PUBLIC_URL') ??
      `${scheme}://${this.configService.get<string>('SIGNALING_PUBLIC_HOST') ?? host}:${
        this.configService.get<string>('SIGNALING_PUBLIC_PORT') ?? port
      }`;

    this.server.listen(port, host, () => {
      console.log(`Signaling server listening on ${publicUrl}`);
    });

    this.wss.on('connection', (ws) => {
      const peerId = uuidv4();
      const record: PeerRecord = {
        ws,
        transports: [],
        producers: [],
        consumers: [],
        peerId,
      };
      this.peers.set(peerId, record);

      ws.on('message', async (raw) => {
        try {
          const msg = JSON.parse(raw.toString());
          await this.handleMessage(record, msg);
        } catch (err) {
          console.error('message error', err);
        }
      });

      ws.on('close', () => {
        this.cleanupPeer(peerId);
      });

      this.safeSend(ws, { action: 'peer-id', peerId });
    });
  }

  onModuleDestroy() {
    this.wss?.clients.forEach((client) => client.terminate());
    this.wss?.close();
    this.server?.close();
  }

  private async handleMessage(record: PeerRecord, msg: any) {
    const router = this.mediasoupService.getRouter();

    switch (msg.action) {
      case 'join-room': {
        const roomId =
          typeof msg.roomId === 'string' && msg.roomId.trim().length > 0
            ? msg.roomId.trim()
            : null;
        if (!roomId) {
          this.safeSend(record.ws, {
            action: 'error',
            message: 'roomId is required to join',
          });
          break;
        }
        record.roomId = roomId;
        if (!this.rooms.has(roomId)) this.rooms.set(roomId, new Set());
        this.rooms.get(roomId)!.add(record.peerId);

        // return router RTP capabilities
        this.safeSend(record.ws, {
          action: 'router-rtp-capabilities',
          data: router.rtpCapabilities,
        });
        break;
      }

      case 'create-transport': {
        const direction = msg.direction === 'recv' ? 'recv' : 'send';
        const transport = await router.createWebRtcTransport({
          listenIps: this.listenIps,
          enableUdp: true,
          enableTcp: true,
          appData: { direction },
        });

        // store
        record.transports.push(transport);

        this.safeSend(record.ws, {
          action: 'transport-created',
          direction,
          id: transport.id,
          iceParameters: transport.iceParameters,
          iceCandidates: transport.iceCandidates,
          dtlsParameters: transport.dtlsParameters,
        });
        break;
      }

      case 'connect-transport': {
        {
          const transport = record.transports.find(
            (t) => t.id === msg.transportId,
          );
          if (!transport) {
            console.warn('transport not found', msg.transportId);
            break;
          }
          await transport.connect({ dtlsParameters: msg.dtlsParameters });
        }
        break;
      }

      case 'produce': {
        {
          const transport = record.transports.find(
            (t) => t.id === msg.transportId,
          );
          if (!transport) break;
          const producer = await transport.produce({
            kind: msg.kind,
            rtpParameters: msg.rtpParameters,
          });
          record.producers.push(producer);

          // notify all room members about new producer
          const room = record.roomId
            ? this.rooms.get(record.roomId)
            : undefined;
          if (room) {
            for (const pid of room) {
              const p = this.peers.get(pid);
              this.safeSend(p?.ws, {
                action: 'new-producer',
                producerId: producer.id,
              });
            }
          }
        }
        break;
      }

      case 'consume': {
        const recvTransport = record.transports.find(
          (t) => t.appData?.direction === 'recv',
        );

        if (!recvTransport) {
          console.error('No recv transport found!');
          return;
        }

        if (
          !router.canConsume({
            producerId: msg.producerId,
            rtpCapabilities: msg.rtpCapabilities,
          })
        ) {
          this.safeSend(record.ws, {
            action: 'error',
            message: 'Cannot consume producer with provided RTP capabilities',
          });
          return;
        }

        const consumer = await recvTransport.consume({
          producerId: msg.producerId,
          rtpCapabilities: msg.rtpCapabilities,
        });

        record.consumers.push(consumer);

        this.safeSend(record.ws, {
          action: 'consumer-created',
          id: consumer.id,
          producerId: msg.producerId,
          kind: consumer.kind,
          rtpParameters: consumer.rtpParameters,
        });

        break;
      }

      default:
        console.log('unhandled msg', msg.action);
    }
  }

  private cleanupPeer(peerId: string) {
    const record = this.peers.get(peerId);
    if (!record) return;

    // remove from room
    if (record.roomId) {
      const room = this.rooms.get(record.roomId);
      room?.delete(peerId);
      if (room && room.size === 0) this.rooms.delete(record.roomId);
    }

    // close transports/producers/consumers if needed
    record.transports.forEach((t) => t.close?.());
    record.producers.forEach((p) => p.close?.());
    record.consumers.forEach((c) => c.close?.());

    this.peers.delete(peerId);
  }

  private safeSend(ws: WebSocket | undefined, payload: any) {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      return;
    }
    ws.send(JSON.stringify(payload));
  }

  private parseListenIps(): types.TransportListenIp[] {
    const fallbackAnnounced =
      this.configService.get<string>('ANNOUNCED_IP') ??
      this.configService.get<string>('SIGNALING_PUBLIC_HOST');
    const raw =
      this.configService.get<string>('LISTEN_IPS') ??
      this.configService.get<string>('SIGNALING_HOST') ??
      '0.0.0.0';

    return raw.split(',').map((entry) => {
      const [ip, announcedOverride] = entry.split('/');
      const listenIp = ip.trim();
      const announced = (announcedOverride ?? fallbackAnnounced)?.trim();
      return {
        ip: listenIp,
        announcedIp: announced && announced.length > 0 ? announced : undefined,
      };
    });
  }

  private getNumber(key: string, fallback: number) {
    const value = this.configService.get<string>(key);
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : fallback;
  }
}
