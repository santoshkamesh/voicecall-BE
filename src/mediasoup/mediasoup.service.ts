import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { createWorker, types } from 'mediasoup';

@Injectable()
export class MediasoupService implements OnModuleInit, OnModuleDestroy {
  private router: types.Router;
  private worker: types.Worker;

  constructor(private readonly configService: ConfigService) {}

  async onModuleInit() {
    console.log('Starting mediasoup worker...');
    this.worker = await createWorker({
      logLevel:
        (this.configService.get<types.WorkerLogLevel>('MEDIASOUP_LOG_LEVEL') as types.WorkerLogLevel) ??
        'warn',
      rtcMinPort: this.getNumber('RTC_MIN_PORT', 40000),
      rtcMaxPort: this.getNumber('RTC_MAX_PORT', 49999),
    });

    this.router = await this.worker.createRouter({
      mediaCodecs: [
        {
          kind: 'audio',
          mimeType: 'audio/opus',
          clockRate: 48000,
          channels: 2,
        },
      ],
    });

    console.log('Mediasoup router created');
  }

  getRouter() {
    return this.router;
  }

  async onModuleDestroy() {
    try {
      await this.worker?.close();
    } catch {}
  }

  private getNumber(key: string, fallback: number) {
    const value = this.configService.get<string>(key);
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : fallback;
  }
}
