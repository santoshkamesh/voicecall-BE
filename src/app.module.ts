import { Module } from "@nestjs/common";
import { ConfigModule } from "@nestjs/config";
import { MediasoupModule } from "./mediasoup/mediasoup.module";
import { SignalingServer } from "./signaling/signaling.server";

@Module({
  imports: [ConfigModule.forRoot({ isGlobal: true }), MediasoupModule],
  providers: [SignalingServer],
})
export class AppModule {}
