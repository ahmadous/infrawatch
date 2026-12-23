import { BadRequestException, Body, Controller, Get, Injectable, Logger, Module, OnApplicationBootstrap, OnModuleDestroy, OnModuleInit, Param, Patch, Post, ServiceUnavailableException } from '@nestjs/common';
import { IsIn, IsNumber, IsOptional, IsString, Matches, Max, MaxLength, Min, MinLength } from 'class-validator';
import { Kafka, Producer, Consumer, logLevel } from 'kafkajs';
import { ConnectionOptions } from 'tls';
import { randomUUID } from 'crypto';
import { WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import { Server } from 'socket.io';
import { ApiBody, ApiOperation, ApiParam, ApiProperty, ApiPropertyOptional, ApiResponse, ApiTags } from '@nestjs/swagger';

type MonitoringEvent = { id: string; source: string; type: 'CPU_USAGE' | 'MEMORY_USAGE'; value: number; unit: '%'; timestamp: string };
type Alert = { id: string; source: string; type: 'CPU_USAGE' | 'MEMORY_USAGE'; value: number; status: 'active' | 'acknowledged' | 'resolved'; createdAt: string; updatedAt: string };
class CreateEventDto {
  @ApiProperty({ example: 'server-01', description: 'Identifiant de la source supervisée' })
  @IsString() @MinLength(1) @MaxLength(100) @Matches(/\S/, { message: 'source must not be blank' })
  source!: string;
  @ApiProperty({ example: 95, minimum: 0, maximum: 100, description: 'Utilisation en pourcentage' })
  @IsNumber() @Min(0) @Max(100)
  value!: number;
  @ApiPropertyOptional({ enum: ['CPU_USAGE', 'MEMORY_USAGE'], default: 'CPU_USAGE', description: 'Métrique ; CPU par défaut' })
  @IsOptional() @IsIn(['CPU_USAGE', 'MEMORY_USAGE'])
  type?: 'CPU_USAGE' | 'MEMORY_USAGE';
}

class IncidentDto {
  @ApiPropertyOptional({ enum: ['server-01', 'server-02', 'server-03'], default: 'server-01' })
  @IsOptional() @IsIn(['server-01', 'server-02', 'server-03'])
  source?: string;
  @ApiPropertyOptional({ enum: ['CPU_USAGE', 'MEMORY_USAGE'], default: 'CPU_USAGE' })
  @IsOptional() @IsIn(['CPU_USAGE', 'MEMORY_USAGE'])
  type?: 'CPU_USAGE' | 'MEMORY_USAGE';
}

@WebSocketGateway({ cors: { origin: true } })
class LiveGateway {
  @WebSocketServer() server!: Server;
  broadcast(event: MonitoringEvent, alerts: Alert[]) { this.server.emit('update', { event, alerts }); }
}

@Injectable()
class EventService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(EventService.name);
  private readonly kafka = new Kafka({ clientId: 'infrawatch', brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'], logLevel: logLevel.ERROR, ...(process.env.KAFKA_TLS === 'true' ? { ssl: this.kafkaTls() } : {}) });
  private kafkaTls(): ConnectionOptions {
    const names = ['KAFKA_CA', 'KAFKA_CERT', 'KAFKA_KEY'] as const;
    const values = names.map(name => process.env[name]?.replace(/\\n/g, '\n'));
    if (values.some(value => !value)) throw new Error('KAFKA_CA, KAFKA_CERT et KAFKA_KEY sont requis avec KAFKA_TLS=true');
    return { ca: [values[0]!], cert: values[1]!, key: values[2]! };
  }
  private readonly producer: Producer = this.kafka.producer();
  private readonly consumer: Consumer = this.kafka.consumer({ groupId: `infrawatch-demo-${randomUUID()}` });
  private events: MonitoringEvent[] = [];
  private alerts: Alert[] = [];
  constructor(private readonly gateway: LiveGateway) {}

  async onModuleInit() {
    await this.producer.connect();
    if (process.env.KAFKA_CREATE_TOPIC !== 'false') {
      const admin = this.kafka.admin();
      await admin.connect();
      try { await admin.createTopics({ waitForLeaders: true, topics: [{ topic: 'monitoring.events', numPartitions: 1, replicationFactor: 1 }] }); }
      finally { await admin.disconnect(); }
    }
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: 'monitoring.events', fromBeginning: false });
    await this.consumer.run({ eachMessage: async ({ message }) => {
      try {
        const event: unknown = JSON.parse(message.value?.toString() ?? 'null');
        if (!this.isEvent(event)) { this.logger.warn('Événement Kafka invalide ignoré'); return; }
        this.process(event);
      } catch (error) { this.logger.error('Message Kafka invalide', error); }
    } });
  }
  async onModuleDestroy() { await this.consumer.disconnect(); await this.producer.disconnect(); }
  private isEvent(value: unknown): value is MonitoringEvent {
    if (!value || typeof value !== 'object') return false;
    const e = value as Record<string, unknown>;
    return typeof e.id === 'string' && typeof e.source === 'string' && (e.type === 'CPU_USAGE' || e.type === 'MEMORY_USAGE') && typeof e.value === 'number' && Number.isFinite(e.value) && e.value >= 0 && e.value <= 100 && e.unit === '%' && typeof e.timestamp === 'string' && !Number.isNaN(Date.parse(e.timestamp));
  }
  private process(event: MonitoringEvent) {
    this.events = [...this.events, event].slice(-100);
    const active = this.alerts.find(a => a.source === event.source && a.type === event.type && a.status !== 'resolved');
    if (event.value >= 90) {
      if (active) { active.value = event.value; active.updatedAt = event.timestamp; }
      else this.alerts.unshift({ id: randomUUID(), source: event.source, type: event.type, value: event.value, status: 'active', createdAt: event.timestamp, updatedAt: event.timestamp });
    } else if (active) { active.status = 'resolved'; active.value = event.value; active.updatedAt = event.timestamp; }
    this.alerts = this.alerts.slice(0, 100);
    this.gateway.broadcast(event, this.alerts);
  }
  async publish(input: CreateEventDto) {
    const event: MonitoringEvent = { id: randomUUID(), source: input.source, type: input.type ?? 'CPU_USAGE', value: input.value, unit: '%', timestamp: new Date().toISOString() };
    await this.producer.send({ topic: 'monitoring.events', messages: [{ key: event.source, value: JSON.stringify(event) }] });
    return event;
  }
  snapshot() { return { events: this.events, alerts: this.alerts }; }
  acknowledge(id: string) {
    const alert = this.alerts.find(a => a.id === id);
    if (!alert || alert.status !== 'active') throw new BadRequestException('Alerte introuvable ou déjà traitée');
    alert.status = 'acknowledged'; alert.updatedAt = new Date().toISOString();
    this.gateway.server.emit('alerts', this.alerts);
    return alert;
  }
}

@Injectable()
class SimulatorService implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(SimulatorService.name);
  private readonly apiUrl = process.env.SIMULATOR_API_URL ?? `http://127.0.0.1:${process.env.PORT ?? 3000}`;
  private readonly incidents = new Map<string, number>();
  private timer?: NodeJS.Timeout;
  private publishing = false;

  onApplicationBootstrap() { this.timer = setInterval(() => { void this.simulate(); }, 3000); }
  onModuleDestroy() { if (this.timer) clearInterval(this.timer); }

  private async sendToApi(input: CreateEventDto): Promise<MonitoringEvent> {
    try {
      const response = await fetch(new URL('/events', this.apiUrl), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(input),
        signal: AbortSignal.timeout(5000),
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return await response.json() as MonitoringEvent;
    } catch (error) {
      this.logger.error(`Envoi de la mesure simulée à l’API impossible : ${error instanceof Error ? error.message : 'erreur inconnue'}`);
      throw new ServiceUnavailableException('Impossible d’envoyer la mesure simulée à l’API');
    }
  }

  private async simulate() {
    if (this.publishing) return;
    this.publishing = true;
    try {
      for (const source of ['server-01', 'server-02', 'server-03']) {
        for (const type of ['CPU_USAGE', 'MEMORY_USAGE'] as const) {
          const active = (this.incidents.get(`${source}:${type}`) ?? 0) > Date.now();
          if (!active) this.incidents.delete(`${source}:${type}`);
          await this.sendToApi({ source, type, value: active ? 96 : type === 'CPU_USAGE' ? Math.round(25 + Math.random() * 55) : Math.round(40 + Math.random() * 35) });
        }
      }
    }
    catch { /* sendToApi a déjà journalisé l'erreur ; le prochain cycle réessaie. */ }
    finally { this.publishing = false; }
  }
  async incident(input: IncidentDto) {
    const source = input.source ?? 'server-01';
    const type = input.type ?? 'CPU_USAGE';
    const event = await this.sendToApi({ source, type, value: 96 });
    this.incidents.set(`${source}:${type}`, Date.now() + 20000);
    return event;
  }
}
@ApiTags('Supervision')
@Controller()
class AppController {
  constructor(private readonly events: EventService, private readonly simulator: SimulatorService) {}
  @Get('health') @ApiOperation({ summary: 'Vérifier que l’API répond', description: 'Ne vérifie pas la disponibilité actuelle de Kafka.' })
  @ApiResponse({ status: 200, description: 'Processus HTTP disponible' })
  health() { return { status: 'ok' }; }
  @Get('snapshot') @ApiOperation({ summary: 'Consulter les événements et alertes récents', description: 'Données conservées en mémoire, limitées et non persistantes.' })
  snapshot() { return this.events.snapshot(); }
  @Post('events') @ApiOperation({ summary: 'Publier une mesure simulée', description: 'Une réponse 201 indique la publication dans Kafka ; le traitement et l’affichage sont asynchrones.' })
  @ApiBody({ type: CreateEventDto })
  @ApiResponse({ status: 201, description: 'Mesure acceptée et publiée dans Kafka' })
  @ApiResponse({ status: 400, description: 'Mesure invalide' })
  create(@Body() input: CreateEventDto) { return this.events.publish(input); }
  @Post('simulate/incident') @ApiOperation({ summary: 'Simuler un incident CPU ou mémoire', description: 'Publie une mesure à 96 % et maintient la simulation environ 20 secondes.' })
  @ApiBody({ type: IncidentDto, required: false })
  incident(@Body() input: IncidentDto = {}) { return this.simulator.incident(input); }
  @Patch('alerts/:id/acknowledge') @ApiOperation({ summary: 'Acquitter une alerte active', description: 'Indique une prise en charge ; l’alerte reste ouverte jusqu’au retour à une valeur normale.' })
  @ApiParam({ name: 'id', description: 'Identifiant d’une alerte active disponible dans le snapshot' })
  @ApiResponse({ status: 200, description: 'Alerte acquittée' })
  @ApiResponse({ status: 400, description: 'Alerte introuvable ou déjà traitée' })
  acknowledge(@Param('id') id: string) { return this.events.acknowledge(id); }
}
@Module({ controllers: [AppController], providers: [EventService, SimulatorService, LiveGateway] })
export class AppModule {}
