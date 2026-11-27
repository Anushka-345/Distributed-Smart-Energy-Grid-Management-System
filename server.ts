import crypto from 'crypto';
import dotenv from 'dotenv';
import express, { NextFunction, Request, Response } from 'express';
import http from 'http';
import jwt from 'jsonwebtoken';
import path from 'path';
import { fileURLToPath } from 'url';
import { createServer as createViteServer } from 'vite';
import { WebSocket, WebSocketServer } from 'ws';
import { AlertStatus, AuthUser, FaultType, UserRole } from './src/types/grid.ts';
import { analyzeAnomalyRootCause, askGridCopilot, generateGridForecast } from './server/geminiService.ts';
import { GridStore } from './server/gridStore.ts';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const JWT_SECRET = process.env.JWT_SECRET || crypto.randomBytes(32).toString('hex');
const PORT = Number(process.env.PORT || 3000);

interface AuthenticatedRequest extends Request {
  user?: AuthUser;
}

const VALID_FAULTS: FaultType[] = [
  'VOLTAGE_SAG',
  'FREQUENCY_DRIFT',
  'HARMONIC_OVERLOAD',
  'POWER_FACTOR_COLLAPSE',
  'PHASE_IMBALANCE',
];

async function startServer() {
  const app = express();
  const server = http.createServer(app);
  const wss = new WebSocketServer({ server, path: '/ws/grid' });

  const store = new GridStore();

  const broadcast = (event: { type: string; data: unknown }) => {
    const payload = JSON.stringify(event);
    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(payload);
      }
    }
  };

  store.setBroadcaster(broadcast);
  store.startSimulator();

  wss.on('connection', (ws) => {
    ws.send(
      JSON.stringify({
        type: 'grid:init',
        data: {
          overview: store.getOverview(),
          meters: store.getAllMeters(),
          alerts: store.getAlerts({ page: 1, pageSize: 100 }).items,
          kafkaTopics: store.kafka.getTopicStats(),
          dlqEvents: store.kafka.getDlqEvents(),
          mlStatus: store.isolationForest.getStatus(),
          thresholds: store.getThresholds(),
          simulatorRunning: store.isSimulatorRunning(),
        },
      }),
    );
  });

  app.use(express.json({ limit: '1mb' }));

  // Auth middleware
  const requireAuth = (req: AuthenticatedRequest, res: Response, next: NextFunction) => {
    const authHeader = req.headers.authorization;
    if (!authHeader || !authHeader.startsWith('Bearer ')) {
      res.status(401).json({ error: 'Authentication required. Sign in as Operator or Admin.' });
      return;
    }
    const token = authHeader.slice(7);
    try {
      const decoded = jwt.verify(token, JWT_SECRET) as AuthUser;
      req.user = decoded;
      next();
    } catch {
      res.status(401).json({ error: 'Invalid or expired JWT token.' });
    }
  };

  const requireRole = (roles: UserRole[]) => {
    return (req: AuthenticatedRequest, res: Response, next: NextFunction) => {
      if (!req.user || !roles.includes(req.user.role)) {
        res.status(403).json({ error: `Requires role: ${roles.join(' or ')}` });
        return;
      }
      next();
    };
  };

  // --- Health & Prometheus Metrics ---
  app.get('/api/health', (_req, res) => {
    res.json({
      status: 'UP',
      service: 'gridpulse-api-gateway',
      timestamp: new Date().toISOString(),
      kafkaBroker: 'CONNECTED',
      isolationForest: 'READY',
    });
  });

  app.get('/api/metrics', (_req, res) => {
    const overview = store.getOverview();
    const ml = store.isolationForest.getStatus();
    const topics = store.kafka.getTopicStats();
    const lines = [
      '# HELP grid_active_power_kw Total grid active power in kilowatts',
      '# TYPE grid_active_power_kw gauge',
      `grid_active_power_kw ${overview.totalActivePowerKw}`,
      '# HELP grid_average_voltage_volts Average bus voltage in volts',
      '# TYPE grid_average_voltage_volts gauge',
      `grid_average_voltage_volts ${overview.averageVoltageV}`,
      '# HELP grid_frequency_hz Average grid frequency in hertz',
      '# TYPE grid_frequency_hz gauge',
      `grid_frequency_hz ${overview.averageFrequencyHz}`,
      '# HELP grid_open_alerts_total Currently open grid anomaly alerts',
      '# TYPE grid_open_alerts_total gauge',
      `grid_open_alerts_total ${overview.openAlerts}`,
      '# HELP isolation_forest_scored_events_total Total telemetry events scored by Isolation Forest',
      '# TYPE isolation_forest_scored_events_total counter',
      `isolation_forest_scored_events_total ${ml.totalScoredEvents}`,
      '# HELP isolation_forest_anomalies_flagged_total Total anomalies flagged by Isolation Forest',
      '# TYPE isolation_forest_anomalies_flagged_total counter',
      `isolation_forest_anomalies_flagged_total ${ml.anomaliesFlagged}`,
      ...topics.map(
        (t) =>
          `kafka_topic_messages_total{topic="${t.topic}",consumer_group="${t.consumerGroup}"} ${t.totalMessages}`,
      ),
    ];
    res.type('text/plain').send(lines.join('\n'));
  });

  // --- Auth Routes ---
  app.get('/api/auth/status', (_req, res) => {
    res.json({
      adminClaimed: store.hasAnyAdmin(),
    });
  });

  app.post('/api/auth/bootstrap-admin', (req, res) => {
    try {
      const { username, email, password } = req.body as {
        username?: string;
        email?: string;
        password?: string;
      };
      if (!username || !email || !password) {
        res.status(400).json({ error: 'username, email, and password are required.' });
        return;
      }
      const user = store.bootstrapAdmin(username, email, password);
      const token = jwt.sign(user, JWT_SECRET, { expiresIn: '12h' });
      res.status(201).json({ user, token });
    } catch (err) {
      res.status(409).json({ error: err instanceof Error ? err.message : 'Bootstrap failed' });
    }
  });

  app.post('/api/auth/register', (req, res) => {
    try {
      const { username, email, password, role } = req.body as {
        username?: string;
        email?: string;
        password?: string;
        role?: UserRole;
      };
      if (!username || !email || !password) {
        res.status(400).json({ error: 'username, email, and password are required.' });
        return;
      }
      // Self-registration is bounded to OPERATOR or VIEWER (ADMIN must be bootstrapped or granted)
      const assignedRole: UserRole = role === 'VIEWER' ? 'VIEWER' : 'OPERATOR';
      const user = store.createUser(username, email, password, assignedRole);
      const token = jwt.sign(user, JWT_SECRET, { expiresIn: '12h' });
      res.status(201).json({ user, token });
    } catch (err) {
      res.status(400).json({ error: err instanceof Error ? err.message : 'Registration failed' });
    }
  });

  app.post('/api/auth/login', (req, res) => {
    const { username, password } = req.body as { username?: string; password?: string };
    if (!username || !password) {
      res.status(400).json({ error: 'username and password are required.' });
      return;
    }
    const user = store.authenticateUser(username, password);
    if (!user) {
      res.status(401).json({ error: 'Invalid credentials.' });
      return;
    }
    const token = jwt.sign(user, JWT_SECRET, { expiresIn: '12h' });
    res.json({ user, token });
  });

  // --- Read-Only Monitoring Routes ---
  app.get('/api/grid/overview', (_req, res) => {
    res.json(store.getOverview());
  });

  app.get('/api/meters', (req, res) => {
    const { substationId, meterType, search, onlyAnomalous, page, pageSize } = req.query;
    res.json(
      store.getMeters({
        substationId: typeof substationId === 'string' ? substationId : undefined,
        meterType: typeof meterType === 'string' ? meterType : undefined,
        search: typeof search === 'string' ? search : undefined,
        onlyAnomalous: onlyAnomalous === 'true',
        page: page ? Number(page) : 1,
        pageSize: pageSize ? Number(pageSize) : 8,
      }),
    );
  });

  app.get('/api/telemetry/history', (req, res) => {
    const { meterId, substationId, onlyAnomalies, limit } = req.query;
    res.json({
      items: store.getTelemetryHistory({
        meterId: typeof meterId === 'string' ? meterId : undefined,
        substationId: typeof substationId === 'string' ? substationId : undefined,
        onlyAnomalies: onlyAnomalies === 'true',
        limit: limit ? Number(limit) : 60,
      }),
    });
  });

  app.get('/api/alerts', (req, res) => {
    const { status, severity, substationId, page, pageSize } = req.query;
    res.json(
      store.getAlerts({
        status: typeof status === 'string' ? status : undefined,
        severity: typeof severity === 'string' ? severity : undefined,
        substationId: typeof substationId === 'string' ? substationId : undefined,
        page: page ? Number(page) : 1,
        pageSize: pageSize ? Number(pageSize) : 12,
      }),
    );
  });

  app.get('/api/kafka/topics', (_req, res) => {
    res.json({
      topics: store.kafka.getTopicStats(),
      dlqEvents: store.kafka.getDlqEvents(),
    });
  });

  app.get('/api/ml/status', (_req, res) => {
    res.json({
      mlStatus: store.isolationForest.getStatus(),
      thresholds: store.getThresholds(),
    });
  });

  // --- Authenticated Control & Mutation Routes ---
  app.patch('/api/alerts/:id', requireAuth, requireRole(['ADMIN', 'OPERATOR']), (req, res) => {
    const authReq = req as AuthenticatedRequest;
    const { id } = req.params;
    const { status } = req.body as { status?: AlertStatus };
    if (!status || !['OPEN', 'ACKNOWLEDGED', 'RESOLVED'].includes(status)) {
      res.status(400).json({ error: 'Valid status (OPEN, ACKNOWLEDGED, RESOLVED) is required.' });
      return;
    }
    try {
      const updated = store.updateAlertStatus(id, status, authReq.user!.username);
      res.json(updated);
    } catch (err) {
      res.status(404).json({ error: err instanceof Error ? err.message : 'Alert not found' });
    }
  });

  app.put('/api/thresholds', requireAuth, requireRole(['ADMIN', 'OPERATOR']), (req, res) => {
    const body = req.body as Record<string, unknown>;
    const updated = store.updateThresholds({
      voltageMinV: typeof body.voltageMinV === 'number' ? body.voltageMinV : undefined,
      voltageMaxV: typeof body.voltageMaxV === 'number' ? body.voltageMaxV : undefined,
      frequencyMinHz: typeof body.frequencyMinHz === 'number' ? body.frequencyMinHz : undefined,
      frequencyMaxHz: typeof body.frequencyMaxHz === 'number' ? body.frequencyMaxHz : undefined,
      maxActivePowerKw: typeof body.maxActivePowerKw === 'number' ? body.maxActivePowerKw : undefined,
      minPowerFactor: typeof body.minPowerFactor === 'number' ? body.minPowerFactor : undefined,
      isolationScoreThreshold:
        typeof body.isolationScoreThreshold === 'number' ? body.isolationScoreThreshold : undefined,
    });
    res.json(updated);
  });

  app.post('/api/ml/retrain', requireAuth, requireRole(['ADMIN', 'OPERATOR']), (_req, res) => {
    store.retrainIsolationForest();
    res.json(store.isolationForest.getStatus());
  });

  app.post('/api/simulator/toggle', requireAuth, requireRole(['ADMIN', 'OPERATOR']), (req, res) => {
    const { running } = req.body as { running?: boolean };
    const nextState = store.setSimulatorRunning(
      typeof running === 'boolean' ? running : !store.isSimulatorRunning(),
    );
    res.json({ running: nextState });
  });

  app.post('/api/simulator/fault', requireAuth, requireRole(['ADMIN', 'OPERATOR']), (req, res) => {
    const { meterId, faultType } = req.body as { meterId?: string; faultType?: FaultType | null };
    if (!meterId) {
      res.status(400).json({ error: 'meterId is required.' });
      return;
    }
    if (faultType !== null && faultType !== undefined && !VALID_FAULTS.includes(faultType)) {
      res.status(400).json({ error: `Invalid faultType. Must be one of: ${VALID_FAULTS.join(', ')}` });
      return;
    }
    try {
      const meter = store.injectFault(meterId, faultType ?? null);
      res.json(meter);
    } catch (err) {
      res.status(404).json({ error: err instanceof Error ? err.message : 'Meter not found' });
    }
  });

  app.post('/api/simulator/poison-pill', requireAuth, requireRole(['ADMIN', 'OPERATOR']), async (req, res) => {
    const { meterId } = req.body as { meterId?: string };
    try {
      await store.injectPoisonPill(meterId || 'SM-101');
      res.json({
        status: 'ROUTED_TO_DLQ',
        dlqTopic: 'smart-meter-telemetry-dlq',
        dlqEvents: store.kafka.getDlqEvents(),
      });
    } catch (err) {
      res.status(404).json({ error: err instanceof Error ? err.message : 'Meter not found' });
    }
  });

  // --- Server-Side Gemini AI Routes ---
  app.post('/api/ai/analyze-anomaly', async (req, res) => {
    const { alertId } = req.body as { alertId?: string };
    if (!alertId) {
      res.status(400).json({ error: 'alertId is required.' });
      return;
    }
    const alert = store.getAlertById(alertId);
    if (!alert) {
      res.status(404).json({ error: `Alert ${alertId} not found.` });
      return;
    }
    try {
      const recent = store.getTelemetryHistory({ meterId: alert.meterId, limit: 12 });
      const analysis = await analyzeAnomalyRootCause(alert, recent);
      res.json(analysis);
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Gemini AI analysis failed.';
      res.status(502).json({ error: msg });
    }
  });

  app.post('/api/ai/forecast', async (_req, res) => {
    try {
      const overview = store.getOverview();
      const openAlerts = store.getAlerts({ status: 'OPEN', page: 1, pageSize: 10 }).items;
      const forecast = await generateGridForecast(overview, openAlerts);
      res.json(forecast);
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Gemini AI forecast failed.';
      res.status(502).json({ error: msg });
    }
  });

  app.post('/api/ai/copilot', async (req, res) => {
    const { question } = req.body as { question?: string };
    if (!question || !question.trim()) {
      res.status(400).json({ error: 'question is required.' });
      return;
    }
    try {
      const overview = store.getOverview();
      const openAlerts = store.getAlerts({ status: 'OPEN', page: 1, pageSize: 10 }).items;
      const ml = store.isolationForest.getStatus();
      const mlSummary = `Trees=${ml.nEstimators}, Threshold=${ml.contaminationThreshold}, Scored=${ml.totalScoredEvents}, Flagged=${ml.anomaliesFlagged}, MeanLatency=${ml.meanLatencyMs}ms`;
      const answer = await askGridCopilot(question.trim(), overview, openAlerts, mlSummary);
      res.json({ answer, generatedAt: new Date().toISOString() });
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Gemini AI copilot failed.';
      res.status(502).json({ error: msg });
    }
  });

  // --- OpenAPI / Swagger Specification Endpoint ---
  app.get('/api/openapi.json', (_req, res) => {
    res.json({
      openapi: '3.0.3',
      info: {
        title: 'GridPulse Smart Energy Grid API Gateway',
        version: '1.0.0',
        description:
          'Distributed smart meter telemetry, Kafka streaming, unsupervised Isolation Forest anomaly detection, and AI grid diagnostics API.',
      },
      paths: {
        '/api/health': { get: { summary: 'Gateway & Kafka health probe', tags: ['Observability'] } },
        '/api/metrics': { get: { summary: 'Prometheus metrics exposition', tags: ['Observability'] } },
        '/api/auth/login': { post: { summary: 'Authenticate user and issue JWT', tags: ['Auth'] } },
        '/api/grid/overview': { get: { summary: 'Real-time grid & substation KPIs', tags: ['Grid'] } },
        '/api/meters': { get: { summary: 'Paginated & filtered smart meters', tags: ['Grid'] } },
        '/api/telemetry/history': { get: { summary: 'InfluxDB time-series telemetry query', tags: ['Telemetry'] } },
        '/api/alerts': { get: { summary: 'Paginated anomaly-detected alerts', tags: ['Alerts'] } },
        '/api/alerts/{id}': { patch: { summary: 'Acknowledge or resolve grid alert (JWT)', tags: ['Alerts'] } },
        '/api/kafka/topics': { get: { summary: 'Kafka topic partitions, offsets & DLQ events', tags: ['Kafka'] } },
        '/api/ml/status': { get: { summary: 'Isolation Forest parameters & feature baselines', tags: ['ML Engine'] } },
        '/api/ml/retrain': { post: { summary: 'Retrain Isolation Forest on baseline window (JWT)', tags: ['ML Engine'] } },
        '/api/simulator/fault': { post: { summary: 'Inject electrical fault into smart meter (JWT)', tags: ['Simulator'] } },
        '/api/ai/analyze-anomaly': { post: { summary: 'Gemini AI root cause diagnosis for alert', tags: ['AI'] } },
        '/api/ai/forecast': { post: { summary: 'Gemini AI 24h substation load & risk forecast', tags: ['AI'] } },
        '/api/ai/copilot': { post: { summary: 'Gemini AI Grid Operations Copilot', tags: ['AI'] } },
      },
    });
  });

  // Vite middleware in development, static files in production
  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`GridPulse server running on http://0.0.0.0:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start GridPulse server:', err);
  process.exit(1);
});
