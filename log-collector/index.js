const express = require('express');
const http = require('http');
const { WebSocketServer } = require('ws');
const { Client } = require('@elastic/elasticsearch');
const cors = require('cors');
const bodyParser = require('body-parser');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });
const PORT = 3000;
const INDEX_NAME = 'logs';
const RULES_INDEX = 'alert_rules';
const ALERTS_INDEX = 'alerts';

app.use(cors());
app.use(bodyParser.json());

const esConfig = {
  node: process.env.ES_NODE || 'http://localhost:9200',
  auth: process.env.ES_USERNAME && process.env.ES_PASSWORD ? {
    username: process.env.ES_USERNAME,
    password: process.env.ES_PASSWORD
  } : undefined
};

const clients = new Set();
let statsCache = { DEBUG: 0, INFO: 0, WARN: 0, ERROR: 0, FATAL: 0 };
let alertRulesCache = [];
const alertCountCache = { low: 0, medium: 0, high: 0, critical: 0 };

const DEFAULT_RULES = [
  {
    id: 'rule-fatal',
    name: 'FATAL 级别日志',
    description: '检测到 FATAL 级别日志时触发告警',
    enabled: true,
    severity: 'critical',
    conditions: {
      level: ['FATAL']
    },
    createdAt: new Date().toISOString().slice(0, 19).replace('T', ' ')
  },
  {
    id: 'rule-high-error',
    name: 'ERROR 级别日志',
    description: '检测到 ERROR 级别日志时触发告警',
    enabled: true,
    severity: 'high',
    conditions: {
      level: ['ERROR']
    },
    createdAt: new Date().toISOString().slice(0, 19).replace('T', ' ')
  },
  {
    id: 'rule-database-error',
    name: '数据库错误',
    description: '检测到包含 database 或 SQL 错误的日志',
    enabled: true,
    severity: 'high',
    conditions: {
      keywords: ['database', 'sql', 'mysql', 'postgres', 'oracle', 'connection failed', 'timeout'],
      level: ['ERROR', 'FATAL']
    },
    createdAt: new Date().toISOString().slice(0, 19).replace('T', ' ')
  }
];

wss.on('connection', (ws) => {
  clients.add(ws);
  console.log('New WebSocket connection. Total clients:', clients.size);
  
  ws.send(JSON.stringify({
    type: 'init',
    stats: Object.entries(statsCache).map(([level, count]) => ({ level, count })),
    alertStats: Object.entries(alertCountCache).map(([severity, count]) => ({ severity, count })),
    rules: alertRulesCache
  }));
  
  ws.on('close', () => {
    clients.delete(ws);
    console.log('WebSocket connection closed. Total clients:', clients.size);
  });
  
  ws.on('error', (err) => {
    console.error('WebSocket error:', err);
    clients.delete(ws);
  });
});

function broadcast(message) {
  const data = JSON.stringify(message);
  clients.forEach((client) => {
    if (client.readyState === 1) {
      client.send(data);
    }
  });
}

const createEsClient = () => {
  return new Client(esConfig);
};

const createIndexIfNotExists = async (client, indexName, mappings) => {
  const indexExists = await client.indices.exists({ index: indexName });
  
  if (!indexExists) {
    await client.indices.create({
      index: indexName,
      mappings
    });
    console.log(`Index '${indexName}' created successfully.`);
  } else {
    console.log(`Index '${indexName}' already exists.`);
  }
};

const initAllIndexes = async (client) => {
  await createIndexIfNotExists(client, INDEX_NAME, {
    properties: {
      level: { type: 'keyword' },
      message: { type: 'text' },
      timestamp: { type: 'date', format: 'yyyy-MM-dd HH:mm:ss||epoch_millis' },
      source: { type: 'keyword' },
      traceId: { type: 'keyword' },
      spanId: { type: 'keyword' },
      parentSpanId: { type: 'keyword' }
    }
  });

  await createIndexIfNotExists(client, RULES_INDEX, {
    properties: {
      id: { type: 'keyword' },
      name: { type: 'text' },
      description: { type: 'text' },
      enabled: { type: 'boolean' },
      severity: { type: 'keyword' },
      conditions: { type: 'object', enabled: true },
      createdAt: { type: 'date', format: 'yyyy-MM-dd HH:mm:ss||epoch_millis' },
      updatedAt: { type: 'date', format: 'yyyy-MM-dd HH:mm:ss||epoch_millis' }
    }
  });

  await createIndexIfNotExists(client, ALERTS_INDEX, {
    properties: {
      ruleId: { type: 'keyword' },
      ruleName: { type: 'text' },
      severity: { type: 'keyword' },
      logId: { type: 'keyword' },
      log: { type: 'object', enabled: true },
      timestamp: { type: 'date', format: 'yyyy-MM-dd HH:mm:ss||epoch_millis' },
      acknowledged: { type: 'boolean' }
    }
  });
};

const loadInitialStats = async (client) => {
  try {
    const result = await client.search({
      index: INDEX_NAME,
      size: 0,
      aggs: {
        by_level: {
          terms: {
            field: 'level',
            size: 10
          }
        }
      }
    });

    const cache = { DEBUG: 0, INFO: 0, WARN: 0, ERROR: 0, FATAL: 0 };
    result.aggregations.by_level.buckets.forEach(bucket => {
      cache[bucket.key] = bucket.doc_count;
    });
    statsCache = cache;
    console.log('Initial log stats loaded:', cache);
  } catch (err) {
    console.error('Failed to load initial log stats:', err);
  }
};

const loadAlertStats = async (client) => {
  try {
    const result = await client.search({
      index: ALERTS_INDEX,
      size: 0,
      aggs: {
        by_severity: {
          terms: {
            field: 'severity',
            size: 10
          }
        }
      }
    });

    const cache = { low: 0, medium: 0, high: 0, critical: 0 };
    result.aggregations.by_severity.buckets.forEach(bucket => {
      cache[bucket.key] = bucket.doc_count;
    });
    alertCountCache = cache;
    console.log('Initial alert stats loaded:', cache);
  } catch (err) {
    console.error('Failed to load initial alert stats:', err);
  }
};

const loadAlertRules = async (client) => {
  try {
    const result = await client.search({
      index: RULES_INDEX,
      size: 100
    });

    const rules = result.hits.hits.map(hit => ({
      _id: hit._id,
      ...hit._source
    }));

    if (rules.length === 0) {
      console.log('No alert rules found, creating default rules...');
      for (const rule of DEFAULT_RULES) {
        await client.index({
          index: RULES_INDEX,
          id: rule.id,
          document: rule
        });
      }
      alertRulesCache = DEFAULT_RULES;
    } else {
      alertRulesCache = rules;
    }
    console.log('Alert rules loaded:', alertRulesCache.length);
  } catch (err) {
    console.error('Failed to load alert rules:', err);
    alertRulesCache = DEFAULT_RULES;
  }
};

function matchRule(log, rule) {
  if (!rule.enabled) return false;

  const { conditions } = rule;
  if (!conditions) return false;

  if (conditions.level && conditions.level.length > 0) {
    if (!conditions.level.includes(log.level)) return false;
  }

  if (conditions.keywords && conditions.keywords.length > 0) {
    const lowerMessage = log.message.toLowerCase();
    const hasKeyword = conditions.keywords.some(kw => 
      lowerMessage.includes(kw.toLowerCase())
    );
    if (!hasKeyword) return false;
  }

  if (conditions.source && conditions.source.length > 0) {
    if (!conditions.source.includes(log.source)) return false;
  }

  return true;
}

async function checkAndTriggerAlerts(log, logId) {
  const triggered = [];

  for (const rule of alertRulesCache) {
    if (matchRule(log, rule)) {
      const alert = {
        ruleId: rule.id,
        ruleName: rule.name,
        severity: rule.severity,
        logId: logId,
        log: {
          level: log.level,
          message: log.message,
          timestamp: log.timestamp,
          source: log.source,
          traceId: log.traceId
        },
        timestamp: log.timestamp,
        acknowledged: false
      };

      try {
        const result = await esClient.index({
          index: ALERTS_INDEX,
          document: alert
        });

        if (alertCountCache[rule.severity] !== undefined) {
          alertCountCache[rule.severity]++;
        }

        const alertWithId = {
          id: result._id,
          ...alert
        };

        triggered.push(alertWithId);

        broadcast({
          type: 'alert',
          data: alertWithId
        });

        broadcast({
          type: 'alert_stats',
          data: Object.entries(alertCountCache).map(([severity, count]) => ({ severity, count }))
        });

        console.log(`[ALERT] ${rule.severity.toUpperCase()}: ${rule.name} - ${log.message.substring(0, 80)}`);
      } catch (err) {
        console.error('Failed to create alert:', err);
      }
    }
  }

  return triggered;
}

function buildTraceTree(logs) {
  const sorted = [...logs].sort((a, b) => {
    const timeDiff = new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime();
    if (timeDiff !== 0) return timeDiff;
    if (a.parentSpanId === b.spanId) return 1;
    if (b.parentSpanId === a.spanId) return -1;
    return 0;
  });

  const map = new Map();
  const tree = [];

  sorted.forEach(log => {
    map.set(log.spanId, { ...log, children: [] });
  });

  sorted.forEach(log => {
    const node = map.get(log.spanId);
    if (log.parentSpanId && map.has(log.parentSpanId)) {
      map.get(log.parentSpanId).children.push(node);
    } else {
      tree.push(node);
    }
  });

  return tree;
}

function analyzeTrace(logs) {
  const hasError = logs.some(l => l.level === 'ERROR' || l.level === 'FATAL');
  const services = [...new Set(logs.map(l => l.source))];
  const firstLog = logs.reduce((min, l) => 
    new Date(l.timestamp).getTime() < new Date(min.timestamp).getTime() ? l : min
  , logs[0]);
  const lastLog = logs.reduce((max, l) => 
    new Date(l.timestamp).getTime() > new Date(max.timestamp).getTime() ? l : max
  , logs[0]);
  const durationMs = new Date(lastLog.timestamp).getTime() - new Date(firstLog.timestamp).getTime();

  return {
    status: hasError ? 'failed' : 'success',
    serviceCount: services.length,
    logCount: logs.length,
    startTime: firstLog.timestamp,
    endTime: lastLog.timestamp,
    durationMs,
    durationStr: durationMs > 0 ? `${durationMs}ms` : 'N/A',
    services,
    errorCount: logs.filter(l => l.level === 'ERROR' || l.level === 'FATAL').length,
    warnCount: logs.filter(l => l.level === 'WARN').length
  };
}

let esClient = null;

app.post('/api/logs', async (req, res) => {
  const { level, message, timestamp, source, traceId, spanId, parentSpanId } = req.body;
  
  if (!level || !message || !timestamp) {
    return res.status(400).json({ error: 'Missing required fields: level, message, timestamp' });
  }

  try {
    const result = await esClient.index({
      index: INDEX_NAME,
      document: {
        level,
        message,
        timestamp,
        source: source || null,
        traceId: traceId || null,
        spanId: spanId || null,
        parentSpanId: parentSpanId || null
      }
    });

    const log = {
      id: result._id,
      level,
      message,
      timestamp,
      source: source || null,
      traceId: traceId || null,
      spanId: spanId || null,
      parentSpanId: parentSpanId || null
    };

    if (statsCache[level] !== undefined) {
      statsCache[level]++;
    }

    broadcast({
      type: 'log',
      data: log
    });

    broadcast({
      type: 'stats',
      data: Object.entries(statsCache).map(([lvl, count]) => ({ level: lvl, count }))
    });

    const alerts = await checkAndTriggerAlerts(log, result._id);

    res.status(201).json({ 
      id: result._id,
      alerts: alerts.length
    });
  } catch (err) {
    console.error('Error inserting log:', err);
    res.status(500).json({ error: 'Failed to insert log' });
  }
});

app.get('/api/logs', async (req, res) => {
  const { level, keyword, traceId, limit = 100, offset = 0 } = req.query;
  
  const must = [];
  const filter = [];

  if (level) {
    filter.push({ term: { level } });
  }

  if (traceId) {
    filter.push({ term: { traceId } });
  }

  if (keyword) {
    must.push({
      match: { message: keyword }
    });
  }

  try {
    const result = await esClient.search({
      index: INDEX_NAME,
      from: parseInt(offset),
      size: parseInt(limit),
      query: {
        bool: {
          ...(must.length > 0 ? { must } : {}),
          ...(filter.length > 0 ? { filter } : {})
        }
      },
      sort: { timestamp: 'desc' }
    });

    const logs = result.hits.hits.map(hit => ({
      id: hit._id,
      ...hit._source
    }));

    res.json(logs);
  } catch (err) {
    console.error('Error querying logs:', err);
    res.status(500).json({ error: 'Failed to query logs' });
  }
});

app.get('/api/traces/:traceId', async (req, res) => {
  const { traceId } = req.params;

  try {
    const result = await esClient.search({
      index: INDEX_NAME,
      size: 1000,
      query: {
        term: { traceId }
      },
      sort: { timestamp: 'asc' }
    });

    const logs = result.hits.hits.map(hit => ({
      id: hit._id,
      ...hit._source
    }));

    if (logs.length === 0) {
      return res.status(404).json({ error: 'Trace not found' });
    }

    const analysis = analyzeTrace(logs);
    const tree = buildTraceTree(logs);

    res.json({
      traceId,
      analysis,
      logs,
      tree
    });
  } catch (err) {
    console.error('Error querying trace:', err);
    res.status(500).json({ error: 'Failed to query trace' });
  }
});

app.get('/api/traces', async (req, res) => {
  const { limit = 20, hasError } = req.query;

  try {
    const result = await esClient.search({
      index: INDEX_NAME,
      size: 0,
      query: hasError === 'true' ? {
        terms: { level: ['ERROR', 'FATAL'] }
      } : undefined,
      aggs: {
        traces: {
          terms: {
            field: 'traceId',
            size: parseInt(limit),
            order: { latest: 'desc' }
          },
          aggs: {
            logs: {
              top_hits: {
                size: 100,
                sort: { timestamp: 'asc' }
              }
            },
            latest: {
              max: { field: 'timestamp' }
            }
          }
        }
      }
    });

    const traces = result.aggregations.traces.buckets
      .filter(bucket => bucket.key)
      .map(bucket => {
        const traceLogs = bucket.logs.hits.hits.map(hit => ({
          id: hit._id,
          ...hit._source
        }));
        const analysis = analyzeTrace(traceLogs);
        
        return {
          traceId: bucket.key,
          logCount: bucket.doc_count,
          analysis
        };
      });

    res.json(traces);
  } catch (err) {
    console.error('Error querying traces:', err);
    res.status(500).json({ error: 'Failed to query traces' });
  }
});

app.get('/api/logs/stats', async (req, res) => {
  try {
    const result = await esClient.search({
      index: INDEX_NAME,
      size: 0,
      aggs: {
        by_level: {
          terms: {
            field: 'level',
            size: 10
          }
        }
      }
    });

    const stats = result.aggregations.by_level.buckets.map(bucket => ({
      level: bucket.key,
      count: bucket.doc_count
    }));

    res.json(stats);
  } catch (err) {
    console.error('Error getting stats:', err);
    res.status(500).json({ error: 'Failed to get stats' });
  }
});

app.get('/api/rules', async (req, res) => {
  try {
    res.json(alertRulesCache);
  } catch (err) {
    console.error('Error getting rules:', err);
    res.status(500).json({ error: 'Failed to get rules' });
  }
});

app.post('/api/rules', async (req, res) => {
  const { name, description, enabled, severity, conditions } = req.body;

  if (!name || !severity || !conditions) {
    return res.status(400).json({ error: 'Missing required fields: name, severity, conditions' });
  }

  try {
    const now = new Date().toISOString().slice(0, 19).replace('T', ' ');
    const newRule = {
      name,
      description: description || '',
      enabled: enabled !== undefined ? enabled : true,
      severity,
      conditions,
      createdAt: now,
      updatedAt: now
    };

    const result = await esClient.index({
      index: RULES_INDEX,
      document: newRule
    });

    const ruleWithId = {
      id: result._id,
      ...newRule
    };

    alertRulesCache.push(ruleWithId);

    broadcast({
      type: 'rules_updated',
      data: alertRulesCache
    });

    res.status(201).json(ruleWithId);
  } catch (err) {
    console.error('Error creating rule:', err);
    res.status(500).json({ error: 'Failed to create rule' });
  }
});

app.put('/api/rules/:id', async (req, res) => {
  const { id } = req.params;
  const { name, description, enabled, severity, conditions } = req.body;

  try {
    const existingRule = alertRulesCache.find(r => r.id === id || r._id === id);
    if (!existingRule) {
      return res.status(404).json({ error: 'Rule not found' });
    }

    const now = new Date().toISOString().slice(0, 19).replace('T', ' ');
    const updatedRule = {
      name: name !== undefined ? name : existingRule.name,
      description: description !== undefined ? description : existingRule.description,
      enabled: enabled !== undefined ? enabled : existingRule.enabled,
      severity: severity !== undefined ? severity : existingRule.severity,
      conditions: conditions !== undefined ? conditions : existingRule.conditions,
      createdAt: existingRule.createdAt,
      updatedAt: now
    };

    await esClient.update({
      index: RULES_INDEX,
      id: existingRule._id || id,
      doc: updatedRule
    });

    const cacheIndex = alertRulesCache.findIndex(r => r.id === id || r._id === id);
    if (cacheIndex !== -1) {
      alertRulesCache[cacheIndex] = {
        id: existingRule._id || id,
        _id: existingRule._id || id,
        ...updatedRule
      };
    }

    broadcast({
      type: 'rules_updated',
      data: alertRulesCache
    });

    res.json({ id: existingRule._id || id, ...updatedRule });
  } catch (err) {
    console.error('Error updating rule:', err);
    res.status(500).json({ error: 'Failed to update rule' });
  }
});

app.delete('/api/rules/:id', async (req, res) => {
  const { id } = req.params;

  try {
    const existingRule = alertRulesCache.find(r => r.id === id || r._id === id);
    if (!existingRule) {
      return res.status(404).json({ error: 'Rule not found' });
    }

    await esClient.delete({
      index: RULES_INDEX,
      id: existingRule._id || id
    });

    alertRulesCache = alertRulesCache.filter(r => !(r.id === id || r._id === id));

    broadcast({
      type: 'rules_updated',
      data: alertRulesCache
    });

    res.json({ success: true });
  } catch (err) {
    console.error('Error deleting rule:', err);
    res.status(500).json({ error: 'Failed to delete rule' });
  }
});

app.get('/api/alerts', async (req, res) => {
  const { severity, limit = 50, offset = 0 } = req.query;
  
  const filter = [];

  if (severity) {
    filter.push({ term: { severity } });
  }

  try {
    const result = await esClient.search({
      index: ALERTS_INDEX,
      from: parseInt(offset),
      size: parseInt(limit),
      query: {
        bool: {
          ...(filter.length > 0 ? { filter } : {})
        }
      },
      sort: { timestamp: 'desc' }
    });

    const alerts = result.hits.hits.map(hit => ({
      id: hit._id,
      ...hit._source
    }));

    res.json(alerts);
  } catch (err) {
    console.error('Error querying alerts:', err);
    res.status(500).json({ error: 'Failed to query alerts' });
  }
});

app.get('/api/alerts/stats', async (req, res) => {
  try {
    const result = await esClient.search({
      index: ALERTS_INDEX,
      size: 0,
      aggs: {
        by_severity: {
          terms: {
            field: 'severity',
            size: 10
          }
        }
      }
    });

    const stats = result.aggregations.by_severity.buckets.map(bucket => ({
      severity: bucket.key,
      count: bucket.doc_count
    }));

    res.json(stats);
  } catch (err) {
    console.error('Error getting alert stats:', err);
    res.status(500).json({ error: 'Failed to get alert stats' });
  }
});

app.put('/api/alerts/:id/acknowledge', async (req, res) => {
  const { id } = req.params;

  try {
    await esClient.update({
      index: ALERTS_INDEX,
      id,
      doc: { acknowledged: true }
    });

    res.json({ success: true, id });
  } catch (err) {
    console.error('Error acknowledging alert:', err);
    res.status(500).json({ error: 'Failed to acknowledge alert' });
  }
});

const startServer = async () => {
  try {
    console.log('Connecting to Elasticsearch...');
    esClient = createEsClient();
    
    await esClient.ping();
    console.log('Successfully connected to Elasticsearch.');
    
    console.log('Initializing indexes...');
    await initAllIndexes(esClient);
    
    console.log('Loading initial log stats...');
    await loadInitialStats(esClient);
    
    console.log('Loading alert rules...');
    await loadAlertRules(esClient);
    
    console.log('Loading alert stats...');
    await loadAlertStats(esClient);
    
    server.listen(PORT, () => {
      console.log(`Log collector server running on http://localhost:${PORT}`);
      console.log(`Elasticsearch: ${esConfig.node}`);
      console.log(`WebSocket: ws://localhost:${PORT}/ws`);
      console.log(`Indexes: ${INDEX_NAME}, ${RULES_INDEX}, ${ALERTS_INDEX}`);
      console.log(`Endpoints:`);
      console.log(`  POST /api/logs - Receive logs (with traceId/spanId)`);
      console.log(`  GET  /api/logs - Query logs (supports traceId filter)`);
      console.log(`  GET  /api/logs/stats - Get log stats`);
      console.log(`  GET  /api/traces - List recent traces`);
      console.log(`  GET  /api/traces/:traceId - Get trace details with tree`);
      console.log(`  GET  /api/rules - Get alert rules`);
      console.log(`  POST /api/rules - Create alert rule`);
      console.log(`  PUT  /api/rules/:id - Update alert rule`);
      console.log(`  DELETE /api/rules/:id - Delete alert rule`);
      console.log(`  GET  /api/alerts - Query alerts`);
      console.log(`  GET  /api/alerts/stats - Get alert stats`);
      console.log(`  PUT  /api/alerts/:id/acknowledge - Acknowledge alert`);
      console.log(`  WS   /ws - Real-time log stream, alerts & traces`);
    });
  } catch (err) {
    console.error('Failed to start server:', err.message);
    process.exit(1);
  }
};

startServer();
