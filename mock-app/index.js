const axios = require('axios');

const COLLECTOR_URL = 'http://localhost:3000/api/logs';
const INTERVAL_MS = 3000;

const LOG_LEVELS = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];

const SOURCES = [
  'user-service',
  'order-service',
  'payment-service',
  'notification-service',
  'api-gateway'
];

const SERVICE_CALL_FLOWS = {
  'api-gateway': ['user-service', 'order-service'],
  'user-service': ['api-gateway'],
  'order-service': ['api-gateway', 'payment-service', 'notification-service'],
  'payment-service': ['order-service'],
  'notification-service': ['order-service']
};

const TRACE_SCENARIOS = [
  {
    name: '用户登录流程',
    steps: [
      { source: 'api-gateway', level: 'INFO', message: '收到用户登录请求' },
      { source: 'user-service', level: 'DEBUG', message: '验证用户凭证' },
      { source: 'user-service', level: 'INFO', message: '用户认证成功' },
      { source: 'api-gateway', level: 'INFO', message: '登录请求完成' }
    ]
  },
  {
    name: '订单创建流程',
    steps: [
      { source: 'api-gateway', level: 'INFO', message: '收到创建订单请求' },
      { source: 'order-service', level: 'DEBUG', message: '创建订单记录' },
      { source: 'order-service', level: 'INFO', message: '订单创建成功' },
      { source: 'payment-service', level: 'INFO', message: '开始处理支付' },
      { source: 'payment-service', level: 'DEBUG', message: '调用支付网关' },
      { source: 'payment-service', level: 'INFO', message: '支付成功' },
      { source: 'notification-service', level: 'INFO', message: '发送订单确认邮件' },
      { source: 'api-gateway', level: 'INFO', message: '订单流程完成' }
    ]
  },
  {
    name: '支付失败流程',
    steps: [
      { source: 'api-gateway', level: 'INFO', message: '收到支付请求' },
      { source: 'payment-service', level: 'DEBUG', message: '验证支付信息' },
      { source: 'payment-service', level: 'WARN', message: '支付网关响应延迟' },
      { source: 'payment-service', level: 'ERROR', message: '支付失败：余额不足' },
      { source: 'order-service', level: 'WARN', message: '订单支付失败，标记为待支付' },
      { source: 'notification-service', level: 'INFO', message: '发送支付失败通知' }
    ]
  },
  {
    name: '数据库错误流程',
    steps: [
      { source: 'api-gateway', level: 'INFO', message: '收到查询请求' },
      { source: 'user-service', level: 'DEBUG', message: '执行数据库查询' },
      { source: 'user-service', level: 'ERROR', message: '数据库连接失败：Connection refused' },
      { source: 'user-service', level: 'FATAL', message: '关键服务不可用' },
      { source: 'api-gateway', level: 'ERROR', message: '上游服务返回 500 错误' }
    ]
  },
  {
    name: '简单查询流程',
    steps: [
      { source: 'api-gateway', level: 'INFO', message: '收到 GET /api/users 请求' },
      { source: 'user-service', level: 'DEBUG', message: '查询用户列表' },
      { source: 'user-service', level: 'INFO', message: '返回 50 条用户记录' },
      { source: 'api-gateway', level: 'DEBUG', message: '请求耗时 45ms' }
    ]
  }
];

function generateId() {
  return 'trace_' + Math.random().toString(36).substring(2, 15) + Date.now().toString(36);
}

function generateSpanId() {
  return 'span_' + Math.random().toString(36).substring(2, 12);
}

function getRandomItem(arr) {
  return arr[Math.floor(Math.random() * arr.length)];
}

function generateRandomIP() {
  return `${Math.floor(Math.random() * 256)}.${Math.floor(Math.random() * 256)}.${Math.floor(Math.random() * 256)}.${Math.floor(Math.random() * 256)}`;
}

function generateLogMessage(template) {
  const replacements = {
    '{user}': ['alice', 'bob', 'charlie', 'dave', 'eve'][Math.floor(Math.random() * 5)],
    '{ip}': generateRandomIP(),
    '{orderId}': Math.floor(Math.random() * 100000),
    '{amount}': (Math.random() * 1000).toFixed(2),
    '{email}': ['user1@example.com', 'user2@example.com', 'admin@example.com'][Math.floor(Math.random() * 3)],
    '{duration}': Math.floor(Math.random() * 2000),
    '{time}': new Date().toISOString(),
    '{count}': Math.floor(Math.random() * 1000),
    '{percent}': Math.floor(Math.random() * 30) + 70,
    '{endpoint}': ['/api/orders', '/api/users', '/api/payments', '/api/notifications'][Math.floor(Math.random() * 4)],
    '{clientId}': ['client_001', 'client_002', 'client_003'][Math.floor(Math.random() * 3)],
    '{days}': Math.floor(Math.random() * 30) + 1,
    '{message}': ['Connection refused', 'Timeout', 'Invalid credentials', 'Server not responding'][Math.floor(Math.random() * 4)],
    '{reason}': ['Insufficient funds', 'Card declined', 'Invalid card', 'Network error'][Math.floor(Math.random() * 4)],
    '{error}': ['NullPointerException', 'ValueError', 'TypeError', 'IndexOutOfBounds'][Math.floor(Math.random() * 4)],
    '{client}': ['mobile_app', 'web_app', 'third_party'][Math.floor(Math.random() * 3)],
    '{filename}': ['upload.pdf', 'image.jpg', 'document.docx'][Math.floor(Math.random() * 3)]
  };

  return Object.keys(replacements).reduce((msg, key) => {
    return msg.replace(new RegExp(key, 'g'), replacements[key]);
  }, template);
}

function generateRandomLog() {
  const rand = Math.random();
  let level;
  if (rand < 0.1) level = 'DEBUG';
  else if (rand < 0.5) level = 'INFO';
  else if (rand < 0.7) level = 'WARN';
  else if (rand < 0.9) level = 'ERROR';
  else level = 'FATAL';

  const templates = {
    DEBUG: [
      'User authentication token verified successfully',
      'Database connection pool initialized with 10 connections',
      'Cache key:session_123 not found, falling back to DB',
      'Request path: /api/users, method: GET',
      'Config loaded from environment variables'
    ],
    INFO: [
      'User {user} logged in successfully from IP {ip}',
      'New order #{orderId} created with total ${amount}',
      'Payment processed successfully for order #{orderId}',
      'Email notification sent to {email}',
      'API request completed in {duration}ms',
      'System health check passed',
      'Database backup completed at {time}',
      'Cache updated with {count} records'
    ],
    WARN: [
      'High memory usage detected: {percent}%',
      'Request timeout for endpoint {endpoint}',
      'Rate limit approaching for client {clientId}',
      'Database query took {duration}ms (exceeds threshold)',
      'SSL certificate will expire in {days} days',
      'Temporary network latency detected'
    ],
    ERROR: [
      'Failed to connect to database: {message}',
      'Payment processing failed: {reason}',
      'User authentication failed for user {user}',
      'Internal server error: {error}',
      'API rate limit exceeded for {client}',
      'File upload failed: {filename}'
    ],
    FATAL: [
      'Critical system failure: database connection lost',
      'Out of memory error - service restart required',
      'Security breach detected - access from suspicious IP',
      'Disk space critically low: {percent}% remaining',
      'Service crash detected, emergency restart initiated'
    ]
  };

  const template = getRandomItem(templates[level]);
  return {
    level,
    message: generateLogMessage(template),
    source: getRandomItem(SOURCES)
  };
}

let activeTraces = [];

function startNewTrace() {
  const scenario = getRandomItem(TRACE_SCENARIOS);
  const traceId = generateId();
  
  return {
    traceId,
    scenario,
    currentStep: 0,
    spanStack: []
  };
}

function generateLog() {
  if (activeTraces.length === 0 || Math.random() < 0.3) {
    activeTraces.push(startNewTrace());
  }

  const trace = getRandomItem(activeTraces);
  const steps = trace.scenario.steps;
  
  if (trace.currentStep >= steps.length) {
    activeTraces = activeTraces.filter(t => t !== trace);
    return generateLog();
  }

  const step = steps[trace.currentStep];
  const spanId = generateSpanId();
  const parentSpanId = trace.spanStack.length > 0 
    ? trace.spanStack[trace.spanStack.length - 1] 
    : null;

  trace.spanStack.push(spanId);
  trace.currentStep++;

  if (trace.currentStep >= steps.length) {
    activeTraces = activeTraces.filter(t => t !== trace);
  }

  const timestamp = new Date().toISOString().slice(0, 19).replace('T', ' ');

  return {
    level: step.level,
    message: step.message,
    timestamp,
    source: step.source,
    traceId: trace.traceId,
    spanId,
    parentSpanId
  };
}

async function sendLog(log) {
  try {
    await axios.post(COLLECTOR_URL, log);
    const traceInfo = log.traceId ? `[trace:${log.traceId.substring(0, 10)}...]` : '[no-trace]';
    console.log(`[${log.timestamp}] ${log.level} [${log.source}] ${traceInfo} ${log.message}`);
  } catch (err) {
    console.error('Failed to send log:', err.message);
  }
}

function startSendingLogs() {
  console.log('Starting mock log sender with distributed tracing...');
  console.log(`Sending logs to: ${COLLECTOR_URL}`);
  console.log(`Interval: ${INTERVAL_MS}ms`);
  console.log('Each log includes: traceId, spanId, parentSpanId\n');

  setInterval(() => {
    const log = generateLog();
    sendLog(log);
  }, INTERVAL_MS);
}

startSendingLogs();
