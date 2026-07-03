import amqplib from 'amqplib';
import { AsyncLocalStorage } from 'node:async_hooks';
import logger from '../utils/logger.js';
import { v4 as uuidv4 } from 'uuid';

let connection = null;
let channel = null;

export const EXCHANGE_NAME = 'helix_agents';
export const DLX_NAME = 'helix_agents.dlx';   // dead-letter exchange
const DLQ_NAME = 'helix_dlq';                  // dead-letter queue
const MAX_HOPS = 5;                            // loop breaker for inter-agent chains

// Tracks message-chain depth across async calls so publishToAgent can auto-increment
// "hops" without every caller threading it through by hand. Set by the consumer for
// the duration of a message handler; read by any publish made during that handler.
const hopContext = new AsyncLocalStorage();
export const QUEUES = {
  LOG_INTELLIGENCE: 'log_intelligence_queue',
  CRASH_DIAGNOSTIC: 'crash_diagnostic_queue',
  RESOURCE_OPTIMIZATION: 'resource_optimization_queue',
  ANOMALY_DETECTION: 'anomaly_detection_queue',
  RECOVERY: 'recovery_queue',
  RECOMMENDATION: 'recommendation_queue',
  COST_OPTIMIZATION: 'cost_optimization_queue',
  ORCHESTRATOR: 'orchestrator_queue',
};

export const connectRabbitMQ = async () => {
  try {
    connection = await amqplib.connect(process.env.RABBITMQ_URL || 'amqp://localhost');
    channel = await connection.createChannel();

    // Main topic exchange for agent routing
    await channel.assertExchange(EXCHANGE_NAME, 'topic', { durable: true });

    // Dead-letter exchange + queue: messages that fail processing (or exceed the
    // hop limit) are routed here instead of being requeued forever (poison-message safe).
    await channel.assertExchange(DLX_NAME, 'fanout', { durable: true });
    await channel.assertQueue(DLQ_NAME, { durable: true });
    await channel.bindQueue(DLQ_NAME, DLX_NAME, '');

    // Create queues for each agent
    for (const [name, queueName] of Object.entries(QUEUES)) {
      await channel.assertQueue(queueName, { durable: true });
      // Bind queue to exchange with routing key
      await channel.bindQueue(queueName, EXCHANGE_NAME, queueName);
      await channel.bindQueue(queueName, EXCHANGE_NAME, 'broadcast');
    }

    logger.info('RabbitMQ Connected and queues configured');

    connection.on('error', (err) => {
      logger.error('RabbitMQ connection error:', err);
    });

    connection.on('close', () => {
      logger.warn('RabbitMQ connection closed. Attempting to reconnect...');
      setTimeout(connectRabbitMQ, 5000);
    });

    return { connection, channel };
  } catch (error) {
    logger.error('Error connecting to RabbitMQ:', error.message);
    // Don't exit - RabbitMQ is optional for basic functionality
    return null;
  }
};

export const getChannel = () => channel;

// ── Queue helpers ───────────────────────────────────────────────────────────

/**
 * Resolve the queue name for an agent. With a companyId the queue is tenant-scoped
 * (e.g. "recovery_queue.<companyId>"), so one company's messages can never be
 * delivered to another company's agent consumer (RabbitMQ round-robins consumers
 * on a shared queue, which would otherwise leak across tenants).
 */
export const resolveQueueName = (agentName, companyId = null) => {
  const base = QUEUES[agentName.toUpperCase().replace(/ /g, '_')];
  if (!base) return null;
  return companyId ? `${base}.${companyId}` : base;
};

// Assert + bind a tenant-scoped agent queue on demand (companyIds aren't known at
// connect time). Attaches the dead-letter exchange so failed messages are captured.
const ensureAgentQueue = async (queueName, companyId) => {
  await channel.assertQueue(queueName, {
    durable: true,
    arguments: { 'x-dead-letter-exchange': DLX_NAME },
  });
  await channel.bindQueue(queueName, EXCHANGE_NAME, queueName);
  if (companyId) {
    await channel.bindQueue(queueName, EXCHANGE_NAME, `broadcast.${companyId}`);
  }
};

// Publish a message to a specific agent's (tenant-scoped) queue.
export const publishToAgent = async (targetAgent, message, companyId = null) => {
  if (!channel) {
    logger.warn('RabbitMQ channel not available, skipping message');
    return null;
  }

  const queueName = resolveQueueName(targetAgent, companyId);
  if (!queueName) {
    logger.error(`Unknown agent: ${targetAgent}`);
    return null;
  }

  if (companyId) await ensureAgentQueue(queueName, companyId);

  const parentHops = hopContext.getStore()?.hops ?? 0;
  const msgWithId = {
    id: uuidv4(),
    timestamp: Date.now(),
    companyId,
    ...message,
    hops: parentHops + 1,
  };

  channel.publish(EXCHANGE_NAME, queueName, Buffer.from(JSON.stringify(msgWithId)), {
    persistent: true,
  });

  logger.debug(`Message published to ${queueName}: ${msgWithId.id} (hop ${msgWithId.hops})`);
  return msgWithId.id;
};

// Broadcast a message to all of a company's agents (or globally if no companyId).
export const broadcastMessage = async (message, companyId = null) => {
  if (!channel) {
    logger.warn('RabbitMQ channel not available, skipping broadcast');
    return null;
  }

  const parentHops = hopContext.getStore()?.hops ?? 0;
  const msgWithId = {
    id: uuidv4(),
    timestamp: Date.now(),
    companyId,
    ...message,
    hops: parentHops + 1,
  };

  const routingKey = companyId ? `broadcast.${companyId}` : 'broadcast';
  channel.publish(EXCHANGE_NAME, routingKey, Buffer.from(JSON.stringify(msgWithId)), {
    persistent: true,
  });

  logger.debug(`Broadcast message sent: ${msgWithId.id}`);
  return msgWithId.id;
};

// Subscribe to an agent's queue and run `callback` for each message.
// The callback executes inside a hop-tracking async context, so any inter-agent
// sends it makes inherit an incremented hop count. Messages past MAX_HOPS are
// dropped and failures are dead-lettered — both prevent infinite agent loops.
export const subscribeToQueue = async (agentName, callback, companyId = null) => {
  if (!channel) {
    logger.warn('RabbitMQ channel not available');
    return null;
  }

  const queueName = resolveQueueName(agentName, companyId);
  if (!queueName) {
    logger.error(`Unknown agent: ${agentName}`);
    return null;
  }

  if (companyId) await ensureAgentQueue(queueName, companyId);

  await channel.consume(queueName, async (msg) => {
    if (!msg) return;

    let content;
    try {
      content = JSON.parse(msg.content.toString());
    } catch (parseErr) {
      logger.error(`Malformed message in ${queueName}, dead-lettering: ${parseErr.message}`);
      channel.nack(msg, false, false); // → dead-letter
      return;
    }

    if ((content.hops ?? 0) > MAX_HOPS) {
      logger.warn(`Dropping message ${content.id} in ${queueName}: exceeded MAX_HOPS (${MAX_HOPS})`);
      channel.ack(msg); // loop breaker — acknowledge so it leaves the queue
      return;
    }

    try {
      await hopContext.run({ hops: content.hops ?? 0 }, () => callback(content));
      channel.ack(msg);
    } catch (error) {
      logger.error(`Error processing message in ${queueName}, dead-lettering: ${error.message}`);
      channel.nack(msg, false, false); // no requeue → dead-letter (poison-message safe)
    }
  });

  logger.info(`Subscribed to queue: ${queueName}`);
};