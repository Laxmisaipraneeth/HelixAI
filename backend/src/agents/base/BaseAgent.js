import { v4 as uuidv4 } from 'uuid';
import logger from '../../utils/logger.js';
import { queryLLM, queryLLMStructured } from '../../config/langchain.js';
import { setAgentState, getAgentState, publishEvent } from '../../config/redis.js';
import { publishToAgent, broadcastMessage } from '../../config/rabbitmq.js';
import { AgentState, Message, Company } from '../../models/index.js';
import * as awsCloudService from '../../services/awsCloudService.js';
import { decrypt } from '../../utils/encryption.js';

/**
 * BaseAgent - Foundation class for all specialized agents
 * Provides common functionality: state management, messaging, memory, LLM integration
 */
class BaseAgent {
  constructor(name, orchestrator, companyId) {
    this.name = name;
    this.orchestrator = orchestrator;
    this.companyId = companyId;
    this.agentId = uuidv4();
    
    // Internal state
    this.state = {
      status: 'idle',
      lastAction: null,
      lastActionTime: null,
      memory: [],
      confidence: 0.5,
      tasksProcessed: 0,
      successfulTasks: 0,
      failedTasks: 0,
    };
    
    // Configuration
    this.config = {
      maxMemoryItems: 100,
      defaultTimeout: 30000,
      retryAttempts: 3,
      confidenceThreshold: 0.7,
    };

    // In-flight requestHelp() collaborations awaiting peer responses,
    // keyed by correlationId
    this._pendingCollaborations = new Map();
  }

  /**
   * Initialize the agent - called when agent starts.
   * Restore persisted state FIRST, then persist/broadcast once — so the
   * status written to Redis and pushed to the dashboard always reflects
   * the agent's real post-restore state, never a transient placeholder.
   */
  async initialize() {
    this.log('Initializing agent', 'info');

    // Load previous state from Redis if available
    const savedState = await getAgentState(this.getStateKey());
    if (savedState) {
      this.state = { ...this.state, ...savedState };
      this.log('Restored previous state', 'debug');
    }

    // A freshly initialized instance is idle regardless of how the previous
    // process died — any in-flight task died with it. Counters/memory persist.
    await this.updateState({ status: 'idle', currentTask: null });

    return this;
  }

  /**
   * Main processing method - MUST BE IMPLEMENTED BY SUBCLASSES
   * @param {Object} data - Input data to process
   * @returns {Promise<Object>} - Processing result
   */
  async process(data) {
    throw new Error(`process() must be implemented by ${this.name}`);
  }

  /**
   * Update agent state
   * @param {Object} updates - State updates to apply
   */
  async updateState(updates) {
    this.state = { ...this.state, ...updates, lastUpdated: Date.now() };
    
    // Persist to Redis
    await setAgentState(this.getStateKey(), this.state);
    
    // Emit state change event
    await publishEvent('agent:state', {
      agent: this.name,
      companyId: this.companyId,
      state: this.state,
    });
  }

  /**
   * Send message to another agent
   * @param {string} targetAgent - Target agent name
   * @param {Object} message - Message payload
   * @returns {Promise<string>} - Message ID
   */
  async sendMessage(targetAgent, message) {
    const msgData = {
      from: this.name,
      to: targetAgent,
      type: message.type || 'notification',
      payload: message,
      priority: message.priority || 3,
    };

    // Store message in database
    // TODO: this audit write and the queue publish below are two independent,
    // untransacted writes — if one succeeds and the other throws, the audit
    // trail and actual delivery disagree. Acceptable for now; revisit if the
    // Message collection is ever used for anything stronger than debugging.
    await Message.create({
      company: this.companyId,
      ...msgData,
      correlationId: message.correlationId || uuidv4(),
    });

    // Publish to the target agent's tenant-scoped queue
    const messageId = await publishToAgent(targetAgent, msgData, this.companyId);

    this.log(`Sent message to ${targetAgent}`, 'debug', { messageId });
    return messageId;
  }

  /**
   * Handle an inbound message delivered from this agent's RabbitMQ queue.
   * Dispatch by type:
   *  - collaboration / collaboration-request → run process() and reply to the sender
   *  - collaboration-response               → record the reply in memory
   *  - request / notification / task / *    → run process()
   * Hop-tracking and dead-lettering are handled by the queue consumer, so this
   * method just routes the work; a throw here causes the message to be dead-lettered.
   * @param {Object} message - The received message envelope { from, type, payload, ... }
   */
  async handleMessage(message) {
    const { from, type = 'notification', payload: envelope = {}, id } = message;
    this.log(`Received '${type}' message from ${from || 'unknown'}`, 'info', { messageId: id });

    if (type === 'collaboration' || type === 'collaboration-request') {
      const query = envelope.query || envelope.payload || envelope;
      const result = await this.process({
        action: query.action || 'process',
        data: query.data || query,
      });
      const replyTo = envelope.replyTo || from;
      if (replyTo && this.orchestrator) {
        await this.orchestrator.routeMessage(this.name, replyTo, {
          type: 'collaboration-response',
          correlationId: envelope.correlationId,
          result,
        });
      }
      return result;
    }

    if (type === 'collaboration-response') {
      // Replies routed via orchestrator.routeMessage() carry correlationId and
      // result at the top level of the message; sendMessage()-wrapped ones nest
      // them under payload. Accept both shapes.
      const correlationId = envelope.correlationId ?? message.correlationId;
      const result = envelope.result ?? message.result;

      // Resolve the pending requestHelp() waiting on this correlationId, if any
      const pending = this._pendingCollaborations.get(correlationId);
      if (pending) {
        pending.responses.push({ from, result });
        if (pending.responses.length >= pending.expected) {
          clearTimeout(pending.timer);
          this._pendingCollaborations.delete(correlationId);
          pending.resolve(pending.responses);
        }
      }

      await this.storeMemory({
        type: 'collaboration-response',
        context: { from, correlationId },
        outcome: 'received',
        importance: 0.6,
      });
      return null;
    }

    // request / notification / task / default. Agents nest the real instruction
    // under a `payload` key inside the message payload; fall back to the envelope.
    const work = envelope.payload || envelope;
    return this.process({
      action: work.action || 'process',
      data: work.data || work,
    });
  }

  /**
   * Broadcast message to all agents
   * @param {Object} message - Message payload
   */
  async broadcast(message) {
    const msgData = {
      from: this.name,
      type: 'broadcast',
      payload: message,
      priority: message.priority || 2,
    };

    await broadcastMessage(msgData, this.companyId);
    this.log('Broadcasted message to all agents', 'debug');
  }

  /**
   * Request help from multiple agents and wait for their responses.
   * Responses arrive asynchronously as 'collaboration-response' messages and
   * are matched back to this call by correlationId. Resolves when every
   * queried agent replied, or on timeout with whatever arrived by then.
   * @param {string[]} agentNames - List of agent names to query
   * @param {Object} query - Query to send
   * @param {number} [timeoutMs] - Max wait (defaults to config.defaultTimeout)
   * @returns {Promise<{correlationId: string, responses: Array<{from, result}>}>}
   */
  async requestHelp(agentNames, query, timeoutMs = this.config.defaultTimeout) {
    this.log(`Requesting help from: ${agentNames.join(', ')}`, 'info');

    const correlationId = uuidv4();

    const responsesPromise = new Promise((resolve) => {
      const pending = {
        responses: [],
        expected: agentNames.length,
        resolve,
        timer: setTimeout(() => {
          // Timeout: resolve with partial responses rather than hanging forever
          this._pendingCollaborations.delete(correlationId);
          this.log(`Collaboration ${correlationId} timed out with ${pending.responses.length}/${pending.expected} responses`, 'warn');
          resolve(pending.responses);
        }, timeoutMs),
      };
      this._pendingCollaborations.set(correlationId, pending);
    });

    await Promise.all(agentNames.map(agent =>
      this.sendMessage(agent, {
        type: 'collaboration',
        query,
        correlationId,
        replyTo: this.name,
      })
    ));

    const responses = await responsesPromise;

    await this.storeMemory({
      type: 'collaboration',
      context: { correlationId, agents: agentNames, responsesReceived: responses.length },
      outcome: responses.length >= agentNames.length ? 'complete' : 'partial',
      importance: 0.6,
    });

    return { correlationId, responses };
  }

  /**
   * Store memory of an event for future reference
   * @param {Object} event - Event to remember
   */
  async storeMemory(event) {
    const memory = {
      timestamp: Date.now(),
      event: event.type,
      context: event.context,
      outcome: event.outcome,
      importance: event.importance || 0.5,
    };

    this.state.memory.unshift(memory);

    // Limit memory size: evict the single lowest-importance entry (oldest wins
    // ties) WITHOUT re-sorting, so the array stays newest-first — code reading
    // state.memory[0] as "most recent" keeps working past the cap.
    while (this.state.memory.length > this.config.maxMemoryItems) {
      let evictIdx = 0;
      for (let i = 1; i < this.state.memory.length; i++) {
        if (this.state.memory[i].importance <= this.state.memory[evictIdx].importance) {
          evictIdx = i;
        }
      }
      this.state.memory.splice(evictIdx, 1);
    }

    await this.updateState({ memory: this.state.memory });

    // Persist to MongoDB AgentState collection
    try {
      await AgentState.findOneAndUpdate(
        { company: this.companyId, agentName: this.name },
        {
          $push: {
            memory: {
              $each: [memory],
              $position: 0,
              $slice: 100,
            },
          },
          $set: { confidence: this.state.confidence },
        }
      );
    } catch (err) {
      this.log(`Failed to persist memory to MongoDB: ${err.message}`, 'warn');
    }
  }

  /**
   * Query LLM with context from this agent
   * @param {string} prompt - User prompt
   * @param {Object} context - Additional context
   * @returns {Promise<string>} - LLM response
   */
  async queryLLM(prompt, context = {}) {
    const systemPrompt = this.getSystemPrompt();
    const contextStr = JSON.stringify(context, null, 2);
    
    const fullPrompt = `
Context:
${contextStr}

Request:
${prompt}
    `.trim();

    try {
      // Retry transient LLM failures (rate limits, network blips) with backoff
      const response = await this.retry(() => queryLLM(systemPrompt, fullPrompt, { companyId: this.companyId }), 2);
      return response;
    } catch (error) {
      this.log(`LLM query failed: ${error.message}`, 'error');
      throw error;
    }
  }

  /**
   * Query LLM for a schema-conformant JSON response - no manual parsing needed
   * @param {string} prompt - User prompt
   * @param {Object} context - Additional context
   * @param {Object} schema - JSON Schema describing the expected response shape
   * @returns {Promise<Object>} - Parsed, schema-conformant response
   */
  async queryLLMStructured(prompt, context = {}, schema) {
    const systemPrompt = this.getSystemPrompt();
    const contextStr = JSON.stringify(context, null, 2);

    const fullPrompt = `
Context:
${contextStr}

Request:
${prompt}
    `.trim();

    try {
      // Retry transient LLM failures (rate limits, network blips) with backoff
      const response = await this.retry(() => queryLLMStructured(systemPrompt, fullPrompt, schema, { companyId: this.companyId }), 2);
      return response;
    } catch (error) {
      this.log(`Structured LLM query failed: ${error.message}`, 'error');
      throw error;
    }
  }

  /**
   * Get system prompt for LLM - can be overridden by subclasses
   */
  getSystemPrompt() {
    return `You are ${this.name}, an AI agent specialized in cloud infrastructure management. 
Analyze the provided data and context to give accurate, actionable insights.
Be concise and focus on the most important findings.
Format your response as JSON when appropriate.`;
  }

  /**
   * Log message with agent context
   */
  log(message, level = 'info', metadata = {}) {
    logger[level](`[${this.name}] ${message}`, {
      agentId: this.agentId,
      companyId: this.companyId,
      ...metadata,
    });
  }

  /**
   * Execute action with error handling and state management
   */
  async executeWithTracking(actionName, actionFn) {
    const startTime = Date.now();
    
    try {
      await this.updateState({ 
        status: 'working',
        currentTask: actionName,
      });

      const result = await actionFn();

      const duration = Date.now() - startTime;
      this.state.tasksProcessed++;
      this.state.successfulTasks++;

      await this.updateState({
        status: 'idle',
        lastAction: actionName,
        lastActionTime: Date.now(),
        currentTask: null,
        confidence: this._updatedConfidence(true),
      });

      await this.storeMemory({
        type: actionName,
        context: { duration },
        outcome: 'success',
        importance: 0.5,
      });

      return result;
    } catch (error) {
      this.state.failedTasks++;
      
      await this.updateState({
        status: 'error',
        lastError: { message: error.message, timestamp: Date.now() },
        confidence: this._updatedConfidence(false),
      });

      await this.storeMemory({
        type: actionName,
        context: { error: error.message },
        outcome: 'failure',
        importance: 0.8,
      });

      throw error;
    }
  }

  /**
   * Get unique state key for this agent instance
   */
  getStateKey() {
    return `${this.companyId}:${this.name}`;
  }

  /**
   * Running self-assessment: exponential moving average of task outcomes.
   * Each completed task nudges confidence toward 1 (success) or 0 (failure);
   * 0.9/0.1 weighting ≈ the last ~10 tasks dominate. Persisted via updateState
   * so it survives restarts and reflects the agent's actual track record.
   */
  _updatedConfidence(success) {
    const prev = typeof this.state.confidence === 'number' ? this.state.confidence : 0.5;
    const next = 0.9 * prev + 0.1 * (success ? 1 : 0);
    return Math.min(1, Math.max(0, next));
  }

  /**
   * Calculate confidence based on various factors
   */
  calculateConfidence(factors) {
    const weights = {
      dataQuality: 0.3,
      historicalAccuracy: 0.25,
      modelConfidence: 0.25,
      corroboration: 0.2,
    };

    let confidence = 0;
    for (const [factor, weight] of Object.entries(weights)) {
      if (factors[factor] !== undefined) {
        confidence += factors[factor] * weight;
      }
    }

    return Math.min(1, Math.max(0, confidence));
  }

  /**
   * Retry logic with exponential backoff
   */
  async retry(fn, maxRetries = this.config.retryAttempts) {
    let lastError;

    for (let i = 0; i < maxRetries; i++) {
      try {
        return await fn();
      } catch (error) {
        lastError = error;
        // No point sleeping after the final attempt — just throw
        if (i < maxRetries - 1) {
          const delay = Math.pow(2, i) * 1000;
          this.log(`Retry ${i + 1}/${maxRetries} after ${delay}ms`, 'warn');
          await new Promise(resolve => setTimeout(resolve, delay));
        }
      }
    }

    throw lastError;
  }

  /**
   * Get decrypted AWS credentials for this company (cached for 5 min)
   * @returns {Promise<Object|null>} { accessKeyId, secretAccessKey, region }
   */
  async getAwsCredentials() {
    // Cache check
    if (this._awsCreds && Date.now() - this._awsCredsAt < 300000) {
      return this._awsCreds;
    }
    try {
      const company = await Company.findById(this.companyId);
      if (!company?.awsCredentials?.isConfigured) return null;
      const creds = company.getAwsCredentials();
      this._awsCreds = creds;
      this._awsCredsAt = Date.now();
      return creds;
    } catch (err) {
      this.log(`Failed to load AWS credentials: ${err.message}`, 'warn');
      return null;
    }
  }

  /**
   * Access the awsCloudService module (convenience accessor)
   * Usage: const instances = await this.aws().getEC2Instances(creds);
   */
  aws() {
    return awsCloudService;
  }

  /**
   * Get current agent status
   */
  getStatus() {
    return {
      name: this.name,
      agentId: this.agentId,
      companyId: this.companyId,
      state: this.state,
      config: this.config,
    };
  }
}

export default BaseAgent;
