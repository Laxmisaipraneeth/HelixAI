import cron from 'node-cron';
import logger from '../utils/logger.js';
import { Workflow } from '../models/index.js';
import { getOrchestrator } from '../orchestrator/AgentOrchestrator.js';

/**
 * Cron scheduler for periodic ("scheduled"-trigger) workflows.
 *
 * This is what turns HelixAI from purely on-demand into an autonomous monitor:
 * any workflow whose trigger.type === 'scheduled' with a valid cron expression is
 * registered here and fires on its own, invoking the tenant's orchestrator.
 *
 * NOTE (deliberate scope): this is an in-process scheduler. It is correct for a
 * single backend instance. Running multiple backend replicas would fire each job
 * once per replica — the production fix is a distributed job runner (e.g. BullMQ
 * repeatable jobs backed by the Redis we already run) so exactly one worker owns
 * each tick. Kept simple on purpose for this project.
 */

// workflowId (string) -> node-cron ScheduledTask
const scheduledJobs = new Map();

/**
 * Register (or re-register) a single workflow's cron job.
 * @param {Object} workflow - a Workflow mongoose document
 * @returns {boolean} true if a job was scheduled
 */
export const scheduleWorkflow = (workflow) => {
  const expression = workflow?.trigger?.schedule;

  if (workflow?.trigger?.type !== 'scheduled' || !expression) return false;

  if (!cron.validate(expression)) {
    logger.warn(`[Scheduler] Invalid cron for workflow "${workflow.name}": ${expression}`);
    return false;
  }

  const id = workflow._id.toString();
  const companyId = workflow.company.toString();

  // Replace any existing job for this workflow so updates take effect immediately.
  unscheduleWorkflow(id);

  const task = cron.schedule(expression, async () => {
    try {
      logger.info(`[Scheduler] Triggering scheduled workflow "${workflow.name}" (${id})`);
      const orchestrator = await getOrchestrator(companyId);
      await orchestrator.executeWorkflow(id, {}, { type: 'scheduled', schedule: expression });
    } catch (err) {
      logger.error(`[Scheduler] Scheduled workflow "${workflow.name}" failed: ${err.message}`);
    }
  });

  scheduledJobs.set(id, task);
  logger.info(`[Scheduler] Scheduled workflow "${workflow.name}" with cron "${expression}"`);
  return true;
};

/**
 * Stop and remove a workflow's cron job (e.g. on update to non-scheduled, or delete).
 * @param {string} workflowId
 * @returns {boolean} true if a job was removed
 */
export const unscheduleWorkflow = (workflowId) => {
  const id = workflowId.toString();
  const task = scheduledJobs.get(id);
  if (!task) return false;
  task.stop();
  scheduledJobs.delete(id);
  logger.info(`[Scheduler] Unscheduled workflow ${id}`);
  return true;
};

/**
 * Load all active, scheduled workflows across all tenants and register their jobs.
 * Called once at server boot (after the DB connection is established).
 */
export const initializeScheduler = async () => {
  try {
    const workflows = await Workflow.find({ isActive: true, 'trigger.type': 'scheduled' });
    let count = 0;
    for (const workflow of workflows) {
      if (scheduleWorkflow(workflow)) count++;
    }
    logger.info(`[Scheduler] Initialized — ${count} scheduled workflow(s) active.`);
  } catch (err) {
    logger.error(`[Scheduler] Initialization failed: ${err.message}`);
  }
};

/** Currently registered workflow ids (useful for diagnostics/tests). */
export const getScheduledJobIds = () => Array.from(scheduledJobs.keys());
