import nodemailer from 'nodemailer';
import { User } from '../models/index.js';
import logger from '../utils/logger.js';

let transporter = null;

const boolFromEnv = (value, defaultValue = false) => {
  if (value === undefined) return defaultValue;
  return ['1', 'true', 'yes'].includes(String(value).toLowerCase());
};

const getFrontendUrl = () => (process.env.FRONTEND_URL || 'http://localhost:5173').replace(/\/$/, '');

const escapeHtml = (value = '') => String(value)
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;')
  .replace(/'/g, '&#39;');

export const isEmailConfigured = () => Boolean(process.env.SMTP_HOST && (process.env.SMTP_FROM || process.env.SMTP_USER));

const getTransporter = () => {
  if (!isEmailConfigured()) return null;
  if (transporter) return transporter;

  const port = parseInt(process.env.SMTP_PORT || '587', 10);
  const auth = process.env.SMTP_USER && process.env.SMTP_PASS
    ? { user: process.env.SMTP_USER, pass: process.env.SMTP_PASS }
    : undefined;
  const timeout = parseInt(process.env.SMTP_TIMEOUT_MS || '10000', 10);

  transporter = nodemailer.createTransport({
    host: process.env.SMTP_HOST,
    port,
    secure: boolFromEnv(process.env.SMTP_SECURE, port === 465),
    auth,
    connectionTimeout: timeout,
    greetingTimeout: timeout,
    socketTimeout: timeout,
  });

  return transporter;
};

const getApprovalRecipients = async (companyId) => {
  return User.find({
    company: companyId,
    isActive: true,
    'preferences.notifications.email': { $ne: false },
    $or: [
      { role: 'admin' },
      { permissions: 'manage_agents' },
    ],
  })
    .select('email firstName lastName')
    .lean();
};

const buildPendingActionEmail = (action) => {
  const target = action.recommendedAction?.target || {};
  const actionUrl = `${getFrontendUrl()}/action-center`;
  const subject = `[HelixAI] Approval required: ${action.recommendedAction?.type || 'recovery action'}`;
  const dryRunStatus = action.dryRunResult?.success === undefined
    ? 'Completed'
    : action.dryRunResult.success ? 'Passed' : 'Failed';

  const text = [
    'A high-risk HelixAI recovery action is waiting for human approval.',
    '',
    `Action ID: ${action.actionId}`,
    `Agent: ${action.agentName}`,
    `Action: ${action.recommendedAction?.type || 'Unknown'}`,
    `Target: ${target.resourceName || target.resourceId || 'Unknown target'}`,
    `Risk: ${action.riskLevel}`,
    `Dry run: ${dryRunStatus}`,
    '',
    `Reasoning: ${action.reasoning}`,
    '',
    `Review it in Action Center: ${actionUrl}`,
  ].join('\n');

  const html = `
    <div style="font-family:Arial,sans-serif;line-height:1.5;color:#111827">
      <h2 style="margin:0 0 12px">HelixAI approval required</h2>
      <p>A high-risk recovery action is waiting for human approval.</p>
      <table style="border-collapse:collapse;margin:16px 0">
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Action ID</td><td>${escapeHtml(action.actionId)}</td></tr>
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Agent</td><td>${escapeHtml(action.agentName)}</td></tr>
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Action</td><td>${escapeHtml(action.recommendedAction?.type || 'Unknown')}</td></tr>
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Target</td><td>${escapeHtml(target.resourceName || target.resourceId || 'Unknown target')}</td></tr>
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Risk</td><td>${escapeHtml(action.riskLevel)}</td></tr>
        <tr><td style="padding:4px 12px 4px 0;color:#6b7280">Dry run</td><td>${escapeHtml(dryRunStatus)}</td></tr>
      </table>
      <p><strong>Reasoning</strong><br>${escapeHtml(action.reasoning)}</p>
      <p><a href="${escapeHtml(actionUrl)}" style="color:#2563eb">Open Action Center</a></p>
    </div>
  `;

  return { subject, text, html };
};

export const sendPendingActionEmail = async (action) => {
  const mailer = getTransporter();
  if (!mailer) {
    logger.warn('[EmailNotification] SMTP not configured; skipping pending action email');
    return { skipped: true, reason: 'smtp_not_configured' };
  }

  const recipients = await getApprovalRecipients(action.company);
  const emails = recipients.map((user) => user.email).filter(Boolean);

  if (emails.length === 0) {
    logger.warn(`[EmailNotification] No email recipients for pending action ${action.actionId}`);
    return { skipped: true, reason: 'no_recipients' };
  }

  const { subject, text, html } = buildPendingActionEmail(action);
  const info = await mailer.sendMail({
    from: process.env.SMTP_FROM || process.env.SMTP_USER,
    to: emails,
    subject,
    text,
    html,
  });

  logger.info(`[EmailNotification] Pending action ${action.actionId} emailed to ${emails.length} recipient(s)`);
  return { messageId: info.messageId, recipients: emails.length };
};
