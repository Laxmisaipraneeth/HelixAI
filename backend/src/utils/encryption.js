import crypto from 'crypto';
import bcrypt from 'bcryptjs';

const ALGORITHM = 'aes-256-gcm';
const IV_LENGTH = 16;
const KEY_BYTES = 32; // AES-256 requires a 32-byte key (64 hex chars)

/**
 * Load and validate the encryption key from the environment.
 * There is deliberately NO fallback key: a missing/malformed ENCRYPTION_KEY
 * must fail loudly rather than silently encrypt/decrypt with a key that is
 * baked into the source code. assertEncryptionKey() runs this at boot.
 */
const getKey = () => {
  const hex = process.env.ENCRYPTION_KEY;
  if (!hex) {
    throw new Error('ENCRYPTION_KEY is not set — refusing to encrypt/decrypt');
  }
  const key = Buffer.from(hex, 'hex');
  if (key.length !== KEY_BYTES) {
    throw new Error(`ENCRYPTION_KEY must be ${KEY_BYTES * 2} hex chars (${KEY_BYTES} bytes), got ${key.length} bytes`);
  }
  return key;
};

// Called once at server startup so a bad key kills the boot, not a request
export const assertEncryptionKey = () => {
  getKey();
};

// used for encrypting sensitive data (like AWS credentials)
export const encrypt = (text) => {
  const key = getKey();
  const iv = crypto.randomBytes(IV_LENGTH);
  const cipher = crypto.createCipheriv(ALGORITHM, key, iv);
  
  let encrypted = cipher.update(text, 'utf8', 'hex');
  encrypted += cipher.final('hex');
  
  const tag = cipher.getAuthTag();
  
  return {
    iv: iv.toString('hex'),
    encrypted,
    tag: tag.toString('hex'),
  };
};

// Decrypt sensitive data
export const decrypt = (encryptedData) => {
  const key = getKey();
  const iv = Buffer.from(encryptedData.iv, 'hex');
  const tag = Buffer.from(encryptedData.tag, 'hex');
  const decipher = crypto.createDecipheriv(ALGORITHM, key, iv);
  
  decipher.setAuthTag(tag);
  
  let decrypted = decipher.update(encryptedData.encrypted, 'hex', 'utf8');
  decrypted += decipher.final('utf8');
  
  return decrypted;
};

// Hash password
export const hashPassword = async (password) => {
  const salt = await bcrypt.genSalt(12);
  return bcrypt.hash(password, salt);
};

// Compare password
export const comparePassword = async (password, hash) => {
  return bcrypt.compare(password, hash);
};