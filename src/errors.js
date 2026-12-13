/** A failure worth retrying later: timeouts, 5xx, 429, connection errors. */
export class RetryableError extends Error {
  constructor(message, { retryAfterMs, cause } = {}) {
    super(message, { cause });
    this.name = 'RetryableError';
    this.retryAfterMs = retryAfterMs;
  }
}

/** A failure that will not go away by retrying: validation errors, 4xx, out of stock. */
export class PermanentError extends Error {
  constructor(message, { cause } = {}) {
    super(message, { cause });
    this.name = 'PermanentError';
  }
}

/** The worker's lease on a job expired and another worker took it over. */
export class LeaseLostError extends Error {
  constructor(jobId) {
    super(`lease on job ${jobId} was lost before it completed`);
    this.name = 'LeaseLostError';
  }
}

/** An error that maps directly onto an HTTP response from the API. */
export class HttpError extends Error {
  constructor(status, code, message, details) {
    super(message);
    this.name = 'HttpError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}
