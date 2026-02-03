import axios, { AxiosInstance, AxiosRequestConfig, AxiosError } from 'axios';

export interface HttpClientConfig {
  cookie?: string;
  userAgent?: string;
  maxRetries?: number;
  retryDelayMs?: number;
}

export class HttpClient {
  private client: AxiosInstance;
  private maxRetries: number;
  private retryDelayMs: number;

  constructor(config: HttpClientConfig = {}) {
    const headers: Record<string, string> = {
      'User-Agent': config.userAgent || 'Mozilla/5.0 (compatible; DOJ-Epstein-Ingestion/1.0)',
    };

    if (config.cookie) {
      headers['Cookie'] = config.cookie;
    }

    this.client = axios.create({
      headers,
      timeout: 300000, // 5 minutes for large downloads
      maxRedirects: 10,
    });

    this.maxRetries = config.maxRetries || 5;
    this.retryDelayMs = config.retryDelayMs || 1000;
  }

  private shouldRetry(error: AxiosError): boolean {
    if (!error.response) {
      // Network error or timeout
      return true;
    }

    const status = error.response.status;
    // Retry on 429 (Too Many Requests), 503 (Service Unavailable), 504 (Gateway Timeout)
    return status === 429 || status === 503 || status === 504;
  }

  private async sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  async get<T = any>(url: string, config?: AxiosRequestConfig): Promise<T> {
    let lastError: AxiosError | null = null;
    let delay = this.retryDelayMs;

    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      try {
        const response = await this.client.get<T>(url, {
          ...config,
          responseType: config?.responseType || 'json',
        });
        return response.data;
      } catch (error) {
        lastError = error as AxiosError;

        if (!this.shouldRetry(lastError) || attempt === this.maxRetries) {
          throw lastError;
        }

        // Exponential backoff: delay * 2^attempt
        const backoffDelay = delay * Math.pow(2, attempt);
        console.warn(
          `Request to ${url} failed (attempt ${attempt + 1}/${this.maxRetries + 1}), retrying in ${backoffDelay}ms...`
        );
        await this.sleep(backoffDelay);
      }
    }

    throw lastError || new Error('Request failed after retries');
  }

  async getStream(url: string, config?: AxiosRequestConfig) {
    let lastError: AxiosError | null = null;
    let delay = this.retryDelayMs;

    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      try {
        const response = await this.client.get(url, {
          ...config,
          responseType: 'stream',
        });
        return response.data;
      } catch (error) {
        lastError = error as AxiosError;

        if (!this.shouldRetry(lastError) || attempt === this.maxRetries) {
          throw lastError;
        }

        const backoffDelay = delay * Math.pow(2, attempt);
        console.warn(
          `Stream request to ${url} failed (attempt ${attempt + 1}/${this.maxRetries + 1}), retrying in ${backoffDelay}ms...`
        );
        await this.sleep(backoffDelay);
      }
    }

    throw lastError || new Error('Stream request failed after retries');
  }
}
