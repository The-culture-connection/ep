import { Storage, Bucket } from '@google-cloud/storage';
import { Readable } from 'stream';
import { createHash } from 'crypto';

export interface UploadResult {
  storagePath: string;
  sizeBytes: number;
  contentType: string;
  etag?: string;
  sha256?: string;
}

export class StorageService {
  private storage: Storage;
  private bucket: Bucket;

  constructor(projectId: string, bucketName: string) {
    this.storage = new Storage({ projectId });
    this.bucket = this.storage.bucket(bucketName);
  }

  async fileExists(storagePath: string): Promise<boolean> {
    try {
      const file = this.bucket.file(storagePath);
      const [exists] = await file.exists();
      return exists;
    } catch (error) {
      console.error(`Error checking file existence for ${storagePath}:`, error);
      return false;
    }
  }

  async uploadStream(
    stream: Readable,
    storagePath: string,
    contentType: string = 'application/pdf'
  ): Promise<UploadResult> {
    const file = this.bucket.file(storagePath);
    const hash = createHash('sha256');
    let sizeBytes = 0;

    // Create a passthrough stream to calculate hash and size
    const hashStream = new Readable({
      read() {
        // Passthrough
      },
    });

    stream.on('data', (chunk: Buffer) => {
      hash.update(chunk);
      sizeBytes += chunk.length;
      hashStream.push(chunk);
    });

    stream.on('end', () => {
      hashStream.push(null);
    });

    stream.on('error', (error) => {
      hashStream.destroy(error);
    });

    return new Promise((resolve, reject) => {
      hashStream
        .pipe(
          file.createWriteStream({
            metadata: {
              contentType,
              metadata: {
                uploadedAt: new Date().toISOString(),
              },
            },
            resumable: true,
          })
        )
        .on('error', reject)
        .on('finish', async () => {
          try {
            const [metadata] = await file.getMetadata();
            resolve({
              storagePath,
              sizeBytes,
              contentType,
              etag: metadata.etag,
              sha256: hash.digest('hex'),
            });
          } catch (error) {
            reject(error);
          }
        });
    });
  }

  async getFileMetadata(storagePath: string): Promise<{
    sizeBytes: number;
    contentType: string;
    etag?: string;
  } | null> {
    try {
      const file = this.bucket.file(storagePath);
      const [metadata] = await file.getMetadata();
      return {
        sizeBytes: parseInt(String(metadata.size || '0'), 10),
        contentType: metadata.contentType || 'application/pdf',
        etag: metadata.etag,
      };
    } catch (error) {
      if ((error as any).code === 404) {
        return null;
      }
      throw error;
    }
  }
}
