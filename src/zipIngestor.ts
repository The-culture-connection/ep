import { HttpClient } from './httpClient.js';
import { StorageService } from './storage.js';
import { FirestoreService, DocumentRecord } from './firestore.js';
import { Readable } from 'stream';
import unzipper from 'unzipper';
import pLimit from 'p-limit';
import path from 'path';

export interface ZipIngestionOptions {
  dataset: number;
  zipUrl: string;
  httpClient: HttpClient;
  storage: StorageService;
  firestore: FirestoreService;
  concurrency?: number;
  dryRun?: boolean;
  runId: string;
}

export interface ZipIngestionResult {
  dataset: number;
  uploaded: number;
  skipped: number;
  errors: number;
  files: Array<{
    filename: string;
    status: 'uploaded' | 'skipped' | 'error';
    error?: string;
    storagePath?: string;
  }>;
}

export class ZipIngestor {
  async ingest(options: ZipIngestionOptions): Promise<ZipIngestionResult> {
    const {
      dataset,
      zipUrl,
      httpClient,
      storage,
      firestore,
      concurrency = 3,
      dryRun = false,
      runId: _runId,
    } = options;

    console.log(`\n[Dataset ${dataset}] Starting ZIP ingestion from ${zipUrl}`);

    const limit = pLimit(concurrency);
    const result: ZipIngestionResult = {
      dataset,
      uploaded: 0,
      skipped: 0,
      errors: 0,
      files: [],
    };

    try {
      // Download ZIP as stream
      console.log(`[Dataset ${dataset}] Downloading ZIP file...`);
      const zipStream = await httpClient.getStream(zipUrl);

      // Parse ZIP entries
      const parseStream = zipStream.pipe(unzipper.Parse());

      const uploadPromises: Promise<void>[] = [];

      parseStream.on('entry', async (entry: unzipper.Entry) => {
        const filename = entry.path;
        
        // Only process PDF files
        if (!filename.toLowerCase().endsWith('.pdf')) {
          entry.autodrain();
          return;
        }

        const uploadPromise = limit(async () => {
          await this.processEntry(
            entry,
            filename,
            dataset,
            zipUrl,
            storage,
            firestore,
            dryRun,
            result
          );
        });

        uploadPromises.push(uploadPromise);
      });

      await new Promise<void>((resolve, reject) => {
        parseStream.on('end', resolve);
        parseStream.on('error', reject);
      });

      // Wait for all uploads to complete
      await Promise.all(uploadPromises);

      console.log(
        `[Dataset ${dataset}] Completed: ${result.uploaded} uploaded, ${result.skipped} skipped, ${result.errors} errors`
      );
    } catch (error) {
      console.error(`[Dataset ${dataset}] Error during ZIP ingestion:`, error);
      result.errors++;
      result.files.push({
        filename: 'ZIP_FILE',
        status: 'error',
        error: error instanceof Error ? error.message : String(error),
      });
    }

    return result;
  }

  private async processEntry(
    entry: unzipper.Entry,
    filename: string,
    dataset: number,
    zipUrl: string,
    storage: StorageService,
    firestore: FirestoreService,
    dryRun: boolean,
    result: ZipIngestionResult
  ): Promise<void> {
    const filenameStem = path.parse(filename).name;
    const docId = firestore.sanitizeDocId(filenameStem, dataset);
    const storagePath = `epstein/source/doj_disclosures/dataset_${dataset}/${filename}`;

    try {
      // Check if already ingested
      const docExists = await firestore.documentExists(docId);
      const status = docExists ? await firestore.getDocumentStatus(docId) : null;
      const storageExists = !dryRun ? await storage.fileExists(storagePath) : false;

      if (status === 'uploaded' || storageExists) {
        console.log(`[Dataset ${dataset}] Skipping ${filename} (already ingested)`);
        result.skipped++;
        result.files.push({
          filename,
          status: 'skipped',
        });

        if (!docExists) {
          // Create record for skipped file
          const record: DocumentRecord = {
            docId,
            dataset,
            filename,
            filenameStem,
            sourceType: 'zip',
            dojUrl: zipUrl,
            storagePath,
            ingestedAt: new Date().toISOString(),
            status: 'skipped',
            contentType: 'application/pdf',
            sizeBytes: 0,
          };
          await firestore.createDocument(record);
        }
        return;
      }

      if (dryRun) {
        console.log(`[Dataset ${dataset}] [DRY RUN] Would upload ${filename}`);
        result.uploaded++;
        result.files.push({
          filename,
          status: 'uploaded',
          storagePath,
        });
        return;
      }

      // Upload to storage
      console.log(`[Dataset ${dataset}] Uploading ${filename}...`);
      const uploadResult = await storage.uploadStream(
        entry as unknown as Readable,
        storagePath,
        'application/pdf'
      );

      // Create Firestore record
      const record: DocumentRecord = {
        docId,
        dataset,
        filename,
        filenameStem,
        sourceType: 'zip',
        dojUrl: zipUrl,
        storagePath,
        ingestedAt: new Date().toISOString(),
        status: 'uploaded',
        contentType: uploadResult.contentType,
        sizeBytes: uploadResult.sizeBytes,
        sha256: uploadResult.sha256,
        etag: uploadResult.etag,
      };

      await firestore.createDocument(record);

      result.uploaded++;
      result.files.push({
        filename,
        status: 'uploaded',
        storagePath,
      });

      console.log(`[Dataset ${dataset}] Successfully uploaded ${filename} (${uploadResult.sizeBytes} bytes)`);
    } catch (error) {
      console.error(`[Dataset ${dataset}] Error processing ${filename}:`, error);
      result.errors++;
      result.files.push({
        filename,
        status: 'error',
        error: error instanceof Error ? error.message : String(error),
      });

      // Create error record in Firestore
      try {
        const record: DocumentRecord = {
          docId,
          dataset,
          filename,
          filenameStem,
          sourceType: 'zip',
          dojUrl: zipUrl,
          storagePath,
          ingestedAt: new Date().toISOString(),
          status: 'error',
          errorMessage: error instanceof Error ? error.message : String(error),
          contentType: 'application/pdf',
          sizeBytes: 0,
        };
        await firestore.createDocument(record);
      } catch (firestoreError) {
        console.error(`[Dataset ${dataset}] Failed to create error record for ${filename}:`, firestoreError);
      }
    }
  }
}
