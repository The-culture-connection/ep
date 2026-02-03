import { HttpClient } from './httpClient.js';
import { StorageService } from './storage.js';
import { FirestoreService, DocumentRecord, DatasetCrawlState } from './firestore.js';
import * as cheerio from 'cheerio';
import pLimit from 'p-limit';
import path from 'path';
import { Readable } from 'stream';

export interface HtmlIngestionOptions {
  dataset: number;
  baseUrl: string;
  httpClient: HttpClient;
  storage: StorageService;
  firestore: FirestoreService;
  concurrency?: number;
  itemsPerPage?: number;
  pageDelayMs?: number;
  dryRun?: boolean;
  runId: string;
}

export interface HtmlIngestionResult {
  dataset: number;
  uploaded: number;
  skipped: number;
  errors: number;
  pagesProcessed: number;
  files: Array<{
    filename: string;
    dojUrl: string;
    status: 'uploaded' | 'skipped' | 'error';
    error?: string;
    storagePath?: string;
  }>;
}

export class HtmlIngestor {
  async ingest(options: HtmlIngestionOptions): Promise<HtmlIngestionResult> {
    const {
      dataset,
      baseUrl,
      httpClient,
      storage,
      firestore,
      concurrency = 3,
      itemsPerPage = 10,
      pageDelayMs = 250,
      dryRun = false,
      runId: _runId,
    } = options;

    console.log(`\n[Dataset ${dataset}] Starting HTML ingestion from ${baseUrl}`);

    const result: HtmlIngestionResult = {
      dataset,
      uploaded: 0,
      skipped: 0,
      errors: 0,
      pagesProcessed: 0,
      files: [],
    };

    // Load crawl state to resume
    let crawlState = await firestore.getCrawlState(dataset);
    let startPage = crawlState ? crawlState.lastCompletedPage + 1 : 0;
    const seenUrls = new Set<string>();

    if (crawlState) {
      console.log(
        `[Dataset ${dataset}] Resuming from page ${startPage} (previously seen ${crawlState.seenUrlCount} URLs)`
      );
    }

    const limit = pLimit(concurrency);
    let currentPage = startPage;
    let consecutiveEmptyPages = 0;
    const maxConsecutiveEmpty = 3;

    try {
      while (consecutiveEmptyPages < maxConsecutiveEmpty) {
        const pageUrl = `${baseUrl}?page=${currentPage}&items_per_page=${itemsPerPage}`;
        console.log(`[Dataset ${dataset}] Fetching page ${currentPage}...`);

        try {
          const html = await httpClient.get<string>(pageUrl);
          const $ = cheerio.load(html);

          // Find all PDF links
          const pdfLinks: Array<{ url: string; filename: string }> = [];
          $('a[href$=".pdf"]').each((_, element) => {
            const href = $(element).attr('href');
            if (href) {
              // Convert relative URLs to absolute
              const absoluteUrl = href.startsWith('http')
                ? href
                : new URL(href, 'https://www.justice.gov').toString();
              const filename = path.basename(absoluteUrl);
              pdfLinks.push({ url: absoluteUrl, filename });
            }
          });

          if (pdfLinks.length === 0) {
            consecutiveEmptyPages++;
            console.log(`[Dataset ${dataset}] Page ${currentPage} has no PDF links`);
          } else {
            consecutiveEmptyPages = 0;
            console.log(`[Dataset ${dataset}] Found ${pdfLinks.length} PDF links on page ${currentPage}`);

            // Filter out already seen URLs
            const newLinks = pdfLinks.filter(link => {
              if (seenUrls.has(link.url)) {
                return false;
              }
              seenUrls.add(link.url);
              return true;
            });

            if (newLinks.length === 0) {
              console.log(`[Dataset ${dataset}] All links on page ${currentPage} were already seen`);
              consecutiveEmptyPages++;
            } else {
              console.log(`[Dataset ${dataset}] Processing ${newLinks.length} new links from page ${currentPage}`);

              // Process each PDF
              const uploadPromises = newLinks.map(link =>
                limit(() =>
                  this.processPdf(
                    link.url,
                    link.filename,
                    dataset,
                    httpClient,
                    storage,
                    firestore,
                    dryRun,
                    result
                  )
                )
              );

              await Promise.all(uploadPromises);
            }
          }

          // Update crawl state after each page
          const newState: DatasetCrawlState = {
            datasetNumber: dataset,
            lastCompletedPage: currentPage,
            seenUrlCount: seenUrls.size,
            updatedAt: new Date().toISOString(),
          };
          await firestore.updateCrawlState(newState);
          result.pagesProcessed++;

          // Delay between pages
          if (pageDelayMs > 0) {
            await new Promise(resolve => setTimeout(resolve, pageDelayMs));
          }

          currentPage++;
        } catch (error) {
          console.error(`[Dataset ${dataset}] Error fetching page ${currentPage}:`, error);
          result.errors++;
          // Continue to next page
          currentPage++;
          consecutiveEmptyPages++;
        }
      }

      console.log(
        `[Dataset ${dataset}] Completed: ${result.uploaded} uploaded, ${result.skipped} skipped, ${result.errors} errors, ${result.pagesProcessed} pages processed`
      );
    } catch (error) {
      console.error(`[Dataset ${dataset}] Fatal error during HTML ingestion:`, error);
      result.errors++;
    }

    return result;
  }

  private async processPdf(
    pdfUrl: string,
    filename: string,
    dataset: number,
    httpClient: HttpClient,
    storage: StorageService,
    firestore: FirestoreService,
    dryRun: boolean,
    result: HtmlIngestionResult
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
          dojUrl: pdfUrl,
          status: 'skipped',
        });

        if (!docExists) {
          // Create record for skipped file
          const record: DocumentRecord = {
            docId,
            dataset,
            filename,
            filenameStem,
            sourceType: 'html',
            dojUrl: pdfUrl,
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
        console.log(`[Dataset ${dataset}] [DRY RUN] Would download and upload ${filename} from ${pdfUrl}`);
        result.uploaded++;
        result.files.push({
          filename,
          dojUrl: pdfUrl,
          status: 'uploaded',
          storagePath,
        });
        return;
      }

      // Download PDF
      console.log(`[Dataset ${dataset}] Downloading ${filename} from ${pdfUrl}...`);
      const pdfStream = await httpClient.getStream(pdfUrl);

      // Upload to storage
      console.log(`[Dataset ${dataset}] Uploading ${filename}...`);
      const uploadResult = await storage.uploadStream(
        pdfStream as unknown as Readable,
        storagePath,
        'application/pdf'
      );

      // Create Firestore record
      const record: DocumentRecord = {
        docId,
        dataset,
        filename,
        filenameStem,
        sourceType: 'html',
        dojUrl: pdfUrl,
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
        dojUrl: pdfUrl,
        status: 'uploaded',
        storagePath,
      });

      console.log(
        `[Dataset ${dataset}] Successfully uploaded ${filename} (${uploadResult.sizeBytes} bytes)`
      );
    } catch (error) {
      console.error(`[Dataset ${dataset}] Error processing ${filename}:`, error);
      result.errors++;
      result.files.push({
        filename,
        dojUrl: pdfUrl,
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
          sourceType: 'html',
          dojUrl: pdfUrl,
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
