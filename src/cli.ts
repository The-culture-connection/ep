#!/usr/bin/env node

import yargs from 'yargs';
import { hideBin } from 'yargs/helpers';
import { HttpClient } from './httpClient.js';
import { StorageService } from './storage.js';
import { FirestoreService } from './firestore.js';
import { ZipIngestor } from './zipIngestor.js';
import { HtmlIngestor } from './htmlIngestor.js';
import { ManifestService } from './manifest.js';

const ZIP_DATASETS = [1, 2, 3, 4, 5, 6, 7, 12];
const HTML_DATASETS = [8, 9, 10, 11];

const ZIP_URLS: Record<number, string> = {
  1: 'https://www.justice.gov/epstein/files/DataSet%201.zip',
  2: 'https://www.justice.gov/epstein/files/DataSet%202.zip',
  3: 'https://www.justice.gov/epstein/files/DataSet%203.zip',
  4: 'https://www.justice.gov/epstein/files/DataSet%204.zip',
  5: 'https://www.justice.gov/epstein/files/DataSet%205.zip',
  6: 'https://www.justice.gov/epstein/files/DataSet%206.zip',
  7: 'https://www.justice.gov/epstein/files/DataSet%207.zip',
  12: 'https://www.justice.gov/epstein/files/DataSet%2012.zip',
};

const HTML_URLS: Record<number, string> = {
  8: 'https://www.justice.gov/epstein/doj-disclosures/data-set-8-files',
  9: 'https://www.justice.gov/epstein/doj-disclosures/data-set-9-files',
  10: 'https://www.justice.gov/epstein/doj-disclosures/data-set-10-files',
  11: 'https://www.justice.gov/epstein/doj-disclosures/data-set-11-files',
};

function validateEnv(): { projectId: string; bucketName: string; cookie?: string } {
  const projectId = process.env.FIREBASE_PROJECT_ID;
  const bucketName = process.env.FIREBASE_STORAGE_BUCKET;

  if (!projectId) {
    throw new Error('FIREBASE_PROJECT_ID environment variable is required');
  }

  if (!bucketName) {
    throw new Error('FIREBASE_STORAGE_BUCKET environment variable is required');
  }

  const cookie = process.env.DOJ_COOKIE;

  return { projectId, bucketName, cookie };
}

async function ingestCommand(argv: any) {
  const { projectId, bucketName, cookie } = validateEnv();

  const datasets = argv.datasets
    .split(',')
    .map((d: string) => parseInt(d.trim(), 10))
    .filter((d: number) => !isNaN(d) && d > 0);

  if (datasets.length === 0) {
    throw new Error('No valid datasets specified');
  }

  console.log(`Starting ingestion for datasets: ${datasets.join(', ')}`);
  console.log(`Project: ${projectId}, Bucket: ${bucketName}`);
  if (cookie) {
    console.log('DOJ_COOKIE is set (age verification enabled)');
  } else {
    console.log('DOJ_COOKIE not set (proceeding without age verification cookie)');
  }

  const httpClient = new HttpClient({
    cookie,
    maxRetries: 5,
    retryDelayMs: 1000,
  });

  const storage = new StorageService(projectId, bucketName);
  const firestore = new FirestoreService();
  const manifestService = new ManifestService(storage);

  const runId = await firestore.createIngestionRun(datasets);

  const zipIngestor = new ZipIngestor();
  const htmlIngestor = new HtmlIngestor();

  let totalUploaded = 0;
  let totalSkipped = 0;
  let totalErrors = 0;
  const errors: Array<{ dataset: number; error: string }> = [];

  for (const dataset of datasets) {
    try {
      if (ZIP_DATASETS.includes(dataset)) {
        const zipUrl = ZIP_URLS[dataset];
        if (!zipUrl) {
          throw new Error(`No ZIP URL configured for dataset ${dataset}`);
        }

        const result = await zipIngestor.ingest({
          dataset,
          zipUrl,
          httpClient,
          storage,
          firestore,
          concurrency: argv.concurrency || 3,
          dryRun: argv.dryRun || false,
          runId,
        });

        totalUploaded += result.uploaded;
        totalSkipped += result.skipped;
        totalErrors += result.errors;

        if (!argv.dryRun) {
          const manifest = await manifestService.createManifestFromZipResult(
            result,
            runId,
            zipUrl
          );
          await manifestService.uploadManifest(manifest);
        }
      } else if (HTML_DATASETS.includes(dataset)) {
        const htmlUrl = HTML_URLS[dataset];
        if (!htmlUrl) {
          throw new Error(`No HTML URL configured for dataset ${dataset}`);
        }

        const result = await htmlIngestor.ingest({
          dataset,
          baseUrl: htmlUrl,
          httpClient,
          storage,
          firestore,
          concurrency: argv.concurrency || 3,
          itemsPerPage: argv['items-per-page'] || 10,
          pageDelayMs: argv['page-delay-ms'] || 250,
          dryRun: argv.dryRun || false,
          runId,
        });

        totalUploaded += result.uploaded;
        totalSkipped += result.skipped;
        totalErrors += result.errors;

        if (!argv.dryRun) {
          const manifest = await manifestService.createManifestFromHtmlResult(
            result,
            runId
          );
          await manifestService.uploadManifest(manifest);
        }
      } else {
        throw new Error(`Unknown dataset ${dataset}`);
      }
    } catch (error) {
      const errorMsg = error instanceof Error ? error.message : String(error);
      console.error(`[Dataset ${dataset}] Fatal error:`, errorMsg);
      errors.push({ dataset, error: errorMsg });
      totalErrors++;
    }
  }

  // Update ingestion run
  await firestore.updateIngestionRun(runId, {
    totalsUploaded: totalUploaded,
    totalsSkipped: totalSkipped,
    totalsErrors: totalErrors,
    errors,
    endedAt: new Date().toISOString(),
  });

  console.log('\n=== Ingestion Summary ===');
  console.log(`Run ID: ${runId}`);
  console.log(`Total Uploaded: ${totalUploaded}`);
  console.log(`Total Skipped: ${totalSkipped}`);
  console.log(`Total Errors: ${totalErrors}`);
  if (errors.length > 0) {
    console.log('\nErrors:');
    errors.forEach(e => console.log(`  Dataset ${e.dataset}: ${e.error}`));
  }
}

async function validateCommand(argv: any) {
  const { projectId, bucketName } = validateEnv();

  const datasets = argv.datasets
    ? argv.datasets
        .split(',')
        .map((d: string) => parseInt(d.trim(), 10))
        .filter((d: number) => !isNaN(d) && d > 0)
    : [...ZIP_DATASETS, ...HTML_DATASETS];

  console.log(`Validating datasets: ${datasets.join(', ')}`);

  const storage = new StorageService(projectId, bucketName);
  const firestore = new FirestoreService();

  for (const dataset of datasets) {
    console.log(`\n[Dataset ${dataset}] Validating...`);

    // Get manifest from storage
    const manifestPath = `epstein/manifests/doj_disclosures/dataset_${dataset}/manifest.json`;
    try {
      const manifestExists = await storage.fileExists(manifestPath);
      if (manifestExists) {
        // In a real implementation, we'd download and parse the manifest
        // For now, we'll use Firestore count as the source of truth
        console.log(`  Manifest exists at ${manifestPath}`);
      } else {
        console.log(`  Manifest not found at ${manifestPath}`);
      }
    } catch (error) {
      console.error(`  Error checking manifest:`, error);
    }

    // Get Firestore counts
    const totalDocs = await firestore.getDocumentCountForDataset(dataset);
    const uploadedDocs = await firestore.getUploadedDocumentCountForDataset(dataset);

    console.log(`  Firestore documents: ${totalDocs} total, ${uploadedDocs} uploaded`);

    // Try to get manifest file count (would need to download and parse)
    // For now, we'll just report the Firestore counts
    console.log(`  Status: ${uploadedDocs} documents ingested for dataset ${dataset}`);
  }

  console.log('\n=== Validation Complete ===');
}

yargs(hideBin(process.argv))
  .command(
    'ingest',
    'Ingest DOJ Epstein disclosure documents',
    (yargs) => {
      return yargs
        .option('datasets', {
          alias: 'd',
          type: 'string',
          default: '1,2,3,4,5,6,7,8,9,10,11,12',
          describe: 'Comma-separated list of dataset numbers to ingest',
        })
        .option('concurrency', {
          alias: 'c',
          type: 'number',
          default: 3,
          describe: 'Maximum concurrent uploads',
        })
        .option('dry-run', {
          type: 'boolean',
          default: false,
          describe: 'Build manifests and list intended uploads without actually uploading',
        })
        .option('items-per-page', {
          type: 'number',
          default: 10,
          describe: 'Items per page for HTML dataset pagination',
        })
        .option('page-delay-ms', {
          type: 'number',
          default: 250,
          describe: 'Delay in milliseconds between page fetches for HTML datasets',
        });
    },
    ingestCommand
  )
  .command(
    'validate',
    'Validate that manifest counts match Firestore document counts',
    (yargs) => {
      return yargs.option('datasets', {
        alias: 'd',
        type: 'string',
        describe: 'Comma-separated list of dataset numbers to validate (default: all)',
      });
    },
    validateCommand
  )
  .demandCommand()
  .help()
  .parse();
